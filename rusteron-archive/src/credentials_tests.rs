use crate::*;
use std::cell::Cell;
use std::rc::Rc;

struct Credentials {
    calls: Rc<Cell<usize>>,
}

impl AeronArchiveCredentials for Credentials {
    fn encoded_credentials(&mut self) -> Vec<u8> {
        self.calls.set(self.calls.get() + 1);
        vec![1, 0, 0xff]
    }

    fn on_challenge(&mut self, challenge: &[u8]) -> Vec<u8> {
        challenge.to_vec()
    }
}

#[test]
fn credentials_buffers_are_freed_by_native_callback_and_supplier_replacement_is_bounded() {
    let mut context = AeronArchiveContext::new().unwrap();
    let calls = Rc::new(Cell::new(0));
    let lifetime = Rc::downgrade(&calls);
    context
        .set_credentials_supplier_handler(Credentials { calls: calls.clone() })
        .unwrap();
    let state = context
        .inner
        .as_owned()
        .unwrap()
        .get_dependency::<Handler<ArchiveCredentialsState<Credentials>>>()
        .unwrap();
    let supplier = context.credentials_supplier();
    for _ in 0..100 {
        // SAFETY: the context retains the supplier and this test returns each allocation
        // through the registered C free callback before using the supplier again.
        unsafe {
            let encoded = aeron_archive_credentials_supplier_encoded_credentials(supplier.get_inner());
            assert!(!encoded.is_null());
            assert_eq!(
                std::slice::from_raw_parts((*encoded).data.cast::<u8>(), (*encoded).length as usize),
                &[1, 0, 0xff]
            );
            assert_eq!(state.borrow().allocations.len(), 1);
            let bytes = [0, 0xfe];
            let mut challenge = aeron_archive_encoded_credentials_t {
                data: bytes.as_ptr().cast(),
                length: bytes.len() as u32,
            };
            let response = aeron_archive_credentials_supplier_on_challenge(supplier.get_inner(), &mut challenge);
            assert_eq!(state.borrow().allocations.len(), 2);
            assert_eq!(
                std::slice::from_raw_parts((*response).data.cast::<u8>(), (*response).length as usize),
                &bytes
            );
            aeron_archive_credentials_supplier_on_free(supplier.get_inner(), encoded);
            aeron_archive_credentials_supplier_on_free(supplier.get_inner(), response);
            aeron_archive_credentials_supplier_on_free(supplier.get_inner(), std::ptr::null_mut());
        }
        assert!(
            state.borrow().allocations.is_empty(),
            "C must release both buffers exactly once"
        );
    }
    assert_eq!(calls.get(), 100);
    drop(supplier);
    drop(state);
    drop(calls);

    let dependencies = context.inner.as_owned().unwrap().dependency_len();
    for _ in 0..100 {
        context.set_credentials(&[0, 0xff]).unwrap();
        assert_eq!(context.inner.as_owned().unwrap().dependency_len(), dependencies);
    }
    assert!(
        lifetime.upgrade().is_none(),
        "replacement must release the previous supplier"
    );
}

#[test]
fn static_credential_views_reuse_storage_until_context_drop() {
    let mut context = AeronArchiveContext::new().unwrap();
    let mut bytes = vec![1, 0, 0xff];
    context.set_credentials(&bytes).unwrap();
    bytes.fill(0);
    drop(bytes);
    let state = context
        .inner
        .as_owned()
        .unwrap()
        .get_dependency::<Rc<StaticArchiveCredentials>>()
        .unwrap();
    let lifetime = Rc::downgrade(&state);
    let supplier = context.credentials_supplier();
    let first = supplier.encoded_credentials().unwrap();
    let second = supplier.encoded_credentials().unwrap();
    assert_eq!(first.get_inner(), second.get_inner());
    // SAFETY: both credential views borrow the live context, which owns their buffers.
    unsafe {
        assert_eq!(
            std::slice::from_raw_parts((*first.get_inner()).data.cast::<u8>(), 3),
            &[1, 0, 0xff]
        );
    }
    for _ in 0..100 {
        // SAFETY: C can return a static response repeatedly. The context owns its bytes.
        unsafe { aeron_archive_credentials_supplier_on_free(supplier.get_inner(), first.get_inner()) };
        assert_eq!(supplier.encoded_credentials().unwrap().get_inner(), first.get_inner());
    }
    // Retain the dependency as an archive connection does.
    let snapshot = AeronArchiveContext::new().unwrap();
    snapshot.inner.copy_dependencies_from(&context.inner);
    let old_supplier = *unsafe { &*supplier.get_inner() };
    drop(state);
    drop(first);
    drop(second);
    drop(supplier);
    context.set_credentials(b"replacement").unwrap();
    drop(context);
    let mut old_supplier = old_supplier;
    // SAFETY: snapshot retains the response after its original context is gone.
    unsafe {
        let encoded = aeron_archive_credentials_supplier_encoded_credentials(&raw mut old_supplier);
        assert_eq!(
            std::slice::from_raw_parts((*encoded).data.cast::<u8>(), 3),
            &[1, 0, 0xff]
        );
    }
    assert!(lifetime.upgrade().is_some());
    drop(snapshot);
    assert!(
        lifetime.upgrade().is_none(),
        "the last snapshot releases static credentials"
    );
}

#[test]
fn credentials_supplier_panic_does_not_unwind_through_c() {
    struct PanickingCredentials(Rc<Cell<usize>>);
    impl AeronArchiveCredentials for PanickingCredentials {
        fn encoded_credentials(&mut self) -> Vec<u8> {
            self.0.set(self.0.get() + 1);
            panic!("test credentials supplier panic");
        }

        fn on_challenge(&mut self, _challenge: &[u8]) -> Vec<u8> {
            self.0.set(self.0.get() + 1);
            panic!("test challenge response panic");
        }
    }
    let mut context = AeronArchiveContext::new().unwrap();
    let calls = Rc::new(Cell::new(0));
    context
        .set_credentials_supplier_handler(PanickingCredentials(calls.clone()))
        .unwrap();
    let supplier = context.credentials_supplier();
    assert!(supplier.encoded_credentials().is_none());
    assert_eq!(calls.get(), 1);
    let mut challenge = aeron_archive_encoded_credentials_t {
        data: std::ptr::null(),
        length: 0,
    };
    // SAFETY: the context retains the supplier. A zero-length challenge needs no data.
    assert!(unsafe { aeron_archive_credentials_supplier_on_challenge(supplier.get_inner(), &mut challenge).is_null() });
    assert_eq!(calls.get(), 2);
}

#[test]
fn static_credentials_challenge_and_free_match_dynamic_supplier_validation() {
    let mut context = AeronArchiveContext::new().unwrap();
    for bytes in [b"".as_slice(), &[0, 0xff, 1]] {
        context.set_credentials(bytes).unwrap();
        let supplier = context.credentials_supplier();
        let pointer = supplier.get_inner();
        // SAFETY: each challenge either has no data or points to the live bytes above.
        unsafe {
            let encoded = aeron_archive_credentials_supplier_encoded_credentials(pointer);
            assert_eq!(
                std::slice::from_raw_parts((*encoded).data.cast::<u8>(), (*encoded).length as usize),
                bytes
            );
            assert!(aeron_archive_credentials_supplier_on_challenge(pointer, std::ptr::null_mut()).is_null());
            let mut invalid = aeron_archive_encoded_credentials_t {
                data: std::ptr::null(),
                length: 1,
            };
            assert!(aeron_archive_credentials_supplier_on_challenge(pointer, &raw mut invalid).is_null());
            for (data, length) in [
                (std::ptr::null(), 0),
                (bytes.as_ptr().cast(), 0),
                (bytes.as_ptr().cast(), bytes.len() as u32),
            ] {
                let mut challenge = aeron_archive_encoded_credentials_t { data, length };
                let response = aeron_archive_credentials_supplier_on_challenge(pointer, &raw mut challenge);
                assert!(!response.is_null());
                assert_eq!((*response).length, 0);
                aeron_archive_credentials_supplier_on_free(pointer, response);
            }
            aeron_archive_credentials_supplier_on_free(pointer, encoded);
            aeron_archive_credentials_supplier_on_free(pointer, std::ptr::null_mut());
            assert_eq!(aeron_archive_credentials_supplier_encoded_credentials(pointer), encoded);
        }
    }
}

#[test]
fn dynamic_credentials_keep_capacity_and_recycle_only_freed_descriptors() {
    struct VariableCredentials(usize);
    impl AeronArchiveCredentials for VariableCredentials {
        fn encoded_credentials(&mut self) -> Vec<u8> {
            self.0 += 1;
            let mut bytes = Vec::with_capacity(4096);
            bytes.extend_from_slice(&[self.0 as u8, 0, 0xff]);
            bytes
        }
    }
    let mut context = AeronArchiveContext::new().unwrap();
    context
        .set_credentials_supplier_handler(VariableCredentials(0))
        .unwrap();
    let state = context
        .inner
        .as_owned()
        .unwrap()
        .get_dependency::<Handler<ArchiveCredentialsState<VariableCredentials>>>()
        .unwrap();
    let supplier = context.credentials_supplier();
    let pointer = supplier.get_inner();
    // SAFETY: the context retains the supplier, and each live response is returned once.
    unsafe {
        let first = aeron_archive_credentials_supplier_encoded_credentials(pointer);
        let second = aeron_archive_credentials_supplier_encoded_credentials(pointer);
        assert_ne!(first, second);
        assert_eq!(state.borrow().allocations[0]._data.capacity(), 4096);
        assert_eq!(*(*first).data.cast::<u8>(), 1);
        assert_eq!(*(*second).data.cast::<u8>(), 2);
        aeron_archive_credentials_supplier_on_free(pointer, first);
        assert!(state.borrow().recycled.as_ref().unwrap()._data.is_empty());
        assert_eq!(state.borrow().recycled.as_ref().unwrap()._data.capacity(), 0);
        let third = aeron_archive_credentials_supplier_encoded_credentials(pointer);
        assert_eq!(first, third);
        assert_ne!(second, third);
        assert_eq!(*(*second).data.cast::<u8>(), 2);
        assert_eq!(*(*third).data.cast::<u8>(), 3);
        aeron_archive_credentials_supplier_on_free(pointer, third);
        aeron_archive_credentials_supplier_on_free(pointer, second);
        assert!(state.borrow().allocations.is_empty());
        assert!(state.borrow().recycled.is_some());
        // A freed descriptor that was evicted from the cache is ignored.
        aeron_archive_credentials_supplier_on_free(pointer, third);
        assert!(state.borrow().allocations.is_empty());
    }
}

#[test]
fn empty_dynamic_responses_allocate_no_rust_storage_after_first_free() {
    struct Empty;
    impl AeronArchiveCredentials for Empty {
        fn encoded_credentials(&mut self) -> Vec<u8> {
            Vec::new()
        }
    }
    let mut context = AeronArchiveContext::new().unwrap();
    context.set_credentials_supplier_handler(Empty).unwrap();
    let supplier = context.credentials_supplier();
    let pointer = supplier.get_inner();
    let call = || {
        // SAFETY: this returns each response to its retained supplier before the next call.
        unsafe {
            let response = aeron_archive_credentials_supplier_encoded_credentials(pointer);
            assert!(!response.is_null());
            assert_eq!((*response).length, 0);
            aeron_archive_credentials_supplier_on_free(pointer, response);
        }
    };
    call();
    crate::test_alloc::assert_no_heap_allocation(|| {
        for _ in 0..100 {
            call();
        }
    });
}
