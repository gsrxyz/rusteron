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
fn credential_views_keep_their_unreturned_buffers_until_context_drop() {
    let mut context = AeronArchiveContext::new().unwrap();
    let mut bytes = vec![1, 0, 0xff];
    context.set_credentials(&bytes).unwrap();
    bytes.fill(0);
    drop(bytes);
    let state = context
        .inner
        .as_owned()
        .unwrap()
        .get_dependency::<Handler<ArchiveCredentialsState<StaticArchiveCredentials>>>()
        .unwrap();
    let lifetime = Rc::downgrade(&state.inner);
    let supplier = context.credentials_supplier();
    let first = supplier.encoded_credentials().unwrap();
    let second = supplier.encoded_credentials().unwrap();
    assert_ne!(first.get_inner(), second.get_inner());
    // SAFETY: both credential views borrow the live context, which owns their buffers.
    unsafe {
        assert_eq!(
            std::slice::from_raw_parts((*first.get_inner()).data.cast::<u8>(), 3),
            &[1, 0, 0xff]
        );
    }
    // No C free call occurs for these read-only views. The state owns their allocations.
    assert_eq!(state.borrow().allocations.len(), 2);
    drop(state);
    drop(first);
    drop(second);
    drop(supplier);
    drop(context);
    assert!(
        lifetime.upgrade().is_none(),
        "dropping the context releases unreturned buffers"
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
fn debug_output_never_contains_credentials() {
    let secret = "hunter2-secret";
    let mut context = AeronArchiveContext::new().unwrap();
    context.set_credentials(secret.as_bytes()).unwrap();
    let supplier = context.credentials_supplier();
    let supplied = supplier.encoded_credentials().unwrap();
    let builder = AeronArchiveReplicationParams::builder().encoded_credentials(secret);
    let builder_debug = format!("{builder:?}");
    let params = builder.build().unwrap();
    let leaks: Vec<String> = [
        builder_debug,
        format!("{supplied:?}"),
        format!("{:?}", params.encoded_credentials()),
        format!("{:?}", *params),
    ]
    .into_iter()
    .filter(|debug| debug.contains(secret))
    .collect();
    assert!(leaks.is_empty(), "Debug output shows the secret: {leaks:#?}");
}
