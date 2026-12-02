//! Compile-time trait checks and concurrent use of the native client.
use rusteron_client::*;
use rusteron_media_driver::{AeronDriver, AeronDriverContext, testing::EmbeddedDriver};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

// Ambiguous inference makes this fail to compile if the type gains the trait.
macro_rules! assert_not_impl {
    ($ty:ty, $bound:ident) => {
        const _: fn() = || {
            trait Ambiguous<A> {
                fn check() {}
            }
            impl<T: ?Sized> Ambiguous<()> for T {}
            struct HasTrait;
            impl<T: ?Sized + $bound> Ambiguous<HasTrait> for T {}
            let _ = <$ty as Ambiguous<_>>::check;
        };
    };
}
macro_rules! local {
    ($($ty:ty),+ $(,)?) => { $(assert_not_impl!($ty, Send); assert_not_impl!($ty, Sync);)+ };
}
local!(
    AeronContext,
    AeronExclusivePublication,
    AeronImage,
    FragmentAssembler<fn(&[u8], &AeronHeader)>,
    ControlledFragmentAssembler<fn(&[u8], &AeronHeader) -> bindings::aeron_controlled_fragment_handler_action_t>,
    AeronAsyncAddPublication,
    AeronAsyncAddSubscription,
    Handler<usize>,
    AeronReservedValueSupplierLocalSlot,
    AeronUriStringBuilderStack,
    AeronClaim<'static>,
    AeronDriverContext,
    AeronDriver
);
// A subscription may move to one polling thread, but `Sync` would let two threads poll it
assert_not_impl!(AeronSubscription, Sync);
// A clone could be moved to a second thread and poll alongside the first
assert_not_impl!(AeronSubscription, Clone);
assert_not_impl!(FragmentAssembler<fn(&[u8], &AeronHeader)>, Clone);
assert_not_impl!(
    ControlledFragmentAssembler<fn(&[u8], &AeronHeader) -> bindings::aeron_controlled_fragment_handler_action_t>,
    Clone
);

assert_not_impl!(AeronUriStringBuilderStack, Clone);
assert_not_impl!(AeronPublicationRef, Clone);
assert_not_impl!(AeronSubscriptionRef, Clone);
assert_not_impl!(AeronFrameHeader<Inline<bindings::aeron_frame_header_t>>, Clone);
local!(
    AeronContextRef,
    AeronSubscriptionRef,
    AeronExclusivePublicationRef,
    AeronImageRef
);

#[test]
fn concurrent_handles_and_shared_callbacks_have_the_required_traits() {
    fn shared<T: Send + Sync>() {}
    shared::<Aeron>();
    shared::<AeronPublication>();
    shared::<AeronPublicationRef>();
    shared::<OwnedWithReference<Arc<()>, Aeron>>();
    shared::<AeronCounter>();
    shared::<AeronCountersReader>();
    // Callback state needs Send; the mutex supplies Sync.
    shared::<SharedHandler<Cell<usize>>>();
    fn movable<T: Send>() {}
    movable::<AeronSubscription>();
}

#[test]
fn uri_strings_match_native_output_at_every_capacity() {
    use rusteron_client::bindings::{aeron_uri_close, aeron_uri_sprint};
    for text in [
        b"aeron:ipc".as_slice(),
        "aeron:udp?endpoint=127.0.0.1:40123|alias=\u{e9}\u{20ac}\u{1f980}".as_bytes(),
        b"aeron:ipc?alias=valid\xffinvalid".as_slice(),
    ] {
        let text = std::ffi::CString::new(text).unwrap();
        // SAFETY: parse initializes zeroed URI storage before sprint reads it.
        let uri = unsafe { AeronUri::new_zeroed_on_stack() };
        uri.parse(text.as_bytes().len(), &text).unwrap();
        struct Close(*mut bindings::aeron_uri_t);
        impl Drop for Close {
            fn drop(&mut self) {
                // SAFETY: parse initialized this URI and its inline storage is live.
                unsafe { aeron_uri_close(self.0) };
            }
        }
        let _close = Close(uri.get_inner());
        for capacity in (0..=text.as_bytes().len() + 1).chain([512, 4096, 65536]) {
            let mut dst = String::with_capacity(capacity);
            let capacity = dst.capacity();
            let mut native = vec![0u8; capacity];
            // SAFETY: native owns capacity writable bytes. C accepts a zero length.
            let code = unsafe { aeron_uri_sprint(uri.get_inner(), native.as_mut_ptr().cast(), capacity) };
            assert!(code >= 0);
            let length = native.iter().position(|&byte| byte == 0).unwrap_or(capacity);
            let valid = std::str::from_utf8(&native[..length]).map_or_else(|error| error.valid_up_to(), str::len);
            for _ in 0..2 {
                assert_eq!(uri.sprint_into(&mut dst).unwrap(), code);
                assert_eq!(dst.as_bytes(), &native[..valid]);
                assert_eq!(dst.capacity(), capacity);
                dst.clear();
                dst.extend(std::iter::repeat_n('z', capacity));
            }
        }
    }
}

#[test]
fn subscription_strings_match_native_output_and_clear_unwritten_results() {
    use rusteron_client::bindings::{
        aeron_subscription_resolved_endpoint, aeron_subscription_try_resolve_channel_endpoint_port,
    };
    let driver = driver();
    let client = connect(&driver);
    for channel in [c"aeron:ipc", c"aeron:udp?endpoint=127.0.0.1:0"] {
        let subscription = client
            .add_subscription(channel, 1003, Handlers::NONE, Handlers::NONE, Duration::from_secs(15))
            .unwrap();
        if channel != c"aeron:ipc" {
            let deadline = Instant::now() + Duration::from_secs(15);
            loop {
                let mut endpoint = [0u8; 128];
                // SAFETY: subscription is live and endpoint is writable for its length.
                if unsafe {
                    aeron_subscription_resolved_endpoint(
                        subscription.get_inner(),
                        endpoint.as_mut_ptr().cast(),
                        endpoint.len(),
                    )
                } > 0
                {
                    break;
                }
                assert!(Instant::now() < deadline, "UDP endpoint was not assigned");
                std::thread::yield_now();
            }
        }
        for resolve_channel in [false, true] {
            for capacity in (0..=80).chain([512, 4096, 65536]) {
                let mut dst = String::with_capacity(capacity);
                let capacity = dst.capacity();
                let mut native = vec![0u8; capacity];
                // SAFETY: the subscription is live. Both functions check zero capacity.
                let code = unsafe {
                    if resolve_channel {
                        aeron_subscription_try_resolve_channel_endpoint_port(
                            subscription.get_inner(),
                            native.as_mut_ptr().cast(),
                            capacity,
                        )
                    } else {
                        aeron_subscription_resolved_endpoint(
                            subscription.get_inner(),
                            native.as_mut_ptr().cast(),
                            capacity,
                        )
                    }
                };
                let length = native.iter().position(|&byte| byte == 0).unwrap_or(capacity);
                let valid = std::str::from_utf8(&native[..length]).map_or_else(|error| error.valid_up_to(), str::len);
                for _ in 0..2 {
                    let result = if resolve_channel {
                        subscription.try_resolve_channel_endpoint_port_into(&mut dst)
                    } else {
                        subscription.resolved_endpoint_into(&mut dst)
                    };
                    if code < 0 {
                        assert_eq!(result.unwrap_err().code, code);
                        assert!(dst.is_empty());
                    } else {
                        assert_eq!(result.unwrap(), code);
                        assert_eq!(dst.as_bytes(), &native[..valid]);
                    }
                    assert_eq!(dst.capacity(), capacity);
                    dst.clear();
                    dst.extend(std::iter::repeat_n('z', capacity));
                }
            }
        }
    }
}

#[test]
fn scoped_claims_commit_native_payloads_and_abort_on_panic() {
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 1041);
    let exclusive = client
        .add_exclusive_publication(AERON_IPC_STREAM, 1041, Duration::from_secs(5))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !exclusive.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    for exclusive_lane in [false, true] {
        let max_payload = publication.max_payload_length().unwrap();
        for length in [0, 1, 32, 256, max_payload.min(1408)] {
            let bytes = vec![7; length];
            let calls = Cell::new(0);
            loop {
                let owned = String::from("consumed by FnOnce");
                let fill = |target: &mut [u8]| {
                    drop(owned);
                    calls.set(calls.get() + 1);
                    assert_eq!(target.len(), bytes.len());
                    target.copy_from_slice(&bytes);
                };
                let result = if exclusive_lane {
                    exclusive.try_claim_with(length, fill)
                } else {
                    publication.try_claim_with(length, fill)
                };
                match result {
                    Ok(position) => {
                        assert!(position >= 0);
                        break;
                    }
                    Err(error) => {
                        assert!(error.is_retryable());
                        assert_eq!(calls.get(), 0);
                    }
                }
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            assert_eq!(calls.get(), 1);
            let mut received = false;
            while !received {
                subscription
                    .poll_fn(
                        |payload, _| {
                            assert_eq!(payload, bytes);
                            received = true;
                        },
                        1,
                    )
                    .unwrap();
                assert!(Instant::now() < deadline);
            }
        }
        let result = if exclusive_lane {
            exclusive.try_claim_with(max_payload + 1, |_| panic!("oversized fill"))
        } else {
            publication.try_claim_with(max_payload + 1, |_| panic!("oversized fill"))
        };
        assert!(matches!(result, Err(AeronOfferError::Error(_))));
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let fill = |target: &mut [u8]| {
                target.fill(9);
                std::panic::panic_any(456usize)
            };
            if exclusive_lane {
                exclusive.try_claim_with(32, fill).unwrap();
            } else {
                publication.try_claim_with(32, fill).unwrap();
            }
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<usize>(), Some(&456));
        loop {
            let result = if exclusive_lane {
                exclusive.offer(b"after abort")
            } else {
                publication.offer(b"after abort")
            };
            match result {
                Ok(_) => break,
                Err(error) => assert!(error.is_retryable()),
            }
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let mut received = false;
        while !received {
            subscription
                .poll_fn(
                    |payload, _| {
                        assert_eq!(payload, b"after abort");
                        received = true;
                    },
                    1,
                )
                .unwrap();
            assert!(Instant::now() < deadline);
        }
    }
    let disconnected = client
        .add_publication(AERON_IPC_STREAM, 1042, Duration::from_secs(5))
        .unwrap();
    assert!(matches!(
        disconnected.try_claim_with(32, |_| panic!("disconnected fill")),
        Err(AeronOfferError::NotConnected)
    ));
    let disconnected = client
        .add_exclusive_publication(AERON_IPC_STREAM, 1042, Duration::from_secs(5))
        .unwrap();
    assert!(matches!(
        disconnected.try_claim_with(32, |_| panic!("disconnected fill")),
        Err(AeronOfferError::NotConnected)
    ));
}

#[test]
fn scoped_images_poll_native_data_and_release_after_panics() {
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 1043);
    let session = publication.get_constants().unwrap().session_id();
    let deadline = Instant::now() + Duration::from_secs(15);
    assert!(
        subscription
            .with_image_at_index(usize::MAX, |_| panic!("missing index"))
            .is_none()
    );
    assert!(
        subscription
            .with_image_by_session_id(session.wrapping_add(1), |_| panic!("missing session"))
            .is_none()
    );
    for by_session in [false, true] {
        let bytes = b"scoped image";
        while let Err(error) = publication.offer(bytes) {
            assert!(error.is_retryable());
            assert!(Instant::now() < deadline);
        }
        let mut received = false;
        while !received {
            let mut inspect = |image: &AeronImageRef| {
                assert_eq!(image.session_id().unwrap(), session);
                image
                    .poll_fn(
                        |payload, _| {
                            assert_eq!(payload, bytes);
                            received = true;
                        },
                        1,
                    )
                    .unwrap()
            };
            let fragments = if by_session {
                subscription.with_image_by_session_id(session, &mut inspect)
            } else {
                subscription.with_image_at_index(0, &mut inspect)
            }
            .unwrap();
            assert_eq!(fragments, i32::from(received));
            assert!(Instant::now() < deadline);
        }
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let fail = |_: &AeronImageRef| -> () { std::panic::panic_any(789usize) };
            if by_session {
                subscription.with_image_by_session_id(session, fail);
            } else {
                subscription.with_image_at_index(0, fail);
            }
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<usize>(), Some(&789));
        assert_eq!(
            subscription.with_image_at_index(0, |image| image.session_id().unwrap()),
            Some(session)
        );
    }
}

#[test]
fn counter_labels_use_only_native_written_bytes() {
    let driver = driver();
    let client = connect(&driver);
    for label in [
        String::new(),
        "abc\0def".to_owned(),
        "\u{e9}\u{20ac}\u{1f980}".to_owned(),
        "x".repeat(380),
    ] {
        let counter = client.add_counter(1001, &[], &label, Duration::from_secs(5)).unwrap();
        let id = counter.get_constants().unwrap().counter_id();
        let reader = client.counters_reader();
        for capacity in (0..=label.len() + 1).chain([512, 4096, 65536]) {
            let mut dst = "z".repeat(capacity);
            let capacity = dst.capacity();
            let bytes = &label.as_bytes()[..label.len().min(capacity)];
            let valid = std::str::from_utf8(bytes)
                .unwrap_or_else(|error| std::str::from_utf8(&bytes[..error.valid_up_to()]).unwrap());
            let mut buffer = Vec::with_capacity(capacity);
            let written = reader.counter_label_uninit(id, buffer.spare_capacity_mut()).unwrap();
            assert_eq!(written, bytes.len());
            // SAFETY: the native call initialized the returned number of bytes.
            unsafe { buffer.set_len(written) };
            assert_eq!(buffer, bytes);
            for _ in 0..2 {
                reader.get_counter_label_into(id, &mut dst).unwrap();
                assert_eq!(dst, valid);
                assert_eq!(dst.capacity(), capacity);
            }
            for bad_id in [-1, reader.max_counter_id() + 1, i32::MAX] {
                assert!(
                    reader
                        .counter_label_uninit(bad_id, buffer.spare_capacity_mut())
                        .is_err()
                );
                assert!(reader.get_counter_label_into(bad_id, &mut dst).is_err());
                assert!(dst.is_empty());
                assert_eq!(dst.capacity(), capacity);
            }
        }
    }
}

#[test]
fn local_reserved_slots_replace_during_native_offers_and_recover_after_panics() {
    use std::rc::Rc;
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 1004);
    let exclusive = client
        .add_exclusive_publication(AERON_IPC_STREAM, 1004, Duration::from_secs(5))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !exclusive.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    struct CountDrop(Rc<Cell<usize>>);
    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }
    for exclusive_lane in [false, true] {
        let slot = AeronReservedValueSupplierLocalSlot::new(|| 7);
        let handler = Handler::new(slot.clone());
        let offer = || loop {
            let result = if exclusive_lane {
                exclusive.offer_with_reserved_value(b"local slot", Some(&handler))
            } else {
                publication.offer_with_reserved_value(b"local slot", Some(&handler))
            };
            match result {
                Ok(_) => break,
                Err(error) => assert!(error.is_retryable(), "{error}"),
            }
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        };
        let receive = |expected| {
            let mut received = false;
            while !received {
                subscription
                    .poll_fn(
                        |bytes, header| {
                            assert_eq!(bytes, b"local slot");
                            assert_eq!(header.reserved_value(), Some(expected));
                            received = true;
                        },
                        1,
                    )
                    .unwrap();
                assert!(Instant::now() < deadline);
            }
        };
        offer();
        receive(7);
        let drops = Rc::new(Cell::new(0));
        let captured = CountDrop(drops.clone());
        let replacement = slot.clone();
        slot.set(move |_| {
            assert_eq!(captured.0.get(), 0);
            replacement.set(|_| 456);
            assert_eq!(captured.0.get(), 0);
            123
        });
        offer();
        receive(123);
        assert_eq!(drops.get(), 1);
        offer();
        receive(456);
        slot.clear();
        offer();
        receive(7);
        let clearing = slot.clone();
        slot.set(move |_| {
            clearing.clear();
            789
        });
        offer();
        receive(789);
        offer();
        receive(7);
        slot.set(|_| std::panic::panic_any(891usize));
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(offer)).unwrap_err();
        assert_eq!(panic.downcast_ref::<usize>(), Some(&891));
        receive(0);
        let mut recursive = slot.clone();
        slot.set(move |frame| recursive.handle_aeron_reserved_value_supplier(frame));
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(offer)).is_err());
        receive(0);
        slot.set(|_| 654);
        offer();
        receive(654);
        slot.clear();
        let max_payload = publication.max_payload_length().unwrap();
        let bytes = vec![7; max_payload + 17];
        let replacement = slot.clone();
        slot.set(move |_| {
            replacement.set(|_| 456);
            123
        });
        loop {
            let result = if exclusive_lane {
                exclusive.offer_with_reserved_value(&bytes, Some(&handler))
            } else {
                publication.offer_with_reserved_value(&bytes, Some(&handler))
            };
            match result {
                Ok(_) => break,
                Err(error) => assert!(error.is_retryable(), "{error}"),
            }
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let mut received = 0;
        let mut fragments = 0;
        while received < bytes.len() {
            subscription
                .poll_fn(
                    |fragment, header| {
                        assert!(fragment.iter().all(|&byte| byte == 7));
                        assert_eq!(header.reserved_value(), Some(if fragments == 0 { 123 } else { 456 }));
                        received += fragment.len();
                        fragments += 1;
                    },
                    2,
                )
                .unwrap();
            assert!(Instant::now() < deadline);
        }
        assert_eq!(received, bytes.len());
        assert_eq!(fragments, 2);
        slot.clear();
    }
}

#[test]
fn borrowed_reserved_suppliers_cover_fragments_errors_and_panics() {
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 1002);
    let exclusive = client
        .add_exclusive_publication(AERON_IPC_STREAM, 1002, Duration::from_secs(5))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !exclusive.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    for exclusive_lane in [false, true] {
        let max_payload = publication.max_payload_length().unwrap();
        for length in [0, 32, 256, 1408, max_payload + 17] {
            let bytes = vec![7u8; length];
            let mut calls = 0;
            loop {
                let mut supplier = |frame: &mut [u8]| {
                    assert!(frame.len() >= 32);
                    calls += 1;
                    123
                };
                let result = if exclusive_lane {
                    exclusive.offer_with_reserved_value_fn(&bytes, &mut supplier)
                } else {
                    publication.offer_with_reserved_value_fn(&bytes, &mut supplier)
                };
                match result {
                    Ok(_) => break,
                    Err(error) => assert!(error.is_retryable(), "{error}"),
                }
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            assert_eq!(calls, length.div_ceil(max_payload).max(1));
            let received = Cell::new(false);
            let mut assembler = FragmentAssembler::new(|message: &[u8], header: &AeronHeader| {
                assert_eq!(message, bytes);
                assert_eq!(header.reserved_value(), Some(123));
                assert!(!received.replace(true));
            })
            .unwrap();
            while !received.get() {
                assembler.poll(&subscription, 64).unwrap();
                assert!(Instant::now() < deadline);
            }
        }

        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let supplier = |_: &mut [u8]| -> i64 { std::panic::panic_any(123usize) };
            if exclusive_lane {
                exclusive.offer_with_reserved_value_fn(b"panic", supplier).unwrap();
            } else {
                publication.offer_with_reserved_value_fn(b"panic", supplier).unwrap();
            }
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<usize>(), Some(&123));
        let mut received = false;
        while !received {
            subscription
                .poll_fn(
                    |bytes, header| {
                        assert_eq!(bytes, b"panic");
                        assert_eq!(header.reserved_value(), Some(0));
                        received = true;
                    },
                    64,
                )
                .unwrap();
            assert!(Instant::now() < deadline);
        }
        let position = if exclusive_lane {
            exclusive.offer_with_reserved_value_fn(b"after", |_| 456)
        } else {
            publication.offer_with_reserved_value_fn(b"after", |_| 456)
        }
        .unwrap();
        assert!(position >= 0);
        let mut received = false;
        while !received {
            subscription
                .poll_fn(
                    |bytes, header| {
                        assert_eq!(bytes, b"after");
                        assert_eq!(header.reserved_value(), Some(456));
                        received = true;
                    },
                    64,
                )
                .unwrap();
            assert!(Instant::now() < deadline);
        }
    }

    let disconnected = client
        .add_publication(AERON_IPC_STREAM, 1003, Duration::from_secs(5))
        .unwrap();
    assert!(matches!(
        disconnected.offer_with_reserved_value_fn(b"", |_| panic!("disconnected callback")),
        Err(AeronOfferError::NotConnected)
    ));
    let disconnected = client
        .add_exclusive_publication(AERON_IPC_STREAM, 1003, Duration::from_secs(5))
        .unwrap();
    assert!(matches!(
        disconnected.offer_with_reserved_value_fn(b"", |_| panic!("disconnected callback")),
        Err(AeronOfferError::NotConnected)
    ));
}

fn driver() -> EmbeddedDriver {
    // Tests run in parallel, so a clock reading alone can repeat and two drivers would share a directory
    static NEXT_DRIVER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let directory = std::env::temp_dir().join(format!(
        "rusteron-threads-{}-{}-{}",
        std::process::id(),
        NEXT_DRIVER.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        Aeron::nano_clock()
    ));
    EmbeddedDriver::launch_with(|context| {
        context
            .set_dir(&directory.to_string_lossy().into_c_string())
            .map(|_| ())
    })
    .unwrap()
}

fn connect(driver: &EmbeddedDriver) -> Aeron {
    Aeron::connect_dir(driver.dir()).unwrap()
}

fn pair(client: &Aeron, stream: i32) -> (AeronPublication, AeronSubscription) {
    let publication = client
        .add_publication(AERON_IPC_STREAM, stream, Duration::from_secs(5))
        .unwrap();
    let subscription = client
        .add_subscription(
            AERON_IPC_STREAM,
            stream,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !publication.is_connected() {
        assert!(Instant::now() < deadline, "publication did not connect");
        std::thread::yield_now();
    }
    (publication, subscription)
}

#[test]
fn cloned_publications_publish_from_several_threads_and_keep_the_client_alive() {
    const THREADS: usize = 4;
    const MESSAGES: usize = 1000;
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8601);
    let start = Arc::new(Barrier::new(THREADS + 1));
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut workers = Vec::new();
    for producer in 0..THREADS {
        let publication = publication.clone();
        let start = start.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            for sequence in 0..MESSAGES {
                let id = (producer * MESSAGES + sequence) as u64;
                while publication.offer(&id.to_le_bytes()).is_err() {
                    assert!(Instant::now() < deadline, "publisher stalled");
                    std::thread::yield_now();
                }
            }
        }));
    }
    // Closing these clones must leave the workers' handles usable.
    publication.close().unwrap();
    client.close().unwrap();
    start.wait();
    let mut seen = vec![false; THREADS * MESSAGES];
    let mut received = 0;
    while received < seen.len() {
        subscription
            .poll_fn(
                |bytes, _| {
                    let id = u64::from_le_bytes(bytes.try_into().unwrap()) as usize;
                    assert!(!seen[id], "duplicate message {id}");
                    seen[id] = true;
                    received += 1;
                },
                64,
            )
            .unwrap();
        assert!(Instant::now() < deadline, "receiver stalled at {received}");
    }
    for worker in workers {
        worker.join().unwrap();
    }
    assert!(seen.into_iter().all(|value| value));
}

#[test]
fn subscription_handoff_preserves_position_while_another_thread_publishes() {
    const MESSAGES: u64 = 1000;
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8610);
    let deadline = Instant::now() + Duration::from_secs(15);
    let handoff = Arc::new(Barrier::new(2));
    let publisher_handoff = handoff.clone();
    let publisher = std::thread::spawn(move || {
        for sequence in 0..MESSAGES {
            if sequence == MESSAGES / 2 {
                publisher_handoff.wait();
            }
            while let Err(error) = publication.offer(&sequence.to_le_bytes()) {
                assert!(error.is_retryable(), "{error}");
                assert!(Instant::now() < deadline, "publisher stalled");
                std::thread::yield_now();
            }
        }
    });
    let mut received = 0;
    while received < MESSAGES / 2 {
        let limit = (MESSAGES / 2 - received).min(64) as usize;
        subscription
            .poll_fn(
                |bytes, _| {
                    assert_eq!(u64::from_le_bytes(bytes.try_into().unwrap()), received);
                    received += 1;
                },
                limit,
            )
            .unwrap();
        assert!(Instant::now() < deadline, "first polling thread stalled");
    }
    // Move the sole subscription owner, including its existing image positions.
    drop(client);
    let receiver = std::thread::spawn(move || {
        // The publisher sends the remaining half only after the handoff.
        handoff.wait();
        while received < MESSAGES {
            subscription
                .poll_fn(
                    |bytes, _| {
                        assert_eq!(u64::from_le_bytes(bytes.try_into().unwrap()), received);
                        received += 1;
                    },
                    64,
                )
                .unwrap();
            assert!(Instant::now() < deadline, "second polling thread stalled");
        }
        received
    });
    publisher.join().unwrap();
    assert_eq!(receiver.join().unwrap(), MESSAGES);
}

#[test]
fn exclusive_publication_is_created_and_claimed_on_its_own_thread() {
    const MESSAGES: u64 = 1000;
    let driver = driver();
    let client = connect(&driver);
    let subscription = client
        .add_subscription(
            c"aeron:ipc",
            8611,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let publisher = std::thread::spawn(move || {
        // Aeron is shared, but this exclusive publication and its clone stay local.
        let publication = client
            .add_exclusive_publication(c"aeron:ipc", 8611, Duration::from_secs(5))
            .unwrap();
        let local = publication.clone();
        drop(publication);
        drop(client);
        for sequence in 0..MESSAGES {
            loop {
                match local.try_claim_owned(8) {
                    Ok(mut claim) => {
                        claim.data().copy_from_slice(&sequence.to_le_bytes());
                        claim.commit().unwrap();
                        break;
                    }
                    Err(error) => assert!(error.is_retryable(), "{error}"),
                }
                assert!(Instant::now() < deadline, "exclusive publisher stalled");
                std::thread::yield_now();
            }
        }
    });
    let mut received = 0;
    while received < MESSAGES {
        subscription
            .poll_fn(
                |bytes, _| {
                    assert_eq!(u64::from_le_bytes(bytes.try_into().unwrap()), received);
                    received += 1;
                },
                64,
            )
            .unwrap();
        assert!(Instant::now() < deadline, "receiver stalled at {received}");
    }
    publisher.join().unwrap();
    assert_eq!(received, MESSAGES);
}

#[test]
fn closing_a_publication_clone_does_not_invalidate_an_active_claim() {
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8602);
    let other = publication.clone();
    let mut claim = publication.try_claim_owned(8).unwrap();
    other.close().unwrap();
    claim.data().copy_from_slice(b"claimed!");
    claim.commit().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut received = false;
    while !received {
        subscription
            .poll_fn(
                |bytes, _| {
                    assert_eq!(bytes, b"claimed!");
                    received = true;
                },
                10,
            )
            .unwrap();
        assert!(Instant::now() < deadline);
    }
}

#[test]
fn native_assembler_delivers_fragmented_messages_after_a_delegate_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;

    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8605);
    let length = publication.max_payload_length().unwrap() + 17;
    let payload = vec![7u8; length];
    let calls = Rc::new(Cell::new(0));
    let callback_calls = calls.clone();
    let mut assembler = FragmentAssembler::new(move |bytes: &[u8], _: &AeronHeader| {
        assert_eq!(bytes.len(), length);
        assert_eq!(bytes.first(), Some(&7));
        assert_eq!(bytes.last(), Some(&7));
        let call = callback_calls.get() + 1;
        callback_calls.set(call);
        assert_ne!(call, 1, "delegate panic for recovery test");
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    for message in 1..=2 {
        while publication.offer(&payload).is_err() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        while calls.get() < message {
            let result = catch_unwind(AssertUnwindSafe(|| assembler.poll(&subscription, 64).unwrap()));
            assert_eq!(result.is_err(), message == 1 && calls.get() == 1);
            assert!(Instant::now() < deadline);
        }
    }
    assert_eq!(calls.get(), 2);
}

#[test]
fn counter_output_getters_handle_success_and_unwritten_error_outputs() {
    #[cfg(feature = "log-c-bindings")]
    rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
    let driver = driver();
    let client = connect(&driver);
    let counter = client
        .add_counter(86, &[], "output-initialization", Duration::from_secs(5))
        .unwrap();
    let constants = counter.get_constants().unwrap();
    let reader = client.counters_reader();
    let id = constants.counter_id();
    assert_eq!(reader.counter_registration_id(id).unwrap(), constants.registration_id());
    assert_eq!(reader.counter_owner_id(id).unwrap(), client.client_id());
    assert_eq!(reader.counter_reference_id(id).unwrap(), 0);
    assert_eq!(reader.counter_type_id(id).unwrap(), 86);
    assert_eq!(reader.counter_type(id).unwrap(), AeronCounterTypeId::from_code(86));
    assert_eq!(reader.counter_record_state(id).unwrap(), AeronCounterState::Allocated);
    assert_eq!(
        reader.counter_state(id).unwrap(),
        bindings::AERON_COUNTER_RECORD_ALLOCATED as i32
    );
    assert_eq!(
        reader.free_for_reuse_deadline_ms(id).unwrap(),
        bindings::AERON_COUNTER_NOT_FREE_TO_REUSE as i64
    );

    // These native error paths return without writing the output pointer.
    for invalid in [-1, i32::MAX] {
        assert!(reader.counter_registration_id(invalid).is_err());
        assert!(reader.counter_owner_id(invalid).is_err());
        assert!(reader.counter_reference_id(invalid).is_err());
        assert!(reader.counter_type_id(invalid).is_err());
        assert!(reader.counter_state(invalid).is_err());
        assert!(reader.counter_type(invalid).is_err());
        assert!(reader.counter_record_state(invalid).is_err());
        assert!(reader.free_for_reuse_deadline_ms(invalid).is_err());
    }
}

#[test]
fn typed_counter_reader_methods_match_the_raw_ones() {
    let driver = driver();
    let client = connect(&driver);
    let reader = client.counters_reader();

    // The driver allocates system counter ids from the enum values
    let version = reader
        .system_counter_value(AeronSystemCounterType::ControlProtocolVersion)
        .unwrap();
    assert_eq!(
        version,
        reader
            .get_counter_value(AeronSystemCounterType::ControlProtocolVersion as i32)
            .unwrap()
    );
    assert!(version > 0);
    assert_eq!(
        reader.counter_type(AeronSystemCounterType::BytesSent as i32).unwrap(),
        AeronCounterTypeId::SystemCounter
    );

    // The driver adds the client heartbeat counter, keyed by the client id, on the first
    // client command, so it exists once `add_counter` returns
    let counter = client
        .add_counter(1_000_001, &[], "application type", Duration::from_secs(5))
        .unwrap();
    let id = counter.get_constants().unwrap().counter_id();
    let heartbeat = reader
        .find_by_counter_type_and_registration_id(AeronCounterTypeId::ClientHeartbeatTimestamp, client.client_id());
    assert!(heartbeat.is_some());
    assert_eq!(
        heartbeat,
        reader
            .find_by_type_and_registration_id(AeronCounterTypeId::ClientHeartbeatTimestamp.code(), client.client_id())
    );
    assert_eq!(
        reader.find_by_counter_type(AeronCounterTypeId::ClientHeartbeatTimestamp, |_| false),
        None
    );

    let mut raw = Vec::new();
    reader.foreach_counter_fn(|value, id, type_id, _, label| raw.push((value, id, type_id, label.to_owned())));
    let mut typed = Vec::new();
    reader.foreach_typed_counter_fn(|value, id, counter_type, _, label| {
        typed.push((value, id, counter_type.code(), label.to_owned()))
    });
    assert_eq!(raw, typed);
    let mut application = None;
    reader.foreach_typed_counter_fn(|_, counter_id, counter_type, _, _| {
        if counter_id == id {
            application = Some(counter_type);
        }
    });
    assert_eq!(application, Some(AeronCounterTypeId::Unknown(1_000_001)));
    assert_eq!(
        reader.find_by_counter_type(AeronCounterTypeId::Unknown(1_000_001), |_| true),
        Some(id)
    );
}

#[test]
fn shared_counter_updates_are_atomic_after_the_client_handle_is_dropped() {
    let driver = driver();
    let client = connect(&driver);
    let counter = client
        .add_counter(86, &[], "thread-safety", Duration::from_secs(5))
        .unwrap();
    drop(client);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let counter = &counter;
            scope.spawn(move || {
                for _ in 0..10_000 {
                    counter.addr_atomic().fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(counter.addr_atomic().load(Ordering::Relaxed), 40_000);
}

#[test]
fn contexts_cannot_be_reconfigured_after_native_use() {
    let driver = driver();
    assert!(driver.context().set_dir_delete_on_shutdown(false).is_err());
    let context = AeronContext::new().unwrap();
    context.set_dir(&driver.dir().into_c_string()).unwrap();
    let alias = context.clone();
    let client = Aeron::new(&context).unwrap();
    assert!(alias.set_driver_timeout_ms(1000).is_err());
    assert!(Aeron::new(&alias).is_err());
    client.start().unwrap();
    assert!(client.context().set_driver_timeout_ms(1000).is_err());
}

#[test]
fn failed_client_initialization_leaves_the_context_configurable() {
    let context = AeronContext::new().unwrap();
    let directory = std::env::temp_dir().join(format!("rusteron-missing-{}", Aeron::nano_clock()));
    context.set_dir(&directory.to_string_lossy().into_c_string()).unwrap();
    context.set_driver_timeout_ms(1).unwrap();
    assert!(Aeron::new(&context).is_err());
    context.set_driver_timeout_ms(2).unwrap();
}

#[test]
fn borrowed_driver_context_cannot_retain_native_pointers() {
    let context = AeronDriverContext::new().unwrap();
    let context = context.as_ref();
    // SAFETY: the borrowed setter rejects this empty value before passing it to C.
    let tracker = unsafe { rusteron_media_driver::AeronDutyCycleTracker::new_zeroed_on_heap() };
    assert!(context.set_sender_duty_cycle_tracker(&tracker).is_err());
    // SAFETY: the borrowed setter rejects this empty value before passing it to C.
    let manager = unsafe { rusteron_media_driver::AeronPortManager::new_zeroed_on_heap() };
    assert!(context.set_sender_port_manager(&manager).is_err());
}

#[test]
fn a_shared_client_starts_its_native_background_conductor_once() {
    let driver = driver();
    let context = AeronContext::new().unwrap();
    context.set_dir(&driver.dir().into_c_string()).unwrap();
    let client = Aeron::new(&context).unwrap();
    let start = Barrier::new(4);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    client.start()
                })
            })
            .collect();
        let mut succeeded = 0;
        for worker in workers {
            match worker.join().unwrap() {
                Ok(_) => succeeded += 1,
                Err(error) => assert!(error.message().unwrap().contains("already running")),
            }
        }
        assert!(succeeded > 0);
    });
    client.start().unwrap();
    assert!(!client.is_closed());
}

#[test]
fn a_shared_callback_can_be_called_by_several_native_conductors() {
    let driver = driver();
    let calls = Arc::new(AtomicUsize::new(0));
    let state = calls.clone();
    // Reuse the same mutable callback on two native conductor threads.
    let handler = SharedHandler::new_shared(move |_: &AeronCountersReaderRef, _: i64, _: i32| {
        state.fetch_add(1, Ordering::Relaxed);
    });
    let mut clients = Vec::new();
    for _ in 0..2 {
        let context = AeronContext::new().unwrap();
        context.set_dir(&driver.dir().into_c_string()).unwrap();
        context.set_on_available_counter(Some(handler.clone())).unwrap();
        let client = Aeron::new(&context).unwrap();
        client.start().unwrap();
        clients.push(client);
    }
    let counter = clients[0]
        .add_counter(86, &[], "callback-safety", Duration::from_secs(5))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while calls.load(Ordering::Relaxed) < 2 {
        assert!(
            Instant::now() < deadline,
            "both conductors did not deliver the callback"
        );
        std::thread::yield_now();
    }
    drop(counter);
    drop(clients);
}

#[test]
fn committed_claims_publish_payload_and_headers_to_another_thread() {
    const MESSAGES: u64 = 2000;
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8606);
    let deadline = Instant::now() + Duration::from_secs(15);
    let publisher = std::thread::spawn(move || {
        for sequence in 0..MESSAGES {
            loop {
                if let Ok(mut claim) = publication.try_claim_owned(32) {
                    claim.data().fill(sequence as u8);
                    claim.data()[..8].copy_from_slice(&sequence.to_le_bytes());
                    claim.set_reserved_value(sequence as i64);
                    claim.commit().unwrap();
                    break;
                }
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
        }
    });
    let mut received = 0;
    while received < MESSAGES {
        subscription
            .poll_fn(
                |bytes, header| {
                    assert_eq!(u64::from_le_bytes(bytes[..8].try_into().unwrap()), received);
                    assert!(bytes[8..].iter().all(|&b| b == received as u8));
                    assert_eq!(header.reserved_value(), Some(received as i64));
                    received += 1;
                },
                64,
            )
            .unwrap();
        assert!(Instant::now() < deadline);
    }
    publisher.join().unwrap();
}

#[test]
fn vectored_offers_handle_empty_parts_capacity_and_fragmentation() {
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8607);
    let exclusive = client
        .add_exclusive_publication(AERON_IPC_STREAM, 8607, Duration::from_secs(5))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !exclusive.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let large = vec![9; publication.max_payload_length().unwrap() + 17];
    let mut cases: Vec<Vec<&[u8]>> = vec![
        vec![],
        vec![b""],
        vec![b"", b"a", b"", b"bc", b""],
        vec![b"a"; MAX_OFFER_PARTS],
        vec![b"", &large[..10], b"", &large[10..], b""],
    ];
    let distinct = b"abcdefgh";
    for count in 1..=MAX_OFFER_PARTS {
        cases.push(distinct[..count].chunks(1).collect());
        let mut fragmented: Vec<_> = large.chunks(large.len() / count).take(count - 1).collect();
        fragmented.push(&large[(large.len() / count) * (count - 1)..]);
        cases.push(fragmented);
    }
    for (exclusive_lane, prepared) in [(false, false), (true, false), (false, true), (true, true)] {
        for parts in &cases {
            let vectors: Vec<_> = parts.iter().map(|part| AeronIoSlice::new(part)).collect();
            for _ in 0..2 {
                let expected = parts.concat();
                let received = std::rc::Rc::new(Cell::new(false));
                let callback_received = received.clone();
                let mut assembler = FragmentAssembler::new(move |bytes: &[u8], _: &AeronHeader| {
                    assert_eq!(bytes, expected);
                    assert!(!callback_received.replace(true), "duplicate message");
                })
                .unwrap();
                loop {
                    let result = match (exclusive_lane, prepared) {
                        (true, true) => exclusive.offer_vectored(&vectors),
                        (false, true) => publication.offer_vectored(&vectors),
                        (true, false) => exclusive.offer_parts(parts),
                        (false, false) => publication.offer_parts(parts),
                    };
                    match result {
                        Ok(_) => break,
                        Err(error) => assert!(error.is_retryable(), "{error}"),
                    }
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
                while !received.get() {
                    assembler.poll(&subscription, 64).unwrap();
                    assert!(Instant::now() < deadline);
                }
            }
        }
    }
    let too_many_vectors = [AeronIoSlice::new(b""); MAX_OFFER_PARTS + 1];
    assert!(matches!(
        publication.offer_vectored(&too_many_vectors),
        Err(AeronOfferError::TooManyParts)
    ));
    assert!(matches!(
        exclusive.offer_vectored(&too_many_vectors),
        Err(AeronOfferError::TooManyParts)
    ));
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<AeronIoSlice<'_>>();
    assert!(AeronIoSlice::new(b"").is_empty());
    assert_eq!(AeronIoSlice::new(b"abc").len(), 3);
    let too_many = [b"".as_slice(); MAX_OFFER_PARTS + 1];
    assert!(matches!(
        publication.offer_parts(&too_many),
        Err(AeronOfferError::TooManyParts)
    ));
    assert!(matches!(
        exclusive.offer_parts(&too_many),
        Err(AeronOfferError::TooManyParts)
    ));
}

#[test]
fn owned_assembler_borrows_callback_state_and_recovers_after_a_fragmented_panic() {
    struct Capture<'a> {
        seen: &'a mut Vec<Vec<u8>>,
        calls: usize,
        panic_next: bool,
    }
    impl AeronFragmentHandlerCallback for Capture<'_> {
        fn handle_aeron_fragment_handler(&mut self, bytes: &[u8], header: &AeronHeader) {
            assert_eq!(header.stream_id(), Some(8608));
            self.calls += 1;
            if std::mem::take(&mut self.panic_next) {
                panic!("owned assembler recovery");
            }
            self.seen.push(bytes.to_vec());
        }
    }
    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8608);
    let mut seen = Vec::new();
    let large = vec![7; publication.max_payload_length().unwrap() * 3 + 17];
    let deadline = Instant::now() + Duration::from_secs(15);
    {
        let mut assembler = FragmentAssembler::new(Capture {
            seen: &mut seen,
            calls: 0,
            panic_next: false,
        })
        .unwrap();
        for (index, bytes) in [b"small".as_slice(), large.as_slice(), large.as_slice()]
            .into_iter()
            .enumerate()
        {
            assembler.handler_mut().panic_next = index == 1;
            while publication.offer(bytes).is_err() {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            let mut panicked = false;
            while assembler.handler().calls <= index {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    assembler.poll(&subscription, 1).unwrap();
                }));
                if let Err(payload) = result {
                    assert_eq!(payload.downcast_ref::<&str>(), Some(&"owned assembler recovery"));
                    assert!(!panicked);
                    panicked = true;
                }
                assert!(Instant::now() < deadline);
            }
            assert_eq!(panicked, index == 1);
        }
        assert_eq!(assembler.handler().seen.len(), 2);
    }
    assert_eq!(seen, [b"small".to_vec(), large]);
}

#[test]
fn owned_assembler_drops_its_callback_once() {
    struct Counted(Arc<AtomicUsize>);
    impl AeronFragmentHandlerCallback for Counted {
        fn handle_aeron_fragment_handler(&mut self, _: &[u8], _: &AeronHeader) {}
    }
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let drops = Arc::new(AtomicUsize::new(0));
    let assembler = FragmentAssembler::new(Counted(drops.clone())).unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(assembler);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[test]
fn controlled_owned_assembler_retries_a_fragmented_message_after_abort() {
    use bindings::aeron_controlled_fragment_handler_action_t::{AERON_ACTION_ABORT, AERON_ACTION_CONTINUE};

    struct Capture<'a> {
        seen: &'a mut Vec<Vec<u8>>,
        abort_next: bool,
    }
    impl AeronControlledFragmentHandlerCallback for Capture<'_> {
        fn handle_aeron_controlled_fragment_handler(
            &mut self,
            bytes: &[u8],
            _: &AeronHeader,
        ) -> bindings::aeron_controlled_fragment_handler_action_t {
            self.seen.push(bytes.to_vec());
            if std::mem::take(&mut self.abort_next) {
                AERON_ACTION_ABORT
            } else {
                AERON_ACTION_CONTINUE
            }
        }
    }

    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8610);
    let large = vec![0x5a; publication.max_payload_length().unwrap() * 2 + 17];
    let deadline = Instant::now() + Duration::from_secs(15);
    while publication.offer(&large).is_err() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }

    let mut seen = Vec::new();
    {
        let mut assembler = ControlledFragmentAssembler::new(Capture {
            seen: &mut seen,
            abort_next: true,
        })
        .unwrap();
        assert!(!assembler.delete_session_buffer(publication.session_id()));
        while assembler.handler().seen.len() < 2 {
            assembler.poll(&subscription, 1).unwrap();
            assert!(
                Instant::now() < deadline,
                "controlled assembler did not retry the final fragment"
            );
        }
        assert!(!assembler.handler().abort_next);
    }
    assert_eq!(seen, [large.clone(), large]);
}

#[test]
fn controlled_owned_assembler_resumes_panic_and_retries() {
    struct Capture<'a> {
        seen: &'a mut Vec<Vec<u8>>,
        panic_next: bool,
    }
    impl AeronControlledFragmentHandlerCallback for Capture<'_> {
        fn handle_aeron_controlled_fragment_handler(
            &mut self,
            bytes: &[u8],
            _: &AeronHeader,
        ) -> bindings::aeron_controlled_fragment_handler_action_t {
            self.seen.push(bytes.to_vec());
            if std::mem::take(&mut self.panic_next) {
                panic!("controlled owned assembler panic");
            }
            bindings::aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE
        }
    }

    let driver = driver();
    let client = connect(&driver);
    let (publication, subscription) = pair(&client, 8611);
    let large = vec![0x4b; publication.max_payload_length().unwrap() * 2 + 17];
    let deadline = Instant::now() + Duration::from_secs(15);
    while publication.offer(&large).is_err() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }

    let mut seen = Vec::new();
    {
        let mut assembler = ControlledFragmentAssembler::new(Capture {
            seen: &mut seen,
            panic_next: true,
        })
        .unwrap();
        let panic_payload = loop {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| assembler.poll(&subscription, 1))) {
                Ok(result) => {
                    result.unwrap();
                }
                Err(payload) => break payload,
            }
            assert!(Instant::now() < deadline, "fragmented message was not delivered");
        };
        assert_eq!(
            panic_payload.downcast_ref::<&str>(),
            Some(&"controlled owned assembler panic")
        );
        while assembler.handler().seen.len() < 2 {
            assembler.poll(&subscription, 1).unwrap();
            assert!(Instant::now() < deadline, "panicked message was not retried");
        }
    }
    assert_eq!(seen, [large.clone(), large]);
}

#[test]
fn controlled_owned_assembler_drops_its_callback_once() {
    struct Counted(Arc<AtomicUsize>);
    impl AeronControlledFragmentHandlerCallback for Counted {
        fn handle_aeron_controlled_fragment_handler(
            &mut self,
            _: &[u8],
            _: &AeronHeader,
        ) -> bindings::aeron_controlled_fragment_handler_action_t {
            bindings::aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE
        }
    }
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let drops = Arc::new(AtomicUsize::new(0));
    let assembler = ControlledFragmentAssembler::new(Counted(drops.clone())).unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(assembler);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

/// The typed `try_claim` wrappers map native sentinels to errors and expose the claimed
/// term buffer, and the fragment header of a polled message points back to its image
#[test]
fn typed_claims_map_errors_and_write_through_the_claimed_buffer() {
    let driver = driver();
    let client = connect(&driver);
    let lonely = client
        .add_exclusive_publication(AERON_IPC_STREAM, 8701, Duration::from_secs(5))
        .unwrap();
    let claim = AeronBufferClaim::default();
    assert_eq!(lonely.try_claim(8, &claim), Err(AeronOfferError::NotConnected));
    assert_eq!(lonely.try_claim_raw(8, &claim), -1);

    let (publication, subscription) = pair(&client, 8702);
    let mut claim = AeronBufferClaim::default();
    assert!(publication.try_claim(4, &claim).unwrap() > 0);
    assert_eq!(claim.data().len(), 4);
    claim.data().copy_from_slice(b"ping");
    claim.frame_header_mut().expect("claimed frame header").reserved_value = 77;
    claim.commit().unwrap();

    let mut received = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while received.is_none() {
        assert!(Instant::now() < deadline, "claimed message did not arrive");
        subscription
            .poll_fn(
                |buffer, header| {
                    assert!(header.image().is_some());
                    received = Some((buffer.to_vec(), header.reserved_value()));
                },
                10,
            )
            .unwrap();
    }
    assert_eq!(received, Some((b"ping".to_vec(), Some(77))));
}

#[test]
fn new_blocking_times_out_without_a_driver() {
    let directory = std::env::temp_dir().join(format!("rusteron-no-driver-{}", Aeron::nano_clock()));
    let context = AeronContext::new().unwrap();
    context.set_dir(&directory.to_string_lossy().into_c_string()).unwrap();
    context.set_driver_timeout_ms(50).unwrap();
    let start = Instant::now();
    let error = Aeron::new_blocking(&context, Duration::from_millis(100)).unwrap_err();
    assert_eq!(error.kind(), AeronErrorType::TimedOut);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn addr_atomic_rejects_ids_outside_the_counters_buffer() {
    let driver = driver();
    let client = connect(&driver);
    let reader = client.counters_reader();
    for id in [-1, reader.max_counter_id() + 1] {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reader.addr_atomic(id);
        }));
        assert!(result.is_err(), "counter id {id}");
    }
    reader.addr_atomic(reader.max_counter_id());
}
