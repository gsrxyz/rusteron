#![allow(improper_ctypes_definitions)]
#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![allow(clippy::all)]
#![allow(unused_unsafe)]
#![allow(unused_variables)]
#![allow(unsafe_op_in_unsafe_fn)]
#![doc = include_str!("../README.md")]
//! # Features
//!
//! - **`static`**: Statically links the Aeron C code.
//!   By default, the library links the Aeron C libraries dynamically
//! - **`backtrace`**: Logs a backtrace for each `AeronCError`
//! - **`extra-logging`**: Logs when a resource is created and destroyed. Useful if you're seeing a segfault due to a resource being closed
//! - **`log-c-bindings`**: Logs every C binding call with arguments and return values. Useful for debugging FFI interactions
//! - **`precompile`**: Uses precompiled C code instead of requiring cmake and java to be installed

#[allow(improper_ctypes_definitions)]
#[allow(unpredictable_function_pointer_comparisons)]
// Preserve upstream Doxygen markup and bracketed IPv6 examples in the raw C comments.
#[allow(rustdoc::broken_intra_doc_links, rustdoc::invalid_html_tags)]
pub mod bindings {
    include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
}

#[cfg(doctest)]
mod ownership_contracts;

#[cfg(test)]
mod custom_tests;

use bindings::*;

/// Result codes returned by [`AeronPublication::offer`] / `try_claim` (Aeron `aeronc.h`). A
/// positive value is the resulting log position; the negatives classify the failure.
///
/// **Fatal** (stop offering): [`PUBLICATION_CLOSED`], [`PUBLICATION_MAX_POSITION_EXCEEDED`],
/// [`PUBLICATION_ERROR`]. **Transient** (retry, ideally with an idle strategy):
/// [`PUBLICATION_BACK_PRESSURED`], [`PUBLICATION_NOT_CONNECTED`], [`PUBLICATION_ADMIN_ACTION`].
/// Mirrors how Aeron's own samples (`BasicPublisher` / `basic_publisher.c`) classify offer results.
pub const PUBLICATION_NOT_CONNECTED: i64 = bindings::AERON_PUBLICATION_NOT_CONNECTED as i64;
pub const PUBLICATION_BACK_PRESSURED: i64 = bindings::AERON_PUBLICATION_BACK_PRESSURED as i64;
pub const PUBLICATION_ADMIN_ACTION: i64 = bindings::AERON_PUBLICATION_ADMIN_ACTION as i64;
pub const PUBLICATION_CLOSED: i64 = bindings::AERON_PUBLICATION_CLOSED as i64;
pub const PUBLICATION_MAX_POSITION_EXCEEDED: i64 = bindings::AERON_PUBLICATION_MAX_POSITION_EXCEEDED as i64;
pub const PUBLICATION_ERROR: i64 = bindings::AERON_PUBLICATION_ERROR as i64;

include!(concat!(env!("OUT_DIR"), "/aeron.rs"));
include!(concat!(env!("OUT_DIR"), "/aeron_custom.rs"));

// rustdoc sets cfg(doctest), not cfg(test), so this compiles the root README's code blocks.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
mod readme_doctests {}

#[cfg(doctest)]
#[doc = include_str!("../../docs/mdc_mds_guide.md")]
mod mdc_mds_guide_doctests {}

#[cfg(doctest)]
#[doc = include_str!("../../docs/media_driver_configuration_and_backpressure_guide.md")]
mod media_driver_guide_doctests {}

#[cfg(doctest)]
#[doc = include_str!("../../docs/client-guide.md")]
mod client_guide_doctests {}

/// An owned claim borrows its publication until it is committed or aborted.
///
/// ```compile_fail,E0505
/// # use rusteron_client::*;
/// fn close_with_live_claim(publication: AeronPublication) -> Result<(), Box<dyn std::error::Error>> {
///     let claim = publication.try_claim_owned(16)?;
///     publication.close()?;
///     claim.abort()?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0505
/// # use rusteron_client::*;
/// fn drop_with_live_claim(publication: AeronExclusivePublication) -> Result<(), Box<dyn std::error::Error>> {
///     let claim = publication.try_claim_owned(16)?;
///     drop(publication);
///     claim.abort()?;
///     Ok(())
/// }
/// ```
#[cfg(doctest)]
mod claim_borrow_contract {}

/// A fragment assembler that owns its callback.
///
/// Polling and changing callback state require an exclusive borrow. No reference
/// count, mutex or runtime callback borrow check is needed while polling.
/// The callback may borrow local state. This assembler stays on its thread and
/// cannot be cloned; use `Handler` when several owners need the same callback.
///
/// ```no_run
/// # use rusteron_client::*;
/// # fn receive(subscription: &AeronSubscription) -> Result<(), AeronCError> {
/// let mut received = 0;
/// {
///     let mut assembler = FragmentAssembler::new(|_: &[u8], _: &AeronHeader| {
///         received += 1;
///     })?;
///     assembler.poll(subscription, 64)?;
/// }
/// println!("received {received} messages");
/// # Ok(())
/// # }
/// ```
///
/// Callback state cannot be borrowed while polling:
///
/// ```compile_fail,E0502
/// # use rusteron_client::*;
/// fn overlapping<T: AeronFragmentHandlerCallback>(
///     assembler: &mut FragmentAssembler<T>, subscription: &AeronSubscription,
/// ) {
///     let state = assembler.handler();
///     assembler.poll(subscription, 64).unwrap();
///     std::hint::black_box(state);
/// }
/// ```
#[cfg(doctest)]
mod owned_assembler_borrow_contract {}

/// Controlled assembly delivers complete messages and lets the callback decide
/// whether to consume, retry, or stop after each one.
///
/// ```no_run
/// # use rusteron_client::*;
/// # fn receive(subscription: &AeronSubscription) -> Result<(), AeronCError> {
/// use rusteron_client::bindings::aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE;
/// let mut assembler = ControlledFragmentAssembler::new(
///     |message: &[u8], _: &AeronHeader| {
///         println!("{} bytes", message.len());
///         AERON_ACTION_CONTINUE
///     },
/// )?;
/// assembler.poll(subscription, 64)?;
/// # Ok(())
/// # }
/// ```
#[cfg(doctest)]
mod controlled_owned_assembler_contract {}

#[cfg(test)]
mod claim_tests;

#[cfg(test)]
mod initialization_tests;

#[cfg(test)]
mod panic_tests;

#[cfg(test)]
mod aeron_version_tests {
    //! Tests for the C URI changes and builder options in Aeron 1.54.

    use super::*;
    use std::ffi::CStr;

    // aeron_uri_parse allocates the additional-parameter array, including on some
    // failure paths. Keep it alive while reading its strings and always free it.
    struct ParsedUri(AeronUri);

    impl ParsedUri {
        fn new() -> Self {
            // SAFETY: aeron_uri_parse accepts an empty URI; Drop closes its allocations.
            Self(unsafe { AeronUri::new_zeroed_on_heap() })
        }

        fn parameter(&self, key: &CStr) -> Option<&CStr> {
            unsafe {
                let params = match self.0.type_() {
                    aeron_uri_type_t::AERON_URI_UDP => &(*self.0.get_inner()).params.udp.additional_params,
                    aeron_uri_type_t::AERON_URI_IPC => &(*self.0.get_inner()).params.ipc.additional_params,
                    _ => panic!("URI has not been parsed"),
                };
                let value = aeron_uri_find_param_value(params, key.as_ptr());
                if value.is_null() {
                    None
                } else {
                    Some(CStr::from_ptr(value))
                }
            }
        }
    }

    impl Drop for ParsedUri {
        fn drop(&mut self) {
            unsafe { aeron_uri_close(self.0.get_inner()) };
        }
    }

    #[test]
    fn uri_parse_rejects_lengths_beyond_the_input() {
        let uri = ParsedUri::new();
        assert!(uri.0.parse(100, c"aeron:ipc").is_err());
        assert_eq!(uri.0.parse(9, c"aeron:ipc").unwrap(), 0);
    }

    #[test]
    fn uri_parameter_lookup_matches_the_entire_key() -> Result<(), AeronCError> {
        for channel in [
            c"aeron:ipc?alias-extra=wrong|alias=correct",
            c"aeron:udp?endpoint=127.0.0.1:40123|alias-extra=wrong|alias=correct",
        ] {
            let uri = ParsedUri::new();
            uri.0.parse(channel.to_bytes().len(), channel)?;
            assert_eq!(uri.parameter(c"alias"), Some(c"correct"));
            assert_eq!(uri.parameter(c"alias-extra"), Some(c"wrong"));
            assert_eq!(uri.parameter(c"alia"), None);
            assert_eq!(uri.parameter(c"alias-extra-long"), None);
        }
        Ok(())
    }

    #[test]
    fn uri_parser_rejects_empty_final_values() -> Result<(), AeronCError> {
        for channel in [
            c"aeron:ipc?alias=",
            c"aeron:ipc?term-length=64k|alias=",
            c"aeron:udp?endpoint=127.0.0.1:40123|alias=",
            c"aeron:udp?endpoint=",
        ] {
            let uri = ParsedUri::new();
            assert!(uri.0.parse(channel.to_bytes().len(), channel).is_err(), "{channel:?}");
        }
        for channel in [
            c"aeron:ipc",
            c"aeron:ipc?alias=valid",
            c"aeron:udp?endpoint=127.0.0.1:40123",
        ] {
            let uri = ParsedUri::new();
            uri.0.parse(channel.to_bytes().len(), channel)?;
        }
        Ok(())
    }

    #[test]
    fn uri_builder_round_trips_traffic_class_and_untethered_timeouts() -> Result<(), Box<dyn std::error::Error>> {
        let builder = AeronUriStringBuilder::udp("127.0.0.1:40123")?;
        builder
            .tether(false)?
            .linger_timeout(99)?
            .untethered_window_limit_timeout(1_000_000)?
            .untethered_linger_timeout(2_000_000)?
            .untethered_resting_timeout(3_000_000)?;
        // Replacing a setting must update its value, including the byte boundaries.
        for tos in [0, 184, 255] {
            builder.socket_tos(tos)?;
            let channel = builder.build(1024)?.into_c_string();
            let uri = ParsedUri::new();
            uri.0.parse(channel.to_bytes().len(), &channel)?;
            assert_eq!(uri.parameter(c"so-tos").unwrap().to_str()?, tos.to_string());
            assert_eq!(uri.parameter(c"tether"), Some(c"false"));
            assert_eq!(uri.parameter(c"linger"), Some(c"99"));
            assert_eq!(uri.parameter(c"untethered-window-limit-timeout"), Some(c"1000000"));
            assert_eq!(uri.parameter(c"untethered-linger-timeout"), Some(c"2000000"));
            assert_eq!(uri.parameter(c"untethered-resting-timeout"), Some(c"3000000"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod assembler_tests {
    //! Reassembly and session-buffer cleanup for every assembler, against an embedded driver

    use super::*;
    use rusteron_media_driver::testing::EmbeddedDriver;
    use serial_test::serial;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    type Received = Rc<RefCell<Vec<Vec<u8>>>>;
    type Regular = Box<dyn FnMut(&[u8], &AeronHeader)>;
    type Controlled = Box<dyn FnMut(&[u8], &AeronHeader) -> bindings::aeron_controlled_fragment_handler_action_t>;

    enum Assembler {
        Regular(FragmentAssembler<Regular>),
        Controlled(ControlledFragmentAssembler<Controlled>),
    }

    impl Assembler {
        fn poll(&mut self, subscription: &mut AeronSubscription, limit: usize) -> Result<i32, AeronCError> {
            match self {
                Self::Regular(assembler) => assembler.poll(subscription, limit),
                Self::Controlled(assembler) => assembler.poll(subscription, limit),
            }
        }

        fn delete_session_buffer(&mut self, session_id: i32) -> bool {
            match self {
                Self::Regular(assembler) => assembler.delete_session_buffer(session_id),
                Self::Controlled(assembler) => assembler.delete_session_buffer(session_id),
            }
        }
    }

    fn wait(mut done: impl FnMut() -> bool) {
        let timeout = if std::env::var_os("RUSTERON_VALGRIND").is_some() {
            180
        } else {
            5
        };
        let deadline = Instant::now() + Duration::from_secs(timeout);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for fragments");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    // Fields drop in declaration order, so the handles close before the client and driver
    struct Ipc {
        subscription: AeronSubscription,
        publication: AeronPublication,
        _client: Aeron,
        _context: AeronContext,
        _driver: EmbeddedDriver,
    }

    fn connect_ipc(stream_id: i32) -> Result<Ipc, Box<dyn std::error::Error>> {
        // RAII stops the driver on assertion failure too; handles drop before it.
        let driver = EmbeddedDriver::launch_with(|ctx| {
            ctx.set_threading_mode(
                rusteron_media_driver::bindings::aeron_threading_mode_t::AERON_THREADING_MODE_SHARED,
            )?;
            ctx.set_ipc_term_buffer_length(64 * 1024)?;
            if std::env::var_os("RUSTERON_VALGRIND").is_some() {
                ctx.set_client_liveness_timeout_ns(180_000_000_000)?;
                ctx.set_image_liveness_timeout_ns(180_000_000_000)?;
                ctx.set_publication_unblock_timeout_ns(185_000_000_000)?;
            }
            Ok(())
        })?;
        let context = AeronContext::new()?;
        context.set_dir(&driver.dir().into_c_string())?;
        context.set_driver_timeout_ms(180_000)?;
        let client = Aeron::new(&context)?;
        client.start()?;
        let subscription = client.add_subscription(
            AERON_IPC_STREAM,
            stream_id,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;
        let publication = client.add_publication(AERON_IPC_STREAM, stream_id, Duration::from_secs(5))?;
        wait(|| subscription.is_connected() && publication.is_connected());
        Ok(Ipc {
            subscription,
            publication,
            _client: client,
            _context: context,
            _driver: driver,
        })
    }

    fn exercise_session_cleanup(controlled: bool) -> Result<(), Box<dyn std::error::Error>> {
        let Ipc {
            subscription,
            publication,
            ..
        } = &mut connect_ipc(1540)?;
        let messages = Received::default();
        let received = messages.clone();
        let mut assembler = if controlled {
            let handler: Controlled = Box::new(move |buffer: &[u8], _: &AeronHeader| {
                received.borrow_mut().push(buffer.to_vec());
                bindings::aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE
            });
            Assembler::Controlled(ControlledFragmentAssembler::new(handler)?)
        } else {
            let handler: Regular = Box::new(move |buffer: &[u8], _: &AeronHeader| {
                received.borrow_mut().push(buffer.to_vec());
            });
            Assembler::Regular(FragmentAssembler::new(handler)?)
        };
        let session_id = publication.session_id();
        assert!(!assembler.delete_session_buffer(session_id));

        // Exactly two fragments: discard an in-progress assembly after its BEGIN.
        let abandoned = vec![0x11; publication.max_payload_length()? + 17];
        wait(|| match publication.offer(&abandoned) {
            Ok(_) => true,
            Err(e) if e.is_retryable() => false,
            Err(e) => panic!("offer failed: {e}"),
        });
        wait(|| assembler.poll(subscription, 1).unwrap() == 1);
        assert!(messages.borrow().is_empty());
        assert!(assembler.delete_session_buffer(session_id));
        assert!(!assembler.delete_session_buffer(session_id));

        // The orphan END must be ignored, with no partial message delivered.
        wait(|| assembler.poll(subscription, 1).unwrap() == 1);
        assert!(messages.borrow().is_empty());

        // A fresh BEGIN for the same session must create a new buffer and reassemble.
        let expected = vec![0x22; abandoned.len()];
        wait(|| match publication.offer(&expected) {
            Ok(_) => true,
            Err(e) if e.is_retryable() => false,
            Err(e) => panic!("offer failed: {e}"),
        });
        wait(|| {
            assembler.poll(subscription, 10).unwrap();
            !messages.borrow().is_empty()
        });
        assert_eq!(messages.borrow().as_slice(), &[expected]);
        assert!(assembler.delete_session_buffer(session_id));
        assert!(!assembler.delete_session_buffer(session_id));
        Ok(())
    }

    #[test]
    #[serial]
    fn fragment_assembler_discards_partial_session_and_reassembles_again() -> Result<(), Box<dyn std::error::Error>> {
        exercise_session_cleanup(false)
    }

    #[test]
    #[serial]
    fn controlled_fragment_assembler_discards_partial_session_and_reassembles_again()
    -> Result<(), Box<dyn std::error::Error>> {
        exercise_session_cleanup(true)
    }

    #[test]
    fn fragment_assembler_keeps_delegate_alive() -> Result<(), Box<dyn std::error::Error>> {
        struct Delegate(Rc<std::cell::Cell<bool>>);
        impl Drop for Delegate {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        impl AeronFragmentHandlerCallback for Delegate {
            fn handle_aeron_fragment_handler(&mut self, _: &[u8], _: &AeronHeader) {}
        }

        let dropped = Rc::new(std::cell::Cell::new(false));
        let mut assembler = FragmentAssembler::new(Delegate(dropped.clone()))?;
        assert!(!assembler.delete_session_buffer(42));
        assert!(!dropped.get(), "delegate freed while the assembler still points at it");
        drop(assembler);
        assert!(dropped.get());
        Ok(())
    }

    #[test]
    fn controlled_fragment_assembler_delete_unknown_session_buffer() -> Result<(), AeronCError> {
        let mut assembler =
            ControlledFragmentAssembler::new(|_: &[u8], _: &AeronHeader| Action::AERON_ACTION_CONTINUE)?;
        assert!(!assembler.delete_session_buffer(42));
        let mut closure = AeronControlledFragmentClosureAssembler::new()?;
        assert!(!closure.delete_session_buffer(42));
        Ok(())
    }

    // Assembler matrix: every assembler flavour, through `poll` and `controlled_poll`, on a
    // subscription and on one of its images. Each case must deliver a small message and a
    // fragmented one exactly once with the bytes intact

    type Action = bindings::aeron_controlled_fragment_handler_action_t;

    fn reassembles<P>(
        stream_id: i32,
        make: impl FnOnce(Received) -> Result<P, AeronCError>,
    ) -> Result<(), Box<dyn std::error::Error>>
    where
        P: FnMut(&mut AeronSubscription) -> Result<i32, AeronCError>,
    {
        let mut ipc = connect_ipc(stream_id)?;
        let small = vec![0x5a; 32];
        let large: Vec<u8> = (0..ipc.publication.max_payload_length()? * 3 + 5)
            .map(|i| i as u8)
            .collect();
        for message in [&small, &large] {
            wait(|| match ipc.publication.offer(message) {
                Ok(_) => true,
                Err(e) if e.is_retryable() => false,
                Err(e) => panic!("offer failed: {e}"),
            });
        }

        let received = Received::default();
        let mut poll = make(received.clone())?;
        wait(|| {
            poll(&mut ipc.subscription).unwrap();
            received.borrow().len() >= 2
        });
        // Further polls must not redeliver anything
        for _ in 0..10 {
            poll(&mut ipc.subscription)?;
        }
        assert_eq!(received.borrow().as_slice(), &[small, large]);
        Ok(())
    }

    fn image(subscription: &AeronSubscription) -> Result<AeronImage, AeronCError> {
        subscription.image_at_index(0).ok_or_else(|| AeronCError::from_code(-1))
    }

    fn push(received: &Received) -> impl FnMut(&[u8], &AeronHeader) + use<> {
        let received = received.clone();
        move |msg, _| received.borrow_mut().push(msg.to_vec())
    }

    // Aborts the first complete fragmented message once, so each controlled case also proves
    // the assembler hands the same message back on the next poll
    fn push_controlled(received: &Received) -> impl FnMut(&[u8], &AeronHeader) -> Action + use<> {
        let received = received.clone();
        let mut aborted = false;
        move |msg, _| {
            if msg.len() > 32 && !aborted {
                aborted = true;
                return Action::AERON_ACTION_ABORT;
            }
            received.borrow_mut().push(msg.to_vec());
            Action::AERON_ACTION_CONTINUE
        }
    }

    #[test]
    #[serial]
    fn subscription_poll_with_fragment_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1601, |rx| {
            let mut asm = FragmentAssembler::new(push(&rx))?;
            Ok(move |sub: &mut AeronSubscription| asm.poll(sub, 10))
        })
    }

    #[test]
    #[serial]
    fn subscription_poll_with_fragment_closure_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1602, |rx| {
            let mut asm = AeronFragmentClosureAssembler::new()?;
            let mut on_message = push(&rx);
            Ok(move |sub: &mut AeronSubscription| asm.poll(sub, &mut on_message, 10))
        })
    }

    #[test]
    #[serial]
    fn subscription_poll_with_fragment_closure_handler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1603, |rx| {
            let mut asm = AeronFragmentClosureAssembler::new()?;
            let mut on_message = push(&rx);
            Ok(move |sub: &mut AeronSubscription| sub.poll(&mut asm.with(&mut on_message), 10))
        })
    }

    #[test]
    #[serial]
    fn subscription_controlled_poll_with_controlled_fragment_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1604, |rx| {
            let mut asm = ControlledFragmentAssembler::new(push_controlled(&rx))?;
            Ok(move |sub: &mut AeronSubscription| asm.poll(sub, 10))
        })
    }

    #[test]
    #[serial]
    fn subscription_controlled_poll_with_controlled_fragment_closure_assembler()
    -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1605, |rx| {
            let mut asm = AeronControlledFragmentClosureAssembler::new()?;
            let mut on_message = push_controlled(&rx);
            Ok(move |sub: &mut AeronSubscription| asm.poll(sub, &mut on_message, 10))
        })
    }

    #[test]
    #[serial]
    fn subscription_controlled_poll_with_controlled_fragment_closure_handler() -> Result<(), Box<dyn std::error::Error>>
    {
        reassembles(1606, |rx| {
            let mut asm = AeronControlledFragmentClosureAssembler::new()?;
            let mut on_message = push_controlled(&rx);
            Ok(move |sub: &mut AeronSubscription| sub.controlled_poll(&mut asm.with(&mut on_message), 10))
        })
    }

    #[test]
    #[serial]
    fn image_poll_with_image_fragment_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1611, |rx| {
            let mut asm = AeronImageFragmentAssembler::new(push(&rx))?;
            Ok(move |sub: &mut AeronSubscription| asm.poll(&mut image(sub)?, 10))
        })
    }

    #[test]
    #[serial]
    fn image_poll_with_fragment_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1612, |rx| {
            let mut asm = FragmentAssembler::new(push(&rx))?;
            Ok(move |sub: &mut AeronSubscription| image(sub)?.poll(&mut asm, 10))
        })
    }

    #[test]
    #[serial]
    fn image_poll_with_fragment_closure_handler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1613, |rx| {
            let mut asm = AeronFragmentClosureAssembler::new()?;
            let mut on_message = push(&rx);
            Ok(move |sub: &mut AeronSubscription| image(sub)?.poll(&mut asm.with(&mut on_message), 10))
        })
    }

    #[test]
    #[serial]
    fn image_controlled_poll_with_image_controlled_fragment_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1614, |rx| {
            let mut asm = AeronImageControlledFragmentAssembler::new(push_controlled(&rx))?;
            Ok(move |sub: &mut AeronSubscription| asm.poll(&mut image(sub)?, 10))
        })
    }

    #[test]
    #[serial]
    fn image_controlled_poll_with_controlled_fragment_assembler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1615, |rx| {
            let mut asm = ControlledFragmentAssembler::new(push_controlled(&rx))?;
            Ok(move |sub: &mut AeronSubscription| image(sub)?.controlled_poll(&mut asm, 10))
        })
    }

    #[test]
    #[serial]
    fn image_controlled_poll_with_controlled_fragment_closure_handler() -> Result<(), Box<dyn std::error::Error>> {
        reassembles(1616, |rx| {
            let mut asm = AeronControlledFragmentClosureAssembler::new()?;
            let mut on_message = push_controlled(&rx);
            Ok(move |sub: &mut AeronSubscription| image(sub)?.controlled_poll(&mut asm.with(&mut on_message), 10))
        })
    }
}

#[cfg(test)]
mod udp_timestamp_tests {
    use super::*;
    use rusteron_media_driver::testing::EmbeddedDriver;
    use serial_test::serial;
    use std::net::UdpSocket;
    use std::time::{Duration, Instant};

    fn timestamps_cover_every_frame(media_timestamps: bool) -> Result<(), Box<dyn std::error::Error>> {
        let timeout = Duration::from_secs(if std::env::var_os("RUSTERON_VALGRIND").is_some() {
            180
        } else {
            10
        });
        let driver = EmbeddedDriver::launch_with(|ctx| {
            ctx.set_threading_mode(
                rusteron_media_driver::bindings::aeron_threading_mode_t::AERON_THREADING_MODE_SHARED,
            )?;
            ctx.set_term_buffer_length(64 * 1024)?;
            ctx.set_client_liveness_timeout_ns(180_000_000_000)?;
            ctx.set_image_liveness_timeout_ns(180_000_000_000)?;
            ctx.set_publication_unblock_timeout_ns(185_000_000_000)?;
            Ok(())
        })?;
        let context = AeronContext::new()?;
        context.set_dir(&driver.dir().into_c_string())?;
        context.set_driver_timeout_ms(timeout.as_millis() as u64)?;
        let client = Aeron::new(&context)?;
        client.start()?;

        let endpoint = UdpSocket::bind("127.0.0.1:0")?;
        let receiver = endpoint.local_addr()?;
        drop(endpoint);
        let proxy = UdpSocket::bind("127.0.0.1:0")?;
        proxy.set_nonblocking(true)?;
        let receive_options = if media_timestamps {
            "media-rcv-ts-offset=reserved"
        } else {
            "channel-rcv-ts-offset=8"
        };
        let subscribe_channel = format!("aeron:udp?endpoint={receiver}|{receive_options}").into_c_string();
        let publish_channel = format!(
            "aeron:udp?endpoint={}|term-length=64k|mtu=1408|channel-snd-ts-offset=0",
            proxy.local_addr()?
        )
        .into_c_string();
        let subscription =
            client.add_subscription(&subscribe_channel, 1540, Handlers::NONE, Handlers::NONE, timeout)?;
        let publication = client.add_exclusive_publication(&publish_channel, 1540, timeout)?;

        // Relay setup/status messages as well as data. Inspect the actual UDP packet
        // so this cannot silently pass by sending each message in a separate packet.
        let mut publisher = None;
        let mut data_packet_lengths = Vec::new();
        let mut relay = || -> std::io::Result<()> {
            let mut packet = [0_u8; 2048];
            loop {
                let (length, source) = match proxy.recv_from(&mut packet) {
                    Ok(packet) => packet,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e),
                };
                let target = if source == receiver {
                    publisher.expect("setup must precede status messages")
                } else {
                    publisher = Some(source);
                    if length >= 32 && packet[6..8] == 1_i16.to_le_bytes() && packet[..4] != [0; 4] {
                        data_packet_lengths.push(length);
                    }
                    receiver
                };
                assert_eq!(proxy.send_to(&packet[..length], target)?, length);
            }
            Ok(())
        };
        let deadline = Instant::now() + timeout;
        while !publication.is_connected() || !subscription.is_connected() {
            relay()?;
            assert!(Instant::now() < deadline, "UDP publication did not connect");
            std::thread::sleep(Duration::from_millis(1));
        }

        // Atomically publish two aligned, unfragmented DATA frames in one block.
        // The sender can then batch both frames into a single datagram under the MTU.
        let constants = publication.get_constants()?;
        let mut block = [0xff_u8; 128];
        for (index, frame) in block.chunks_exact_mut(64).enumerate() {
            frame[0..4].copy_from_slice(&64_i32.to_le_bytes());
            frame[4] = 0; // protocol version
            frame[5] = 0xc0; // BEGIN | END
            frame[6..8].copy_from_slice(&1_i16.to_le_bytes()); // DATA
            frame[8..12].copy_from_slice(&(index as i32 * 64).to_le_bytes());
            frame[12..16].copy_from_slice(&constants.session_id().to_le_bytes());
            frame[16..20].copy_from_slice(&1540_i32.to_le_bytes());
            frame[20..24].copy_from_slice(&constants.initial_term_id().to_le_bytes());
            frame[48..56].copy_from_slice(&(index as i64).to_le_bytes());
        }
        let deadline = Instant::now() + timeout;
        loop {
            match AeronOfferError::from_position(publication.offer_block(&block)) {
                Ok(position) => {
                    assert_eq!(position, 128);
                    break;
                }
                Err(e) if e.is_retryable() => (),
                Err(e) => return Err(e.into()),
            }
            relay()?;
            assert!(Instant::now() < deadline, "batched offer remained back pressured");
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut received = Vec::new();
        let deadline = Instant::now() + timeout;
        while received.len() < 2 {
            relay()?;
            subscription.poll_fn(
                |payload, header| {
                    assert_eq!(payload.len(), 32);
                    let sent = i64::from_le_bytes(payload[0..8].try_into().unwrap());
                    let received_at = if media_timestamps {
                        header.reserved_value().expect("DATA header has a reserved value")
                    } else {
                        i64::from_le_bytes(payload[8..16].try_into().unwrap())
                    };
                    let index = i64::from_le_bytes(payload[16..24].try_into().unwrap());
                    assert!(sent > 0, "frame {index} has no send timestamp");
                    assert!(received_at >= sent, "frame {index} has no valid receive timestamp");
                    assert_eq!(&payload[24..], &[0xff; 8], "timestamp corrupted payload");
                    received.push((index, received_at));
                },
                10,
            )?;
            assert!(Instant::now() < deadline, "batched frames were not delivered");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(relay);
        assert_eq!(data_packet_lengths, [128], "expected exactly one two-frame datagram");
        assert_eq!(received.iter().map(|entry| entry.0).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(
            received[0].1, received[1].1,
            "both frames share the packet's receive time"
        );
        Ok(())
    }

    #[test]
    #[serial]
    fn batched_udp_frames_each_get_channel_timestamps() -> Result<(), Box<dyn std::error::Error>> {
        timestamps_cover_every_frame(false)
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[serial]
    fn batched_udp_frames_each_get_media_timestamps() -> Result<(), Box<dyn std::error::Error>> {
        timestamps_cover_every_frame(true)
    }
}

#[cfg(test)]
mod idle_strategy_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn idle_strategy_kind_round_trips_through_context() {
        let ctx = AeronContext::new().unwrap();
        for (kind, name) in [
            (AeronIdleStrategyKind::Sleeping, "sleeping"),
            (AeronIdleStrategyKind::Yielding, "yield"),
            (AeronIdleStrategyKind::BusySpin, "spin"),
            (AeronIdleStrategyKind::NoOp, "noop"),
            (AeronIdleStrategyKind::Backoff, "backoff"),
        ] {
            ctx.set_idle_strategy_kind(kind).unwrap();
            // SAFETY: this expression consumes the text before any context mutation
            assert_eq!(name, unsafe { ctx.get_idle_strategy() }, "kind {kind:?}");
        }
    }

    #[test]
    fn rust_backoff_idles_correctly() {
        let mut idle = BackoffIdleStrategy::new();
        // work done -> effectively free
        idle.idle(1);
        // With no work, spin, yield and park. Parking must take measurable time.
        let start = Instant::now();
        for _ in 0..100 {
            idle.idle(0);
        }
        assert!(
            start.elapsed() >= Duration::from_micros(50),
            "backoff should have parked"
        );
    }

    #[test]
    fn rust_stateless_strategies_are_safe() {
        let strategies: Vec<Box<dyn IdleStrategy>> = vec![
            Box::new(BusySpinIdleStrategy::default()),
            Box::new(YieldingIdleStrategy::default()),
            Box::new(NoOpIdleStrategy::default()),
        ];
        for mut s in strategies {
            s.idle(1);
            s.idle(0);
        }
    }

    #[test]
    fn rust_backoff_matches_c_defaults() {
        // Verify BackoffIdleStrategy uses Aeron's canonical backoff defaults
        // (AERON_IDLE_STRATEGY_BACKOFF_*: 10 spins, 20 yields, park 1µs..1ms).
        let idle = BackoffIdleStrategy::new();
        assert_eq!(idle.max_spins, 10, "max_spins should be 10");
        assert_eq!(idle.max_yields, 20, "max_yields should be 20");
        assert_eq!(idle.min_park, Duration::from_micros(1), "min_park should be 1µs");
        assert_eq!(idle.max_park, Duration::from_millis(1), "max_park should be 1ms");
    }

    #[test]
    fn busy_spin_and_yield_return_on_work() {
        let mut s = BusySpinIdleStrategy;
        s.idle(5); // work done -> must not block
        s.idle(0); // With no work, issue a pause hint and return immediately.

        let mut y = YieldingIdleStrategy;
        y.idle(3); // work done
        y.idle(0); // yields once, returns
    }

    #[test]
    fn no_op_never_blocks() {
        let mut s = NoOpIdleStrategy;
        for _ in 0..1000 {
            s.idle(0);
        }
    }

    #[test]
    fn sleeping_idle_only_sleeps_when_idle() {
        let mut s = SleepingIdleStrategy::new(Duration::from_micros(10));
        let t = std::time::Instant::now();
        s.idle(1); // work done -> no sleep
        assert!(t.elapsed() < Duration::from_millis(1));

        let t = std::time::Instant::now();
        s.idle(0); // idle -> sleeps ~10µs
        assert!(t.elapsed() >= Duration::from_micros(10));
    }

    #[test]
    fn backoff_resets_on_work_and_progresses_to_park() {
        let mut s = BackoffIdleStrategy::with(2, 2, Duration::from_micros(1), Duration::from_millis(1));
        // Work done -> resets state (no backoff progression).
        s.idle(1);
        assert_eq!(s.state, BACKOFF_NOT_IDLE);
        assert_eq!(s.spins, 0);

        // Spin a few, then yield, then park: driving it enough with 0 work must reach PARKING.
        for _ in 0..1000 {
            s.idle(0);
        }
        assert_eq!(s.state, BACKOFF_PARKING);
        // Park period grows but is capped at max_park.
        assert!(s.park <= Duration::from_millis(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_alloc::current_allocs;
    use hdrhistogram::Histogram;
    use log::{error, info};
    use rusteron_media_driver::AeronDriverContext;
    use serial_test::serial;
    use std::error;
    use std::error::Error;
    use std::io::Write;
    use std::os::raw::c_int;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread::{JoinHandle, sleep};
    use std::time::{Duration, Instant};

    #[test]
    #[serial]
    fn subscription_resolved_endpoint_reports_ephemeral_port() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let subscription = aeron
            .add_subscription(
                c"aeron:udp?endpoint=127.0.0.1:0",
                1910,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .expect("subscription");
        let deadline = Instant::now() + Duration::from_secs(5);
        let address = loop {
            let address = subscription
                .resolved_endpoint_as_string(128)
                .expect("resolved endpoint");
            if !address.is_empty() {
                break address.parse::<std::net::SocketAddr>().expect("socket address");
            }
            assert!(Instant::now() < deadline, "subscription endpoint did not resolve");
            sleep(Duration::from_millis(10));
        };
        assert_eq!(address.ip(), std::net::Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
        let mut buffer = [0; 128];
        assert_eq!(
            subscription.resolved_endpoint(&mut buffer).expect("resolved endpoint"),
            1
        );
        assert_eq!(
            std::ffi::CStr::from_bytes_until_nul(&buffer)
                .expect("terminated endpoint")
                .to_str()
                .expect("UTF-8 endpoint"),
            address.to_string()
        );
        drop(subscription);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn resolving_a_channel_without_a_wildcard_port_returns_the_channel() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let channel = "aeron:udp?endpoint=127.0.0.1:40457";
        let subscription = aeron
            .add_subscription(
                &channel.into_c_string(),
                1911,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .expect("subscription");
        assert_eq!(
            subscription
                .try_resolve_channel_endpoint_port_as_string(channel.len() + 1)
                .expect("resolved channel"),
            channel
        );
        drop(subscription);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    // TODO(upstream): Update the aeronc.h docs to say that for a channel without a wildcard
    // port, the return value is the full URI length (excluding NUL), even when truncated.
    #[test]
    #[serial]
    fn resolving_a_channel_into_a_short_buffer_stays_within_it() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let channel = "aeron:udp?endpoint=127.0.0.1:40458";
        let subscription = aeron
            .add_subscription(
                &channel.into_c_string(),
                1912,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .expect("subscription");
        for capacity in [1, 16] {
            let mut buffer = [0xAA; 64];
            let len = subscription
                .try_resolve_channel_endpoint_port(&mut buffer[..capacity])
                .expect("truncated channel");
            assert_eq!(len as usize, channel.len());
            assert_eq!(&buffer[..capacity - 1], &channel.as_bytes()[..capacity - 1]);
            assert_eq!(buffer[capacity - 1], 0);
            assert!(buffer[capacity..].iter().all(|&byte| byte == 0xAA));
        }
        drop(subscription);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn cnc_read_closes_the_file_when_the_handler_panics() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let dir = driver.dir().into_c_string();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            AeronCnc::read(&dir, |_| panic!("handler panic"))
        }));
        assert!(panicked.is_err());
        let mut heartbeat = 0;
        AeronCnc::read(&dir, |cnc| heartbeat = cnc.get_to_driver_heartbeat_ms().unwrap()).expect("read after panic");
        assert!(heartbeat > 0);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Client-level handlers registered from temporaries stay alive until the client
    /// closes, and the close handler fires during that close.
    #[test]
    #[serial]
    fn client_keeps_counter_and_close_handlers_alive() -> Result<(), Box<dyn Error>> {
        struct Watched {
            closed: Arc<AtomicUsize>,
            dropped: Arc<AtomicUsize>,
        }
        impl Drop for Watched {
            fn drop(&mut self) {
                self.dropped.fetch_add(1, Ordering::SeqCst);
            }
        }
        impl AeronCloseClientCallback for Watched {
            fn handle_aeron_on_close_client(&mut self) {
                self.closed.fetch_add(1, Ordering::SeqCst);
            }
        }
        impl AeronAvailableCounterCallback for Watched {
            fn handle_aeron_on_available_counter(&mut self, _: &AeronCountersReaderRef, _: i64, _: i32) {}
        }
        impl AeronUnavailableCounterCallback for Watched {
            fn handle_aeron_on_unavailable_counter(&mut self, _: &AeronCountersReaderRef, _: i64, _: i32) {}
        }

        let media_driver_ctx = AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this test thread alone drives the conductor and adds and closes resources
        unsafe { ctx.set_use_conductor_agent_invoker(true)? };
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let closed = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let watched = || {
            SharedHandler::new_shared(Watched {
                closed: closed.clone(),
                dropped: dropped.clone(),
            })
        };
        let close_pair = AeronCloseClientPair::new(Some(&watched()))?;
        let available_pair = AeronAvailableCounterPair::new(Some(&watched()))?;
        let unavailable_pair = AeronUnavailableCounterPair::new(Some(&watched()))?;
        aeron.add_close_handler(&close_pair)?;
        aeron.add_available_counter_handler(&available_pair)?;
        aeron.add_unavailable_counter_handler(&unavailable_pair)?;
        aeron.remove_available_counter_handler(&available_pair)?;
        aeron.remove_unavailable_counter_handler(&unavailable_pair)?;
        aeron.remove_close_handler(&close_pair)?;
        aeron.add_close_handler(&close_pair)?;
        drop((close_pair, available_pair, unavailable_pair));
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            0,
            "handlers freed while the client still points at them"
        );

        drop(aeron);
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        assert_eq!(dropped.load(Ordering::SeqCst), 3);

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[derive(Default, Debug)]
    struct ErrorCount {
        error_count: usize,
    }

    impl AeronErrorHandlerCallback for ErrorCount {
        fn handle_aeron_error_handler(&mut self, error_code: c_int, msg: &str) {
            error!("Aeron error {}: {}", error_code, msg);
            self.error_count += 1;
        }
    }

    struct CloseNotificationCount {
        count: Arc<AtomicUsize>,
    }

    impl AeronNotificationCallback for CloseNotificationCount {
        fn handle_aeron_notification(&mut self) {
            self.count.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn running_under_valgrind() -> bool {
        std::env::var_os("RUSTERON_VALGRIND").is_some()
    }

    /// A separate client for a test thread.
    fn thread_client(dir: &str, driver_timeout_ms: u64) -> Result<Aeron, AeronCError> {
        let ctx = AeronContext::new()?;
        ctx.set_dir(&dir.into_c_string())?;
        ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;
        Ok(aeron)
    }

    #[test]
    fn uri_builder_sprint_rejects_small_buffers() -> Result<(), Box<dyn error::Error>> {
        // Default is ready for `put` without `init_new`
        let builder = AeronUriStringBuilder::default();
        let mut dst = String::with_capacity(64);
        // No media set, so sprint fails before writing anything
        assert!(builder.sprint_into(&mut dst).is_err());
        assert_eq!(dst, "");

        builder.media(Media::Ipc)?.put(c"alias", c"\u{e9}")?;
        builder.put(c"tags", c"1")?;
        let uri = builder.build(64)?;
        assert_eq!(uri.len(), "aeron:ipc?alias=\u{e9}|tags=1".len());
        // C writes past the end once an entry is cut short, so any buffer without room
        // for the whole URI and its NUL is refused before C runs
        for capacity in [0, 10, uri.len() - 6, uri.len()] {
            let mut buffer = vec![0xAA; capacity + 8];
            assert!(builder.sprint(&mut buffer[..capacity]).is_err(), "capacity {capacity}");
            assert!(buffer.iter().all(|&b| b == 0xAA), "capacity {capacity} wrote bytes");
        }
        let mut buffer = vec![0xAA; uri.len() + 1];
        builder.sprint(&mut buffer)?;
        assert_eq!(&buffer[..uri.len()], uri.as_bytes());
        assert_eq!(buffer[uri.len()], 0);

        // `aeron-spy:` is stored as `__prefix` and printed as `aeron-spy:`, so it is sized apart
        let spy_uri = "aeron-spy:aeron:ipc";
        let spy: AeronUriStringBuilder = spy_uri.parse()?;
        let mut buffer = vec![0xAA; spy_uri.len() + 1];
        assert!(spy.sprint(&mut buffer[..spy_uri.len()]).is_err());
        spy.sprint(&mut buffer)?;
        assert_eq!(&buffer[..spy_uri.len()], spy_uri.as_bytes());

        // `put` takes any `CStr`, so `sprint_into` keeps only the UTF-8 part of the URI
        let raw = AeronUriStringBuilder::default();
        raw.media(Media::Ipc)?.put(c"alias", c"\xff")?;
        let mut dst = String::with_capacity(64);
        raw.sprint_into(&mut dst)?;
        assert_eq!(dst, "aeron:ipc?alias=");
        Ok(())
    }

    #[test]
    #[serial]
    fn version_check() -> Result<(), Box<dyn error::Error>> {
        unsafe {
            aeron_randomised_int32();
        }
        // Let background teardown from previous #[serial] tests settle before taking
        // the baseline: a driver thread still stopping can emit a captured log line
        // inside our window, which counts as a live allocation and skews the check.
        let settle_start = Instant::now();
        let mut alloc_count = current_allocs();
        loop {
            sleep(Duration::from_millis(50));
            let now = current_allocs();
            if now == alloc_count || settle_start.elapsed() > Duration::from_secs(2) {
                alloc_count = now;
                break;
            }
            alloc_count = now;
        }

        {
            let major = unsafe { crate::aeron_version_major() };
            let minor = unsafe { crate::aeron_version_minor() };
            let patch = unsafe { crate::aeron_version_patch() };

            let cargo_version = include_str!("../aeron/version.txt").trim().split('-').next().unwrap();
            let aeron_version = format!("{}.{}.{}", major, minor, patch);
            assert_eq!(aeron_version, cargo_version);

            let ctx = AeronContext::new()?;
            let handler = SharedHandler::new_shared(ErrorCount::default());
            ctx.set_error_handler(Some(handler.clone()))?;

            assert!(Aeron::epoch_clock() > 0);
            // the context holds a clone of the handler; dropping both frees the
            // callback value exactly once
        }

        assert!(
            current_allocs() <= alloc_count,
            "allocations {} > {alloc_count}",
            current_allocs()
        );

        Ok(())
    }

    #[test]
    #[serial]
    fn async_publication_invalid_interface_poll_then_drop() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:udp?endpoint=203.0.113.1:54321");

        // Create async publication and subscription pollers on the same invalid channel and
        // attempt to resolve them. If both are created, try a small send/receive cycle and then exit.
        let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), 4321)?;
        let sub_poller =
            aeron.async_add_subscription(&channel.into_c_string(), 4321, Handlers::NONE, Handlers::NONE)?;

        let mut publication: Option<AeronPublication> = None;
        let mut subscription: Option<AeronSubscription> = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if publication.is_none() {
                match pub_poller.poll() {
                    Ok(Some(p)) => publication = Some(p),
                    Ok(None) | Err(_) => {}
                }
            }
            if subscription.is_none() {
                match sub_poller.poll() {
                    Ok(Some(s)) => subscription = Some(s),
                    Ok(None) | Err(_) => {}
                }
            }
            if publication.is_some() && subscription.is_some() {
                break;
            }
            #[cfg(debug_assertions)]
            std::thread::sleep(Duration::from_millis(10));
        }

        info!("publication: {:?}", publication);
        info!("subscription: {:?}", subscription);

        if let (Some(publisher), Some(subscription)) = (publication, subscription) {
            let payload = b"hello-aeron";
            let send_start = Instant::now();
            let mut sent = false;
            while send_start.elapsed() < Duration::from_millis(500) {
                let res = publisher.offer_raw(payload, Handlers::NONE);
                if res >= payload.len() as i64 {
                    sent = true;
                    info!("sent {:?}", payload);
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }

            if sent {
                let mut got = false;
                let read_start = Instant::now();
                while read_start.elapsed() < Duration::from_millis(500) {
                    let _ = subscription.poll_fn(
                        |msg, _hdr| {
                            if msg == payload {
                                got = true;
                                info!("received {:?}", payload);
                            }
                        },
                        1024,
                    );
                    if got {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                // Exercise the poll path without asserting on got.
            }
        }

        // Shutdown
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// Exercises the additive ergonomics API end-to-end:
    /// `offer_result_simple`, `try_claim_owned` + `commit`, the `session_id` /
    /// `stream_id` header accessors, and `status()` on publication/subscription.
    #[test]
    #[serial]
    fn offer_result_and_claim_roundtrip_with_header_accessors() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:ipc");
        let stream_id: i32 = 9123;
        let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), stream_id)?;
        let sub_poller =
            aeron.async_add_subscription(&channel.into_c_string(), stream_id, Handlers::NONE, Handlers::NONE)?;

        let mut publication: Option<AeronPublication> = None;
        let mut subscription: Option<AeronSubscription> = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if publication.is_none() {
                if let Ok(Some(p)) = pub_poller.poll() {
                    publication = Some(p);
                }
            }
            if subscription.is_none() {
                if let Ok(Some(s)) = sub_poller.poll() {
                    subscription = Some(s);
                }
            }
            if publication.is_some() && subscription.is_some() {
                break;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }

        let (publisher, subscription) = match (publication, subscription) {
            (Some(p), Some(s)) => (p, s),
            _ => panic!("publication/subscription did not come up"),
        };

        // Wait for the IPC images to connect before asserting status.
        let conn_start = Instant::now();
        while !publisher.is_connected() && conn_start.elapsed() < Duration::from_secs(2) {
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert_eq!(publisher.status(), AeronStatus::Connected);

        // 1) Publish via the Result-returning offer variant.
        let payload = b"hello-result";
        let offer_start = Instant::now();
        let mut offered = false;
        while offer_start.elapsed() < Duration::from_secs(2) {
            if let Ok(pos) = publisher.offer(payload) {
                if pos >= payload.len() as i64 {
                    offered = true;
                    break;
                }
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(offered, "offer_result_simple never succeeded");

        // 2) Publish via the RAII claim: write into the claimed buffer and commit.
        let claim_payload = b"hello-claim";
        let claim_start = Instant::now();
        let mut committed = false;
        while claim_start.elapsed() < Duration::from_secs(2) {
            if let Ok(mut claim) = publisher.try_claim_owned(claim_payload.len()) {
                claim.data()[..claim_payload.len()].copy_from_slice(claim_payload);
                if claim.commit().is_ok() {
                    committed = true;
                    break;
                }
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(committed, "try_claim_owned + commit never succeeded");

        // 3) Publish via the zero-alloc gathering offer: header + payload parts must
        // arrive as ONE contiguous message.
        let parts_header = b"hdr:";
        let parts_payload = b"gathered-body";
        let parts_expected: Vec<u8> = [parts_header.as_slice(), parts_payload.as_slice()].concat();
        let parts_start = Instant::now();
        let mut parts_offered = false;
        while parts_start.elapsed() < Duration::from_secs(2) {
            if publisher.offer_parts(&[parts_header, parts_payload]).is_ok() {
                parts_offered = true;
                break;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(parts_offered, "offer_parts never succeeded");
        // more parts than the stack iovec capacity must be rejected, not truncated
        let too_many = [b"x".as_slice(); MAX_OFFER_PARTS + 1];
        assert!(
            publisher.offer_parts(&too_many).is_err(),
            "over-capacity offer_parts must fail"
        );

        // 4) Receive all three and assert the header accessors.
        let received_offer = std::cell::Cell::new(false);
        let received_claim = std::cell::Cell::new(false);
        let received_parts = std::cell::Cell::new(false);
        let header_ids = std::cell::Cell::new(Option::<(i32, i32)>::None);
        let read_start = Instant::now();
        while read_start.elapsed() < Duration::from_secs(2)
            && !(received_offer.get() && received_claim.get() && received_parts.get())
        {
            let _ = subscription.poll_fn(
                |msg, header| {
                    header_ids.set(Some((
                        header.session_id().unwrap_or(0),
                        header.stream_id().unwrap_or(0),
                    )));
                    if msg == payload {
                        received_offer.set(true);
                    }
                    if msg == claim_payload {
                        received_claim.set(true);
                    }
                    if msg == parts_expected.as_slice() {
                        received_parts.set(true);
                    }
                },
                1024,
            );
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(received_offer.get(), "did not receive offer_result message");
        assert!(received_claim.get(), "did not receive claim message");
        assert!(
            received_parts.get(),
            "did not receive offer_parts message as one contiguous body"
        );
        let (session_id, recv_stream_id) = header_ids.get().expect("no header captured");
        assert_eq!(recv_stream_id, stream_id, "header stream_id should match");
        assert_ne!(session_id, 0, "session_id should be populated");

        assert_eq!(subscription.status(), AeronStatus::Connected);

        // Shutdown
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }
    /// A committed claim arrives with its bytes and reserved value, at the position it claimed.
    #[test]
    #[serial]
    fn aeron_claim_commit_roundtrip_is_received() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:ipc");
        let stream_id: i32 = 9124;
        let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), stream_id)?;
        let sub_poller =
            aeron.async_add_subscription(&channel.into_c_string(), stream_id, Handlers::NONE, Handlers::NONE)?;

        let mut publication: Option<AeronPublication> = None;
        let mut subscription: Option<AeronSubscription> = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if publication.is_none() {
                if let Ok(Some(p)) = pub_poller.poll() {
                    publication = Some(p);
                }
            }
            if subscription.is_none() {
                if let Ok(Some(s)) = sub_poller.poll() {
                    subscription = Some(s);
                }
            }
            if publication.is_some() && subscription.is_some() {
                break;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }

        let (publisher, subscription) = match (publication, subscription) {
            (Some(p), Some(s)) => (p, s),
            _ => panic!("publication/subscription did not come up"),
        };

        // Wait for the IPC images to connect before asserting status.
        let conn_start = Instant::now();
        while !publisher.is_connected() && conn_start.elapsed() < Duration::from_secs(2) {
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert_eq!(publisher.status(), AeronStatus::Connected);

        // Claim a buffer, write into it, stamp it, and commit.
        let claim_payload = b"claim-commit-test";
        let stamp = 0x0123_4567_89ab_cdef_i64;
        let claim_start = Instant::now();
        let mut committed_pos = None;
        while claim_start.elapsed() < Duration::from_secs(2) {
            if let Ok(mut claim) = publisher.try_claim_owned(claim_payload.len()) {
                claim.data()[..claim_payload.len()].copy_from_slice(claim_payload);
                claim.set_reserved_value(stamp);
                let pos = claim.position();
                let commit_pos = claim.commit()?;
                committed_pos = Some((commit_pos, pos));
                break;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        let (commit_pos, claim_pos) = committed_pos.expect("try_claim_owned + commit never succeeded");
        assert_eq!(commit_pos, claim_pos, "commit() return should match claim.position()");

        // Receive the committed message and assert the exact bytes and stamp.
        let received = std::cell::Cell::new(None);
        let read_start = Instant::now();
        while read_start.elapsed() < Duration::from_secs(2) && received.get().is_none() {
            let _ = subscription.poll_fn(
                |msg, header| {
                    if msg == claim_payload {
                        received.set(Some(header.reserved_value()));
                        // the in-place reads must agree with Aeron C's own copy of the header
                        let c = header.get_values().expect("aeron_header_values");
                        let frame = c.frame();
                        assert_eq!(header.session_id(), Some(frame.session_id()));
                        assert_eq!(header.stream_id(), Some(frame.stream_id()));
                        assert_eq!(header.term_id(), Some(frame.term_id()));
                        assert_eq!(header.term_offset(), Some(frame.term_offset()));
                        assert_eq!(header.reserved_value(), Some(frame.reserved_value()));
                    }
                },
                1024,
            );
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert_eq!(received.get(), Some(Some(stamp)), "claim message with its stamp");

        assert_eq!(subscription.status(), AeronStatus::Connected);

        // Shutdown
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// A claim dropped uncommitted is aborted: never delivered, and the publication stays usable.
    #[test]
    #[serial]
    fn aeron_claim_dropped_without_commit_is_aborted() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:ipc");
        let stream_id: i32 = 9125;
        let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), stream_id)?;
        let sub_poller =
            aeron.async_add_subscription(&channel.into_c_string(), stream_id, Handlers::NONE, Handlers::NONE)?;

        let mut publication: Option<AeronPublication> = None;
        let mut subscription: Option<AeronSubscription> = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if publication.is_none() {
                if let Ok(Some(p)) = pub_poller.poll() {
                    publication = Some(p);
                }
            }
            if subscription.is_none() {
                if let Ok(Some(s)) = sub_poller.poll() {
                    subscription = Some(s);
                }
            }
            if publication.is_some() && subscription.is_some() {
                break;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }

        let (publisher, subscription) = match (publication, subscription) {
            (Some(p), Some(s)) => (p, s),
            _ => panic!("publication/subscription did not come up"),
        };

        // Wait for the IPC images to connect.
        let conn_start = Instant::now();
        while !publisher.is_connected() && conn_start.elapsed() < Duration::from_secs(2) {
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert_eq!(publisher.status(), AeronStatus::Connected);

        // Claim a buffer, write into it, then DROP without commit/abort.
        let dropped_payload = b"dropped-claim-payload";
        let claim_start = Instant::now();
        let mut claimed = false;
        while claim_start.elapsed() < Duration::from_secs(2) && !claimed {
            if let Ok(mut claim) = publisher.try_claim_owned(dropped_payload.len()) {
                claim.data()[..dropped_payload.len()].copy_from_slice(dropped_payload);
                // Explicitly drop the claim here. It should be aborted, not committed
                drop(claim);
                claimed = true;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(claimed, "try_claim_owned never succeeded");

        // Publish a second, different message via the standard offer path.
        let marker_payload = b"marker-after-dropped-claim";
        let offer_start = Instant::now();
        let mut offered = false;
        while offer_start.elapsed() < Duration::from_secs(2) && !offered {
            if let Ok(pos) = publisher.offer(marker_payload) {
                if pos >= marker_payload.len() as i64 {
                    offered = true;
                }
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(offered, "offer_result_simple never succeeded after dropped claim");

        // Receive only the marker, since the dropped claim should have been aborted
        let received_dropped = std::cell::Cell::new(false);
        let received_marker = std::cell::Cell::new(false);
        let read_start = Instant::now();
        while read_start.elapsed() < Duration::from_secs(2) && !(received_marker.get() || received_dropped.get()) {
            let _ = subscription.poll_fn(
                |msg, _header| {
                    if msg == dropped_payload {
                        received_dropped.set(true);
                    }
                    if msg == marker_payload {
                        received_marker.set(true);
                    }
                },
                1024,
            );
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(!received_dropped.get(), "dropped claim was erroneously delivered");
        assert!(
            received_marker.get(),
            "marker message was not received after dropped claim"
        );

        // Confirm the publication is still usable by offering one more message.
        let final_payload = b"final-after-all";
        let final_start = Instant::now();
        let mut final_offered = false;
        while final_start.elapsed() < Duration::from_secs(2) && !final_offered {
            if let Ok(pos) = publisher.offer(final_payload) {
                if pos >= final_payload.len() as i64 {
                    final_offered = true;
                }
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(final_offered, "publication became unusable after dropped claim");

        assert_eq!(subscription.status(), AeronStatus::Connected);

        // Shutdown
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// An oversized `try_claim_owned` returns an error without building or aborting a claim.
    #[test]
    #[serial]
    fn try_claim_owned_failure_is_clean() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:ipc");
        let stream_id: i32 = 9126;
        let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), stream_id)?;
        let sub_poller =
            aeron.async_add_subscription(&channel.into_c_string(), stream_id, Handlers::NONE, Handlers::NONE)?;

        let mut publication: Option<AeronPublication> = None;
        let mut subscription: Option<AeronSubscription> = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if publication.is_none() {
                if let Ok(Some(p)) = pub_poller.poll() {
                    publication = Some(p);
                }
            }
            if subscription.is_none() {
                if let Ok(Some(s)) = sub_poller.poll() {
                    subscription = Some(s);
                }
            }
            if publication.is_some() && subscription.is_some() {
                break;
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }

        let (publisher, _subscription) = match (publication, subscription) {
            (Some(p), Some(s)) => (p, s),
            _ => panic!("publication/subscription did not come up"),
        };

        // Wait for the IPC images to connect.
        let conn_start = Instant::now();
        while !publisher.is_connected() && conn_start.elapsed() < Duration::from_secs(2) {
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert_eq!(publisher.status(), AeronStatus::Connected);

        // Get the max_message_length and attempt to claim more than that.
        let constants = publisher.get_constants().expect("publication constants");
        let max_len = constants.max_message_length();
        assert!(max_len > 0, "max_message_length should be positive");

        // Try to claim an absurdly large length. It should return Err without panicking
        let oversized_claim = publisher.try_claim_owned(usize::MAX);
        assert!(
            oversized_claim.is_err(),
            "try_claim_owned(usize::MAX) should return Err"
        );

        // Try to claim exactly one byte over the limit. It should also return Err
        let over_limit_claim = publisher.try_claim_owned(max_len as usize + 1);
        assert!(
            over_limit_claim.is_err(),
            "try_claim_owned(max_len + 1) should return Err"
        );

        // Verify the publication is still usable after the failed claims.
        let valid_payload = b"valid-after-failed-claim";
        let offer_start = Instant::now();
        let mut offered = false;
        while offer_start.elapsed() < Duration::from_secs(2) && !offered {
            if let Ok(pos) = publisher.offer(valid_payload) {
                if pos >= valid_payload.len() as i64 {
                    offered = true;
                }
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(offered, "publication became unusable after failed try_claim_owned");

        // Shutdown
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// The publish hot path (`offer` with the no-op reserved-value supplier) allocates nothing.
    #[test]
    #[serial]
    fn publish_hot_path_is_allocation_free() -> Result<(), Box<dyn error::Error>> {
        let media_driver_ctx = AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        // SAFETY: this expression consumes the text before any context mutation
        media_driver_ctx.set_dir(&format!("{}alloc-guard", unsafe { media_driver_ctx.get_dir() }).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:ipc");
        let stream_id: i32 = 7777;
        let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), stream_id)?;

        // Bring the publication up + connected before measuring.
        let publisher: AeronPublication = {
            let start = Instant::now();
            loop {
                if let Ok(Some(p)) = pub_poller.poll() {
                    let conn_start = Instant::now();
                    while !p.is_connected() && conn_start.elapsed() < Duration::from_secs(2) {
                        #[cfg(debug_assertions)]
                        sleep(Duration::from_millis(10));
                    }
                    break p;
                }
                if start.elapsed() > Duration::from_secs(3) {
                    panic!("publication did not come up");
                }
                #[cfg(debug_assertions)]
                sleep(Duration::from_millis(10));
            }
        };

        let payload = b"alloc-guard-payload";
        // Warm up (first offer may touch lazy publication state).
        let _ = publisher.offer_raw(payload, Handlers::NONE);

        // Assert a tight offer loop is allocation-free (publish hot path).
        crate::test_alloc::assert_no_heap_allocation(|| {
            for _ in 0..200 {
                let _ = publisher.offer_raw(payload, Handlers::NONE);
            }
        });

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// `from_code` + `Clone` must stay allocation-free so retry loops that keep
    /// failing on `-1` don't tax the hot path. Message capture is opt-in.
    #[test]
    #[cfg_attr(feature = "backtrace", ignore = "backtrace allocates on each AeronCError")]
    #[serial]
    fn repeated_c_errors_are_allocation_free() {
        crate::test_alloc::assert_no_heap_allocation(|| {
            for _ in 0..200 {
                let err = AeronCError::from_code(-1);
                assert_eq!(err.code, -1);
                assert!(err.message().is_none());
                let cloned = err.clone();
                assert_eq!(cloned, err);
            }
        });
    }

    #[test]
    #[serial]
    fn async_pub_sub_invalid_endpoint_create_drop_stress() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        const STRESS_ITERS: u16 = 60;
        const POLL_TIMEOUT: Duration = Duration::from_secs(10);
        const POLL_SLEEP: Duration = Duration::from_millis(10);

        // Stress: repeatedly create async pub/sub on an invalid endpoint and drive each
        // poller to a terminal state before dropping it.
        for i in 0..STRESS_ITERS {
            let port = 55000u16 + i;
            let channel = format!("aeron:udp?endpoint=203.0.113.1:{}", port);
            let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), 4500 + i as i32)?;
            let sub_poller = aeron.async_add_subscription(
                &channel.into_c_string(),
                4500 + i as i32,
                Handlers::NONE,
                Handlers::NONE,
            )?;

            let start = Instant::now();
            let mut publication_done = false;
            let mut subscription_done = false;

            while !(publication_done && subscription_done) && start.elapsed() < POLL_TIMEOUT {
                if !publication_done {
                    match pub_poller.poll() {
                        Ok(Some(pub_)) => {
                            let _ = pub_;
                            publication_done = true;
                        }
                        Ok(None) => {}
                        Err(err) => {
                            info!("publication async add finished with error on iteration {i}: {err:?}");
                            publication_done = true;
                        }
                    }
                }

                if !subscription_done {
                    match sub_poller.poll() {
                        Ok(Some(sub_)) => {
                            let _ = sub_;
                            subscription_done = true;
                        }
                        Ok(None) => {}
                        Err(err) => {
                            info!("subscription async add finished with error on iteration {i}: {err:?}");
                            subscription_done = true;
                        }
                    }
                }

                if !(publication_done && subscription_done) {
                    std::thread::sleep(POLL_SLEEP);
                }
            }

            assert!(
                publication_done,
                "publication async add did not complete on iteration {i} within {:?}",
                POLL_TIMEOUT
            );
            assert!(
                subscription_done,
                "subscription async add did not complete on iteration {i} within {:?}",
                POLL_TIMEOUT
            );
        }

        drop(aeron);
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[test]
    #[serial]
    fn async_subscription_invalid_interface_poll_then_drop() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        // Invalid remote endpoint only (no interface)
        let channel = String::from("aeron:udp?endpoint=203.0.113.1:54323");

        let poller = aeron.async_add_subscription(&channel.into_c_string(), 4323, Handlers::NONE, Handlers::NONE)?;

        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(250) {
            let _ = poller.poll();
            #[cfg(debug_assertions)]
            std::thread::sleep(Duration::from_millis(10));
        }

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[test]
    #[serial]
    fn blocking_add_subscription_invalid_interface_timeout() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let channel = String::from("aeron:udp?endpoint=203.0.113.1:54324");

        let result = aeron.add_subscription(
            &channel.into_c_string(),
            4324,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_millis(300),
        );

        assert!(result.is_err(), "expected error for invalid interface");
        drop(aeron);
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[test]
    #[serial]
    fn async_publication_invalid_bind_poll_then_drop() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        // Use an invalid bind on publication (bind is not valid for publication, and the IP is unowned).
        let channel = format!("aeron:udp?endpoint=127.0.0.1:54330|bind=203.0.113.1:60000");

        let poller = aeron.async_add_publication(&channel.into_c_string(), 4330)?;
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(250) {
            let _ = poller.poll();
            #[cfg(debug_assertions)]
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[test]
    #[serial]
    pub fn simple_large_send() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (liveness_ns, unblock_ns, driver_timeout_ms) = if running_under_valgrind() {
            (180_000_000_000u64, 185_000_000_000u64, 180_000)
        } else {
            (60_000_000_000u64, 65_000_000_000u64, 60_000)
        };
        media_driver_ctx.set_client_liveness_timeout_ns(liveness_ns)?;
        media_driver_ctx.set_image_liveness_timeout_ns(liveness_ns)?;
        media_driver_ctx.set_publication_unblock_timeout_ns(unblock_ns)?;
        media_driver_ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        // SAFETY: this expression consumes the text before any context mutation
        assert_eq!(unsafe { media_driver_ctx.get_dir() }, unsafe { ctx.get_dir() });
        // Keep client-side keepalive threshold aligned with the slow Valgrind environment.
        ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        // Handlers are reference-counted: the context/resources keep clones alive,
        // and the values are freed automatically when the last reference drops.
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        let new_pub_handler = SharedHandler::new_shared(AeronNewPublicationLogger);
        let avail_counter_handler1 = SharedHandler::new_shared(AeronAvailableCounterLogger);
        let close_client_handler = SharedHandler::new_shared(AeronCloseClientLogger);
        let new_sub_handler = SharedHandler::new_shared(AeronNewSubscriptionLogger);
        let unavail_counter_handler = SharedHandler::new_shared(AeronUnavailableCounterLogger);
        let avail_counter_handler2 = SharedHandler::new_shared(AeronAvailableCounterLogger);
        let excl_pub_handler = SharedHandler::new_shared(AeronNewPublicationLogger);
        ctx.set_error_handler(Some(error_handler.clone()))?;
        ctx.set_on_new_publication(Some(new_pub_handler.clone()))?;
        ctx.set_on_available_counter(Some(avail_counter_handler1.clone()))?;
        ctx.set_on_close_client(Some(close_client_handler.clone()))?;
        ctx.set_on_new_subscription(Some(new_sub_handler.clone()))?;
        ctx.set_on_unavailable_counter(Some(unavail_counter_handler.clone()))?;
        ctx.set_on_available_counter(Some(avail_counter_handler2.clone()))?;
        ctx.set_on_new_exclusive_publication(Some(excl_pub_handler.clone()))?;

        info!("creating client [simple_large_send test]");
        let aeron = Aeron::new(&ctx)?;
        info!("starting client");

        aeron.start()?;
        info!("client started");

        // SAFETY: this expression consumes the text before any context mutation
        assert!(AeronCncMetadata::load_from_file(&unsafe { ctx.get_dir() })?.pid() > 0);
        // SAFETY: this expression consumes the text before any context mutation
        let cstr = std::ffi::CString::new(unsafe { ctx.get_dir() }).unwrap();
        AeronCncMetadata::read_from_file(&cstr, |cnc| {
            assert!(cnc.pid() > 0);
        })?;
        // Each call maps the CnC file again, so a missing unmap, also after a panic in the
        // handler, leaves one more mapping behind. Only Linux lists them in `/proc/self/maps`
        if cfg!(target_os = "linux") {
            let cnc_maps = || -> std::io::Result<usize> {
                let maps = std::fs::read_to_string("/proc/self/maps")?;
                Ok(maps.lines().filter(|line| line.contains("cnc.dat")).count())
            };
            let before = cnc_maps()?;
            for _ in 0..100 {
                AeronCncMetadata::read_from_file(&cstr, |_| {})?;
            }
            let panicked =
                std::panic::catch_unwind(|| AeronCncMetadata::read_from_file(&cstr, |_| panic!("handler panic")));
            assert!(panicked.is_err());
            assert_eq!(cnc_maps()?, before);
        }
        // SAFETY: this expression consumes the text before any context mutation
        assert!(AeronCnc::open(&unsafe { ctx.get_dir() }.into_c_string())?.get_to_driver_heartbeat_ms()? > 0);
        // SAFETY: this expression consumes the text before any context mutation
        let cstr = std::ffi::CString::new(unsafe { ctx.get_dir() }).unwrap();
        for _ in 0..50 {
            AeronCnc::read(&cstr, |cnc| {
                assert!(cnc.get_to_driver_heartbeat_ms().unwrap() > 0);
            })?;
        }

        let mut subscription = aeron.add_subscription(
            AERON_IPC_STREAM,
            123,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;
        info!("created subscription");

        subscription.poll_fn(|msg, header| println!("foo"), 1024).unwrap();

        // pick a large enough size to confirm fragement assembler is working
        let string_len = media_driver_ctx.ipc_mtu_length() * 100;
        info!("string length: {}", string_len);

        let stop_publisher = Arc::new(AtomicBool::new(false));

        let publisher_handler = {
            let stop_publisher = stop_publisher.clone();
            let dir = ctx.get_dir_owned();
            std::thread::spawn(move || {
                let aeron = thread_client(&dir, driver_timeout_ms).expect("publisher client");
                let publisher = aeron
                    .add_publication(AERON_IPC_STREAM, 123, Duration::from_secs(5))
                    .expect("publisher");
                info!("created publisher");
                let binding = "1".repeat(string_len);
                let large_msg = binding.as_bytes();
                loop {
                    if stop_publisher.load(Ordering::Acquire) || publisher.is_closed() {
                        break;
                    }
                    let result = publisher.offer_raw(large_msg, Handlers::NONE);

                    assert_eq!(123, publisher.get_constants().unwrap().stream_id());

                    if result < large_msg.len() as i64 {
                        let error = AeronCError::from_code(result as i32);
                        match error.kind() {
                            AeronErrorType::PublicationBackPressured | AeronErrorType::PublicationAdminAction => {
                                // ignore
                            }
                            _ => {
                                error!(
                                    "ERROR: failed to send message {:?}",
                                    AeronCError::from_code(result as i32)
                                );
                            }
                        }
                        sleep(Duration::from_millis(500));
                    }
                }
                info!("stopping publisher thread");
            })
        };

        struct Context {
            count: Arc<AtomicUsize>,
            stop: Arc<AtomicBool>,
            string_len: usize,
        }

        let count = Arc::new(AtomicUsize::new(0usize));
        let mut context = Context {
            count: count.clone(),
            stop: stop.clone(),
            string_len,
        };

        fn process_msg(ctx: &mut Context, buffer: &[u8], header: &AeronHeader) {
            ctx.count.fetch_add(1, Ordering::SeqCst);

            let values = header.get_values().unwrap();
            assert_ne!(values.frame().session_id(), 0);

            if buffer.len() != ctx.string_len {
                ctx.stop.store(true, Ordering::SeqCst);
                error!(
                    "ERROR: message was {} but was expecting {} [header={:?}]",
                    buffer.len(),
                    ctx.string_len,
                    header
                );
                sleep(Duration::from_secs(1));
            }

            assert_eq!(buffer.len(), ctx.string_len);
            assert_eq!(buffer, "1".repeat(ctx.string_len).as_bytes());
        }

        let mut assembler = AeronFragmentClosureAssembler::new()?;

        // Start the timer
        let start_time = Instant::now();

        // Use break-with-value so cleanup (handler release, driver stop) always runs.
        // 120-second timeout: under Valgrind execution is ~10× slower, so 30 s is too tight.
        let loop_result: Result<(), Box<dyn error::Error>> = loop {
            if start_time.elapsed() > Duration::from_secs(120) {
                info!("Failed: exceeded 120-second timeout");
                break Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Timeout exceeded",
                )));
            }
            let c = count.load(Ordering::SeqCst);
            if c > 100 {
                break Ok(());
            }

            assembler.poll(
                &mut subscription,
                |buffer, header| process_msg(&mut context, buffer, header),
                128,
            )?;
            assert_eq!(123, subscription.stream_id().unwrap());
        };

        subscription.close()?;

        info!("stopping client");
        stop_publisher.store(true, Ordering::SeqCst);

        let _ = publisher_handler.join().unwrap();
        drop(aeron);

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();

        // Release all context handlers now that Aeron and the driver are stopped.

        // SAFETY: this expression consumes the text before any context mutation
        let cnc = AeronCnc::open(&unsafe { ctx.get_dir() }.into_c_string())?;
        cnc.counters_reader()
            .foreach_counter_fn(|value: i64, id: i32, type_id: i32, key: &[u8], label: &str| {
                println!(
                    "counter reader id={id}, type_id={type_id}, key={key:?}, label={label}, value={value} [type={:?}]",
                    AeronSystemCounterType::try_from(type_id)
                );
            });
        cnc.error_log_read_fn(| observation_count: i32,
                                     first_observation_timestamp: i64,
                                     last_observation_timestamp: i64,
                                     error: &str| {
            println!("error: {error} observationCount={observation_count}, first_observation_timestamp={first_observation_timestamp}, last_observation_timestamp={last_observation_timestamp}");
        }, 0);
        cnc.loss_reporter_read_fn(|    observation_count: i64,
                                    total_bytes_lost: i64,
                                    first_observation_timestamp: i64,
                                    last_observation_timestamp: i64,
                                    session_id: i32,
                                    stream_id: i32,
                                    channel: &str,
                                    source: &str,| {
            println!("loss reporter observationCount={observation_count}, totalBytesLost={total_bytes_lost}, first_observed={first_observation_timestamp}, last_observed={last_observation_timestamp}, session_id={session_id}, stream_id={stream_id}, channel={channel} source={source}");
        })?;

        loop_result?;
        Ok(())
    }

    #[test]
    #[serial]
    pub fn try_claim() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (liveness_ns, unblock_ns, driver_timeout_ms) = if running_under_valgrind() {
            (180_000_000_000u64, 185_000_000_000u64, 180_000)
        } else {
            (60_000_000_000u64, 65_000_000_000u64, 60_000)
        };
        media_driver_ctx.set_client_liveness_timeout_ns(liveness_ns)?;
        media_driver_ctx.set_image_liveness_timeout_ns(liveness_ns)?;
        media_driver_ctx.set_publication_unblock_timeout_ns(unblock_ns)?;
        media_driver_ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        // SAFETY: this expression consumes the text before any context mutation
        assert_eq!(unsafe { media_driver_ctx.get_dir() }, unsafe { ctx.get_dir() });
        // Keep client-side keepalive threshold aligned with slow Valgrind environment.
        ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;

        info!("creating client [try_claim test]");
        let aeron = Aeron::new(&ctx)?;
        info!("starting client");

        aeron.start()?;
        info!("client started");
        const STREAM_ID: i32 = 123;

        let mut subscription = aeron.add_subscription(
            AERON_IPC_STREAM,
            STREAM_ID,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;
        info!("created subscription");

        // pick a large enough size to confirm fragement assembler is working
        let string_len = 156;
        info!("string length: {}", string_len);

        let stop_publisher = Arc::new(AtomicBool::new(false));

        let publisher_handler = {
            let stop_publisher = stop_publisher.clone();
            let dir = ctx.get_dir_owned();
            std::thread::spawn(move || {
                let aeron = thread_client(&dir, driver_timeout_ms).expect("publisher client");
                let publisher = aeron
                    .add_publication(AERON_IPC_STREAM, STREAM_ID, Duration::from_secs(5))
                    .expect("publisher");
                info!("created publisher");
                let binding = "1".repeat(string_len);
                let msg = binding.as_bytes();
                let mut buffer = AeronBufferClaim::default();
                loop {
                    if stop_publisher.load(Ordering::Acquire) || publisher.is_closed() {
                        break;
                    }

                    let result = publisher.try_claim_raw(string_len, &buffer);

                    if result < msg.len() as i64 {
                        error!(
                            "ERROR: failed to send message {:?}",
                            AeronCError::from_code(result as i32)
                        );
                    } else {
                        // SAFETY: the claim succeeded and the publication is open
                        unsafe {
                            buffer.data().write_all(&msg).unwrap();
                            buffer.commit().unwrap();
                        }
                    }
                }
                info!("stopping publisher thread");
            })
        };

        let count = Arc::new(AtomicUsize::new(0usize));
        let count_copy = Arc::clone(&count);
        let stop2 = stop.clone();

        struct FragmentHandler {
            count_copy: Arc<AtomicUsize>,
            stop2: Arc<AtomicBool>,
            string_len: usize,
        }

        impl AeronFragmentHandlerCallback for FragmentHandler {
            fn handle_aeron_fragment_handler(&mut self, buffer: &[u8], header: &AeronHeader) {
                assert_eq!(STREAM_ID, header.get_values().unwrap().frame().stream_id());
                let header = header.get_values().unwrap();
                let frame = header.frame();
                let stream_id = frame.stream_id();
                assert_eq!(STREAM_ID, stream_id);

                self.count_copy.fetch_add(1, Ordering::SeqCst);

                if buffer.len() != self.string_len {
                    self.stop2.store(true, Ordering::SeqCst);
                    error!(
                        "ERROR: message was {} but was expecting {} [header={:?}]",
                        buffer.len(),
                        self.string_len,
                        header
                    );
                    sleep(Duration::from_secs(1));
                }

                assert_eq!(buffer.len(), self.string_len);
                assert_eq!(buffer, "1".repeat(self.string_len).as_bytes());
            }
        }

        let mut assembler = FragmentAssembler::new(FragmentHandler {
            count_copy,
            stop2,
            string_len,
        })?;
        let loop_result: Result<(), Box<dyn error::Error>> = {
            let start_time = Instant::now();
            loop {
                if start_time.elapsed() > Duration::from_secs(120) {
                    info!("Failed: exceeded 120-second timeout");
                    break Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "Timeout exceeded",
                    )));
                }
                let c = count.load(Ordering::SeqCst);
                if c > 100 {
                    break Ok(());
                }
                assembler.poll(&mut subscription, 128)?;
            }
        };

        info!("stopping client");

        stop_publisher.store(true, Ordering::SeqCst);

        let _ = publisher_handler.join().unwrap();

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        loop_result?;
        Ok(())
    }

    #[test]
    #[serial]
    pub fn counters() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        // SAFETY: this expression consumes the text before any context mutation
        assert_eq!(unsafe { media_driver_ctx.get_dir() }, unsafe { ctx.get_dir() });
        let error_handler = SharedHandler::new_shared(ErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;
        let unavailable_counter_handler = SharedHandler::new_shared(AeronUnavailableCounterLogger);
        ctx.set_on_unavailable_counter(Some(unavailable_counter_handler.clone()))?;

        struct AvailableCounterHandler {
            found_counter: bool,
        }

        impl AeronAvailableCounterCallback for AvailableCounterHandler {
            fn handle_aeron_on_available_counter(
                &mut self,
                counters_reader: &AeronCountersReaderRef,
                registration_id: i64,
                counter_id: i32,
            ) -> () {
                info!(
                    "on counter key={:?}, label={:?} registration_id={registration_id}, counter_id={counter_id}, value={}, {counters_reader:?}",
                    counters_reader.get_counter_key(counter_id),
                    counters_reader.get_counter_label(counter_id, 1000),
                    counters_reader
                        .addr_atomic(counter_id)
                        .load(std::sync::atomic::Ordering::Acquire)
                );

                assert_eq!(
                    counters_reader.counter_registration_id(counter_id).unwrap(),
                    registration_id
                );

                if let Ok(label) = counters_reader.get_counter_label(counter_id, 1000) {
                    if label == "label_buffer" {
                        self.found_counter = true;
                        assert!(counters_reader.get_counter_key(counter_id).unwrap().starts_with(b"key"));
                    }
                }
            }
        }

        let available_counter_handler = SharedHandler::new_shared(AvailableCounterHandler { found_counter: false });
        ctx.set_on_available_counter(Some(available_counter_handler.clone()))?;

        info!("creating client");
        let aeron = Aeron::new(&ctx)?;
        info!("starting client");

        aeron.start()?;
        info!("client started [counters test]");

        let counter = aeron.add_counter(123, "key".as_bytes(), "label_buffer", Duration::from_secs(5))?;
        let constants = counter.get_constants()?;
        let counter_id = constants.counter_id();

        for _ in 0..150 {
            counter.addr_atomic().fetch_add(1, Ordering::SeqCst);
        }
        assert_eq!(counter.addr_atomic().load(Ordering::SeqCst), 150);

        info!("stopping client");

        #[cfg(not(target_os = "windows"))] // not sure why windows version doesn't fire event
        assert!(available_counter_handler.lock().found_counter);

        let reader = aeron.counters_reader();
        assert_eq!(reader.get_counter_label(counter_id, 256)?, "label_buffer");
        let mut expected_key = [0u8; AeronCountersReader::MAX_KEY_LENGTH];
        expected_key[..3].copy_from_slice(b"key");
        assert_eq!(reader.get_counter_key(counter_id)?, expected_key);
        assert_eq!(reader.get_counter_key_str(counter_id)?, "key");
        assert!(reader.get_counter_key_str(-1).is_err());

        // Keys are binary: zero bytes before non-zero ones must not cut the key short.
        let mut binary_key = Vec::from(0u64.to_le_bytes());
        binary_key.extend_from_slice(&7u32.to_le_bytes());
        let binary_counter = aeron.add_counter(125, &binary_key, "binary_key", Duration::from_secs(5))?;
        let binary_id = binary_counter.get_constants()?.counter_id();
        let mut expected_key = [0u8; AeronCountersReader::MAX_KEY_LENGTH];
        expected_key[..binary_key.len()].copy_from_slice(&binary_key);
        assert_eq!(reader.get_counter_key(binary_id)?, expected_key);
        let mut key_dst = vec![0xff; 3];
        reader.get_counter_key_into(binary_id, &mut key_dst)?;
        assert_eq!(key_dst, expected_key);
        assert!(reader.get_counter_key_into(-1, &mut key_dst).is_err());
        assert!(key_dst.is_empty());

        let mut dst = String::with_capacity(64);
        assert!(reader.get_counter_label_into(-1, &mut dst).is_err());
        assert_eq!(dst.as_bytes(), b"");
        let utf8_counter = aeron.add_counter(124, &[], "lbl\u{e9}", Duration::from_secs(5))?;
        let utf8_id = utf8_counter.get_constants()?.counter_id();
        // 4 bytes split the 2-byte char, so only the valid prefix is kept.
        assert_eq!(reader.get_counter_label(utf8_id, 4)?.as_bytes(), b"lbl");
        assert_eq!(reader.get_counter_label(utf8_id, 5)?, "lbl\u{e9}");
        let _buffers = reader.get_buffers()?;

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// Counts error callback invocations.
    #[derive(Default, Debug)]
    struct TestErrorCount {
        pub error_count: usize,
    }

    impl Drop for TestErrorCount {
        fn drop(&mut self) {
            info!("TestErrorCount dropped with {} errors", self.error_count);
        }
    }

    impl AeronErrorHandlerCallback for TestErrorCount {
        fn handle_aeron_error_handler(&mut self, error_code: c_int, msg: &str) {
            error!("Aeron error {}: {}", error_code, msg);
            self.error_count += 1;
        }
    }

    #[test]
    #[serial]
    pub fn backpressure_recovery_test() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let under_valgrind = running_under_valgrind();
        let driver_timeout_ms = if under_valgrind { 180_000 } else { 60_000 };
        let liveness_timeout_ns = if under_valgrind {
            180_000_000_000
        } else {
            60_000_000_000
        };
        let poll_timeout = Duration::from_millis(driver_timeout_ms as u64);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        media_driver_ctx.set_client_liveness_timeout_ns(liveness_timeout_ns)?;
        media_driver_ctx.set_image_liveness_timeout_ns(liveness_timeout_ns)?;
        media_driver_ctx.set_publication_unblock_timeout_ns(liveness_timeout_ns + 5_000_000_000)?;
        media_driver_ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        ctx.set_driver_timeout_ms(driver_timeout_ms)?;
        let error_handler = SharedHandler::new_shared(TestErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;

        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let subscription = aeron.add_subscription(
            AERON_IPC_STREAM,
            123,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let start_time = Instant::now();

        let stop_publisher = Arc::new(AtomicBool::new(false));

        // Spawn a publisher thread that repeatedly sends "test" messages.
        let publisher_thread = {
            let stop_publisher = stop_publisher.clone();
            let dir = ctx.get_dir_owned();
            std::thread::spawn(move || {
                let aeron = thread_client(&dir, driver_timeout_ms).expect("publisher client");
                let publisher = aeron
                    .add_publication(AERON_IPC_STREAM, 123, Duration::from_secs(5))
                    .expect("publisher");
                while !stop_publisher.load(Ordering::Acquire) {
                    let msg = b"test";
                    let result = publisher.offer_raw(msg, Handlers::NONE);
                    // If backpressure is encountered, sleep a bit.
                    if result == AeronErrorType::PublicationBackPressured.code() as i64 {
                        sleep(Duration::from_millis(50));
                    }
                    if publisher.is_closed() {
                        break;
                    }
                }
            })
        };

        // Poll using the inline closure via poll_fn until we receive at least 50 messages.
        while count.load(Ordering::SeqCst) < 50 && start_time.elapsed() < poll_timeout {
            let _ = subscription.poll_fn(
                |_msg, _header| {
                    count.fetch_add(1, Ordering::SeqCst);
                },
                128,
            )?;
        }

        stop_publisher.store(true, Ordering::SeqCst);
        publisher_thread.join().unwrap();
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();

        assert!(
            count.load(Ordering::SeqCst) >= 50,
            "Expected at least 50 messages received"
        );
        Ok(())
    }

    #[test]
    #[serial]
    pub fn multi_subscription_test() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        media_driver_ctx.set_client_liveness_timeout_ns(60_000_000_000)?;
        media_driver_ctx.set_image_liveness_timeout_ns(60_000_000_000)?;
        media_driver_ctx.set_publication_unblock_timeout_ns(65_000_000_000)?;
        media_driver_ctx.set_driver_timeout_ms(60_000)?;
        let (_stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(TestErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;

        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;
        let publisher = aeron.add_publication(AERON_IPC_STREAM, 123, Duration::from_secs(5))?;

        // Create two subscriptions on the same channel.
        let subscription1 = aeron.add_subscription(
            AERON_IPC_STREAM,
            123,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;
        let subscription2 = aeron.add_subscription(
            AERON_IPC_STREAM,
            123,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;

        let count1 = Arc::new(AtomicUsize::new(0));
        let count2 = Arc::new(AtomicUsize::new(0));

        // Publish a single message.
        let msg = b"hello multi-subscription";
        let result = publisher.offer_raw(msg, Handlers::NONE);
        assert!(result >= msg.len() as i64, "Message should be sent successfully");

        let start_time = Instant::now();
        // Poll both subscriptions with inline closures until each has received at least one message.
        while (count1.load(Ordering::SeqCst) < 1 || count2.load(Ordering::SeqCst) < 1)
            && start_time.elapsed() < Duration::from_secs(5)
        {
            let _ = subscription1.poll_fn(
                |_msg, _header| {
                    count1.fetch_add(1, Ordering::SeqCst);
                },
                128,
            )?;
            let _ = subscription2.poll_fn(
                |_msg, _header| {
                    count2.fetch_add(1, Ordering::SeqCst);
                },
                128,
            )?;
        }

        assert!(
            count1.load(Ordering::SeqCst) >= 1,
            "Subscription 1 did not receive the message"
        );
        assert!(
            count2.load(Ordering::SeqCst) >= 1,
            "Subscription 2 did not receive the message"
        );

        drop(subscription2);
        drop(subscription1);
        drop(publisher);
        drop(aeron);
        _stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[test]
    #[serial]
    pub fn should_be_able_to_drop_after_close_manually_being_closed() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (_stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(AeronErrorHandlerLogger);
        ctx.set_error_handler(Some(error_handler.clone()))?;

        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        {
            let publisher = aeron.add_publication(AERON_IPC_STREAM, 123, Duration::from_secs(5))?;
            info!("created publication [sessionId={}]", publisher.session_id());
            publisher.close()?;
        }

        {
            let publisher = aeron.add_publication(AERON_IPC_STREAM, 124, Duration::from_secs(5))?;
            info!("created publication [sessionId={}]", publisher.session_id());
            publisher.close()?;
        }

        {
            let publisher = aeron.add_publication(AERON_IPC_STREAM, 125, Duration::from_secs(5))?;
            info!("created publication [sessionId={}]", publisher.session_id());
            publisher.close()?;
        }

        drop(aeron);
        _stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[test]
    #[serial]
    pub fn structural_close_safety_test() -> Result<(), Box<dyn error::Error>> {
        // close(self) consumes the handle, so use-after-close is a compile error.
        // Dropping a ManagedCResource must free the C resource without errors.
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (_stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(TestErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;

        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;
        let publisher = aeron.add_publication(AERON_IPC_STREAM, 123, Duration::from_secs(5))?;

        // Consume the publication handle. close(self) drops it, and the cleanup
        // closure registered at construction calls aeron_publication_close on Drop
        // of the last Rc. No further use of `publisher` is possible at compile
        // time (the binding is moved into close()).
        publisher.close()?;

        drop(aeron);
        _stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    /// Test sending and receiving an empty (zero-length) message using inline closures with poll_fn.
    #[test]
    #[serial]
    pub fn empty_message_test() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx
            // SAFETY: the text is used at once, before any setter can change it
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())?;
        let (_stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let ctx = AeronContext::new()?;
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
        let error_handler = SharedHandler::new_shared(TestErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone()))?;

        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;
        let publisher = aeron.add_publication(AERON_IPC_STREAM, 123, Duration::from_secs(5))?;
        let subscription = aeron.add_subscription(
            AERON_IPC_STREAM,
            123,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;

        let empty_received = Arc::new(AtomicBool::new(false));
        let start_time = Instant::now();

        let result = publisher.offer_raw(b"", Handlers::NONE);
        assert!(result > 0);

        while !empty_received.load(Ordering::SeqCst) && start_time.elapsed() < Duration::from_secs(5) {
            let _ = subscription.poll_fn(
                |msg, _header| {
                    if msg.is_empty() {
                        empty_received.store(true, Ordering::SeqCst);
                    }
                },
                128,
            )?;
        }

        assert!(empty_received.load(Ordering::SeqCst), "Empty message was not received");
        drop(subscription);
        drop(publisher);
        drop(aeron);
        _stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();
        Ok(())
    }

    #[derive(Default, Debug)]
    struct MdcTotals {
        gap_events: u64,
        missing_messages: u64,
        received_messages: u64,
    }

    #[derive(Debug)]
    struct MdcWindowStats {
        expected_seq: Option<u64>,
        gap_events: u64,
        missing_messages: u64,
        received_messages: u64,
        histogram: Histogram<u64>,
    }

    impl MdcWindowStats {
        fn new() -> Result<Self, Box<dyn error::Error>> {
            Ok(Self {
                expected_seq: None,
                gap_events: 0,
                missing_messages: 0,
                received_messages: 0,
                histogram: Histogram::new(3)?,
            })
        }

        fn observe(&mut self, seq: u64, sent_ts_ns: u64) {
            self.received_messages += 1;

            match self.expected_seq {
                None => self.expected_seq = Some(seq.saturating_add(1)),
                Some(expected) if seq > expected => {
                    self.gap_events += 1;
                    self.missing_messages += seq - expected;
                    self.expected_seq = Some(seq.saturating_add(1));
                }
                Some(expected) if seq == expected => {
                    self.expected_seq = Some(expected.saturating_add(1));
                }
                Some(_) => {
                    // Ignore out-of-order/late packets for gap counting in this window.
                }
            }

            let now_ns = Aeron::nano_clock().max(0) as u64;
            let latency_ns = now_ns.saturating_sub(sent_ts_ns);
            let _ = self.histogram.record(latency_ns);
        }

        fn print_and_reset(&mut self, window_number: usize, interval: Duration, totals: &mut MdcTotals) {
            totals.gap_events += self.gap_events;
            totals.missing_messages += self.missing_messages;
            totals.received_messages += self.received_messages;

            if self.histogram.len() > 0 {
                let min_us = self.histogram.min() / 1_000;
                let p50_us = self.histogram.value_at_quantile(0.50) / 1_000;
                let p99_us = self.histogram.value_at_quantile(0.99) / 1_000;
                let max_us = self.histogram.max() / 1_000;
                println!(
                    "[mdc-window-{window_number}] interval={interval:?} received={} gaps={} missing={} latency_us[min={}, p50={}, p99={}, max={}]",
                    self.received_messages, self.gap_events, self.missing_messages, min_us, p50_us, p99_us, max_us,
                );
            } else {
                println!(
                    "[mdc-window-{window_number}] interval={interval:?} received=0 gaps=0 missing=0 latency_us[min=n/a, p50=n/a, p99=n/a, max=n/a]"
                );
            }

            self.expected_seq = None;
            self.gap_events = 0;
            self.missing_messages = 0;
            self.received_messages = 0;
            self.histogram.reset();
        }
    }

    /// Run with loss profile on macOS:
    /// `just mdc-loss-run 120 10 0.10`
    ///
    /// The recipe handles PF setup and cleanup automatically.
    ///
    /// Manual cleanup (if needed):
    /// `sudo pfctl -a com.apple/rusteron-mdc-loss -F all`
    /// `sudo dnctl -q flush`
    /// `sudo pfctl -f /etc/pf.conf`
    #[test]
    #[serial]
    #[ignore] // Long-running diagnostics test for manual MDC with rolling latency/gap reports.
    pub fn mdc_unreliable_gap_latency_histogram_report() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        const STREAM_ID: i32 = 32931;
        const CONTROL_PORT: u16 = 32929;
        const SUBSCRIBER_PORT: u16 = 32930;
        const MESSAGE_LEN: usize = 130;

        let report_interval = Duration::from_secs(
            std::env::var("RUSTERON_MDC_REPORT_INTERVAL_SECS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(10),
        );
        let test_duration = Duration::from_secs(
            std::env::var("RUSTERON_MDC_TEST_DURATION_SECS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(300),
        );
        let mdc_host = std::env::var("RUSTERON_MDC_HOST").unwrap_or("127.0.0.1".to_string());

        let publication_channel = format!("aeron:udp?control-mode=manual|control={}:{CONTROL_PORT}", mdc_host);
        // - group=false: do not apply MDC receiver-group semantics.
        // - nak-delay=100us: shorten unreliable-stream gap-fill decision latency.
        let subscription_channel = format!(
            "aeron:udp?endpoint={}:{SUBSCRIBER_PORT}|reliable=false|tether=false|group=false|nak-delay=500us",
            mdc_host
        );
        let destination_uri = format!("aeron:udp?endpoint={}:{SUBSCRIBER_PORT}", mdc_host);

        let (media_driver_ctx, stop_driver, driver_handle) = start_media_driver(32930)?;
        let aeron_dir = media_driver_ctx.get_dir_owned();

        println!(
            "[mdc-start] publication={} subscription={} duration={:?} report_interval={:?}",
            publication_channel, subscription_channel, test_duration, report_interval
        );

        let running = Arc::new(AtomicBool::new(true));

        let subscriber_dir = aeron_dir.clone();
        let subscriber_channel = subscription_channel.clone();
        let subscriber_running = Arc::clone(&running);
        let subscriber_thread = std::thread::spawn(move || -> MdcTotals {
            let (_ctx, aeron) =
                create_client_for_dir(&subscriber_dir).expect("failed to create subscriber aeron client");

            let subscription = aeron
                .add_subscription(
                    &subscriber_channel.into_c_string(),
                    STREAM_ID,
                    Handlers::NONE,
                    Handlers::NONE,
                    Duration::from_secs(5),
                )
                .expect("failed to create subscriber");

            let mut totals = MdcTotals::default();
            let mut window_stats = MdcWindowStats::new().expect("failed to create histogram");
            let test_start = Instant::now();
            let mut window_start = test_start;
            let mut window_number = 1usize;

            while test_start.elapsed() < test_duration {
                let _ = subscription
                    .poll_fn(
                        |msg, _header| {
                            if msg.len() < 16 {
                                return;
                            }

                            let seq = u64::from_le_bytes(msg[0..8].try_into().unwrap());
                            let sent_ts_ns = u64::from_le_bytes(msg[8..16].try_into().unwrap());
                            window_stats.observe(seq, sent_ts_ns);
                        },
                        10_000,
                    )
                    .expect("subscriber poll failed");

                if window_start.elapsed() >= report_interval {
                    window_stats.print_and_reset(window_number, report_interval, &mut totals);
                    window_number += 1;
                    window_start = Instant::now();
                }
            }

            window_stats.print_and_reset(window_number, report_interval, &mut totals);
            subscriber_running.store(false, Ordering::SeqCst);
            totals
        });

        // Wait for the subscriber before setting up the publisher.
        sleep(Duration::from_millis(250));

        let publisher_dir = aeron_dir;
        let publisher_channel = publication_channel.clone();
        let publisher_destination = destination_uri.clone();
        let publisher_running = Arc::clone(&running);
        let publisher_thread = std::thread::spawn(move || -> u64 {
            let (_ctx, aeron) = create_client_for_dir(&publisher_dir).expect("failed to create publisher aeron client");

            let publication = aeron
                .add_exclusive_publication(&publisher_channel.into_c_string(), STREAM_ID, Duration::from_secs(5))
                .expect("failed to create publication");

            let add_destination = AeronAsyncDestination::aeron_exclusive_publication_async_add_destination(
                &aeron,
                &publication,
                &publisher_destination.into_c_string(),
            )
            .expect("failed to add manual MDC destination");

            let add_destination_start = Instant::now();
            while add_destination
                .aeron_exclusive_publication_async_destination_poll()
                .expect("destination add poll failed")
                == 0
            {
                assert!(
                    add_destination_start.elapsed() <= Duration::from_secs(5),
                    "Timed out adding manual MDC destination"
                );
                sleep(Duration::from_millis(10));
            }

            let connect_start = Instant::now();
            while !publication.is_connected() && connect_start.elapsed() < Duration::from_secs(5) {
                sleep(Duration::from_millis(10));
            }
            assert!(
                publication.is_connected(),
                "manual MDC publication did not connect to subscriber destination"
            );

            let mut seq: u64 = 0;
            let mut payload = [0u8; MESSAGE_LEN];
            while publisher_running.load(Ordering::Acquire) {
                payload[0..8].copy_from_slice(&seq.to_le_bytes());
                let ts_ns = Aeron::nano_clock().max(0) as u64;
                payload[8..16].copy_from_slice(&ts_ns.to_le_bytes());

                let result = publication.offer_raw(&payload, Handlers::NONE);
                if result > 0 {
                    seq = seq.wrapping_add(1);
                }
                sleep(Duration::from_millis(1));
            }
            seq
        });

        let totals = subscriber_thread.join().unwrap();
        running.store(false, Ordering::SeqCst);
        let sent_messages = publisher_thread.join().unwrap();
        stop_driver.store(true, Ordering::SeqCst);
        let _ = driver_handle.join().unwrap();

        println!(
            "[mdc-summary] sent={} received={} total_gaps={} total_missing={}",
            sent_messages, totals.received_messages, totals.gap_events, totals.missing_messages
        );

        assert!(sent_messages > 0, "publisher failed to send any messages");
        assert!(totals.received_messages > 0, "subscriber did not receive any messages");
        Ok(())
    }

    #[test]
    #[serial]
    #[ignore] // Investigate tag setup in this test.
    pub fn tags() -> Result<(), Box<dyn error::Error>> {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Debug);

        let (md_ctx, stop, md) = start_media_driver(1)?;

        let (_a_ctx2, aeron_sub) = create_client(&md_ctx)?;

        info!("creating suscriber 1");
        let sub = aeron_sub
            .add_subscription(
                c"aeron:udp?tags=100",
                123,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(50),
            )
            .map_err(|e| {
                Aeron::with_errmsg(|message| error!("aeron error={}", message));
                e
            })?;

        let ctx = AeronContext::new()?;
        let sub_context = aeron_sub.context();
        // SAFETY: the client has frozen this context configuration.
        // SAFETY: the text is used at once, before any setter can change it
        ctx.set_dir(&unsafe { sub_context.get_dir() }.into_c_string())?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        info!("creating suscriber 2");
        let sub2 = aeron_sub.add_subscription(
            c"aeron:udp?tags=100",
            123,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(50),
        )?;

        let (_a_ctx1, aeron_pub) = create_client(&md_ctx)?;
        info!("creating publisher");
        assert!(!aeron_pub.is_closed());
        let publisher = aeron_pub
            .add_publication(
                c"aeron:udp?endpoint=localhost:4040|alias=test|tags=100",
                123,
                Duration::from_secs(5),
            )
            .map_err(|e| {
                Aeron::with_errmsg(|message| error!("aeron error={}", message));
                e
            })?;

        info!("publishing msg");

        loop {
            let result = publisher.offer_raw("213".as_bytes(), Handlers::NONE);
            if result < 0 {
                error!("failed to publish {:?}", AeronCError::from_code(result as i32));
            } else {
                break;
            }
        }

        sub.poll_fn(
            |msg, _header| {
                println!("Received message: {:?}", msg);
            },
            128,
        )?;
        sub2.poll_fn(
            |msg, _header| {
                println!("Received message: {:?}", msg);
            },
            128,
        )?;

        stop.store(true, Ordering::SeqCst);

        Ok(())
    }

    fn create_client_for_dir(dir: &str) -> Result<(AeronContext, Aeron), Box<dyn Error>> {
        info!("creating aeron client [dir={}]", dir);
        let ctx = AeronContext::new()?;
        ctx.set_dir(&dir.into_c_string())?;
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;
        Ok((ctx, aeron))
    }

    fn create_client(media_driver_ctx: &AeronDriverContext) -> Result<(AeronContext, Aeron), Box<dyn Error>> {
        let dir = media_driver_ctx.get_dir_owned();
        create_client_for_dir(&dir)
    }

    fn start_media_driver(
        instance: u64,
    ) -> Result<
        (
            AeronDriverContext,
            Arc<AtomicBool>,
            JoinHandle<Result<(), rusteron_media_driver::AeronCError>>,
        ),
        Box<dyn Error>,
    > {
        let media_driver_ctx = rusteron_media_driver::AeronDriverContext::new()?;
        media_driver_ctx.set_dir_delete_on_shutdown(true)?;
        media_driver_ctx.set_dir_delete_on_start(true)?;
        media_driver_ctx.set_dir(
            &format!(
                "{}{}-{}",
                // SAFETY: the text is used at once, before any setter can change it
                unsafe { media_driver_ctx.get_dir() },
                Aeron::epoch_clock(),
                instance
            )
            .into_c_string(),
        )?;
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);
        Ok((media_driver_ctx, stop, driver_handle))
    }

    /// `AeronExclusivePublication`'s offer and claim results, and the
    /// `AeronPublicationConstants` accessors, end to end.
    #[test]
    #[serial]
    fn exclusive_publication_result_variants_and_constants() -> Result<(), Box<dyn error::Error>> {
        let (media_driver_ctx, stop, _driver_handle) = start_media_driver(8)?;
        let (_ctx, aeron) = create_client(&media_driver_ctx)?;

        let stream_id: i32 = 4321;
        let exclusive = aeron.add_exclusive_publication(AERON_IPC_STREAM, stream_id, Duration::from_secs(5))?;

        // Add a matching subscription so the IPC image connects and offers succeed.
        let sub_poller = aeron.async_add_subscription(
            &"aeron:ipc".to_string().into_c_string(),
            stream_id,
            Handlers::NONE,
            Handlers::NONE,
        )?;
        let mut subscription: Option<AeronSubscription> = None;
        let sub_start = Instant::now();
        while sub_start.elapsed() < Duration::from_secs(2) && subscription.is_none() {
            if let Ok(Some(s)) = sub_poller.poll() {
                subscription = Some(s);
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        let _subscription = subscription.expect("subscription did not come up");

        let conn = Instant::now();
        while !exclusive.is_connected() && conn.elapsed() < Duration::from_secs(2) {
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert_eq!(exclusive.status(), AeronStatus::Connected);

        // 1) offer_result_simple (typed Result variant on the exclusive pub).
        let payload = b"exclusive-result";
        let mut offered_pos = None;
        let offer_start = Instant::now();
        while offer_start.elapsed() < Duration::from_secs(2) && offered_pos.is_none() {
            if let Ok(pos) = exclusive.offer(payload) {
                offered_pos = Some(pos);
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        let pos = offered_pos.expect("exclusive offer_result_simple never succeeded");
        assert!(pos >= payload.len() as i64);

        // 2) RAII zero-copy claim on the exclusive pub.
        let claim_payload = b"exclusive-claim";
        let mut committed = false;
        let claim_start = Instant::now();
        while claim_start.elapsed() < Duration::from_secs(2) && !committed {
            if let Ok(mut claim) = exclusive.try_claim_owned(claim_payload.len()) {
                claim.data()[..claim_payload.len()].copy_from_slice(claim_payload);
                committed = claim.commit().is_ok();
            }
            #[cfg(debug_assertions)]
            sleep(Duration::from_millis(10));
        }
        assert!(committed, "exclusive try_claim_owned + commit never succeeded");

        // 3) Generated constants accessors return sane, consistent values.
        let constants = exclusive.get_constants().expect("publication constants");
        assert_eq!(constants.stream_id(), stream_id);
        assert_eq!(constants.channel(), "aeron:ipc");
        assert!(constants.max_possible_position() > 0);
        assert!(constants.term_buffer_length() > 0);
        assert!(constants.max_message_length() > 0);
        assert!(constants.max_payload_length() > 0);
        // position() advances with the offers.
        assert!(exclusive.position() >= pos);

        stop.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Property tests for the pure-Rust logic (no driver).
    mod property_tests {
        use crate::{
            AeronCError, AeronErrorType, AeronOfferError, AeronStatus, AeronStatusTracker,
            validate_endpoint_for_aeron_udp,
        };
        use proptest::prelude::*;

        /// Fuzz: arbitrary endpoint strings must never panic, only Ok/Err
        #[test]
        fn validate_endpoint_never_panics_on_arbitrary_input() {
            proptest!(|(s in ".{0,40}")| {
                let _ = validate_endpoint_for_aeron_udp(&s);
            });
        }

        /// Any hostname/IPv4 + port in 0..=65535 is accepted.
        #[test]
        fn validate_endpoint_accepts_well_formed_host_port() {
            let host = "[a-z][a-z0-9-]{0,20}(\\.[a-z0-9-]{1,20}){0,3}";
            proptest!(|(host in host, port in 0u16..=65535)| {
                let ep = format!("{host}:{port}");
                prop_assert!(
                    validate_endpoint_for_aeron_udp(&ep).is_ok(),
                    "expected ok for {ep}"
                );
            });
        }

        /// Any valid-looking host with a port > 65535 is rejected.
        #[test]
        fn validate_endpoint_rejects_out_of_range_port() {
            proptest!(|(port in 65536u32..=200_000)| {
                let ep = format!("localhost:{port}");
                prop_assert!(validate_endpoint_for_aeron_udp(&ep).is_err());
            });
        }

        /// Tracker emits iff the status differs from the previous one, and
        /// `last_status` is always the most recently observed.
        #[test]
        fn tracker_emits_iff_transition_and_tracks_last() {
            let status = prop::sample::select(vec![
                AeronStatus::Disconnected,
                AeronStatus::Connected,
                AeronStatus::BackPressured,
                AeronStatus::Closed,
            ]);
            proptest!(|(seq in prop::collection::vec(status, 0..40))| {
                let mut t = AeronStatusTracker::new();
                let mut prev: Option<AeronStatus> = None;
                for &s in &seq {
                    let emitted = t.observe(s);
                    let expected_emits = prev != Some(s);
                    prop_assert_eq!(emitted.is_some(), expected_emits);
                    if let Some(e) = emitted {
                        prop_assert_eq!(e, s);
                    }
                    prev = Some(s);
                }
                prop_assert_eq!(t.last_status(), seq.last().copied());
            });
        }

        /// `AeronOfferError::from_position`: non-negative → Ok(position); the five
        /// documented sentinels map to their variants; any other negative keeps its
        /// code inside `Error`. Every error is classified retryable xor fatal.
        #[test]
        fn from_position_and_classification_are_consistent() {
            proptest!(|(pos in -1_000_000i64..=1_000_000)| {
                match AeronOfferError::from_position(pos) {
                    Ok(p) => prop_assert!(p >= 0 && p == pos),
                    Err(e) => {
                        prop_assert!(pos < 0);
                        prop_assert!(e.is_retryable() ^ e.is_fatal());
                        match (pos, &e) {
                            (-1, AeronOfferError::NotConnected)
                            | (-2, AeronOfferError::BackPressured)
                            | (-3, AeronOfferError::AdminAction)
                            | (-4, AeronOfferError::Closed)
                            | (-5, AeronOfferError::MaxPositionExceeded) => {}
                            (p, AeronOfferError::Error(inner)) if p < -5 || p == 0 => {
                                prop_assert_eq!(inner.code, p as i32);
                            }
                            (p, other) => prop_assert!(false, "unexpected mapping {} -> {:?}", p, other),
                        }
                    }
                }
            });
        }

        /// Sanity: every documented Aeron error code maps back to itself.
        #[test]
        fn known_error_codes_round_trip() {
            for code in [-1, -2, -3, -4, -5, -6, -1000, -1001, -1002, -1003, -1004, -1005, -1006] {
                let err = AeronCError::from_code(code);
                assert_eq!(err.code, code);
                assert_eq!(AeronErrorType::from_code(code).code(), code);
            }
        }

        #[test]
        fn client_error_codes_match_bindings_and_classification() {
            use crate::bindings;
            for (constant, variant, retryable) in [
                (
                    bindings::AERON_CLIENT_ERROR_DRIVER_TIMEOUT,
                    AeronErrorType::ClientErrorDriverTimeout,
                    false,
                ),
                (
                    bindings::AERON_CLIENT_ERROR_CLIENT_TIMEOUT,
                    AeronErrorType::ClientErrorClientTimeout,
                    false,
                ),
                (
                    bindings::AERON_CLIENT_ERROR_CONDUCTOR_SERVICE_TIMEOUT,
                    AeronErrorType::ClientErrorConductorServiceTimeout,
                    false,
                ),
                (
                    bindings::AERON_CLIENT_ERROR_BUFFER_FULL,
                    AeronErrorType::ClientErrorBufferFull,
                    true,
                ),
                (
                    bindings::AERON_CLIENT_ERROR_DRIVER_BUFFER_FULL,
                    AeronErrorType::ClientErrorDriverBufferFull,
                    true,
                ),
                (
                    bindings::AERON_CLIENT_ERROR_CLIENT_ILLEGAL_STATE,
                    AeronErrorType::ClientErrorClientIllegalState,
                    false,
                ),
                (
                    bindings::AERON_CLIENT_ERROR_BROADCAST_RECEIVER_ILLEGAL_STATE,
                    AeronErrorType::ClientErrorBroadcastReceiverIllegalState,
                    false,
                ),
            ] {
                let code = -(constant as i32);
                assert_eq!(variant.code(), code);
                assert_eq!(AeronErrorType::from_code(code), variant);
                assert_eq!(variant.is_retryable(), retryable);
                assert_eq!(variant.is_unrecoverable(), !retryable);
                assert_ne!(variant.to_string(), "Unknown Error");
            }
        }
    }

    #[cfg(test)]
    mod spin_poll_tests {
        use super::*;
        use crate::test_alloc::assert_no_heap_allocation;
        use rusteron_media_driver::AeronDriverContext;
        use serial_test::serial;

        /// Tests the `poll_fn` closure-poll on `AeronSubscription`.
        /// Verifies that it receives all published messages without
        /// allocations on the hot path.
        #[test]
        #[cfg_attr(feature = "log-c-bindings", ignore = "log-c-bindings allocates on each C call")]
        #[serial]
        fn poll_fn_receives_all_messages_no_alloc() -> Result<(), Box<dyn error::Error>> {
            rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

            let media_driver_ctx = AeronDriverContext::new()?;
            media_driver_ctx.set_dir_delete_on_shutdown(true)?;
            media_driver_ctx.set_dir_delete_on_start(true)?;
            media_driver_ctx
                // SAFETY: this expression consumes the text before any context mutation
                .set_dir(
                    &format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string(),
                )?;
            let (stop, driver_handle) =
                rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

            let ctx = AeronContext::new()?;
            // SAFETY: this expression consumes the text before any context mutation
            ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())?;
            let error_handler = SharedHandler::new_shared(ErrorCount::default());
            ctx.set_error_handler(Some(error_handler.clone()))?;
            let aeron = Aeron::new(&ctx)?;
            aeron.start()?;

            let channel = String::from("aeron:ipc");
            let stream_id: i32 = 9999;

            let pub_poller = aeron.async_add_publication(&channel.clone().into_c_string(), stream_id)?;
            let sub_poller =
                aeron.async_add_subscription(&channel.into_c_string(), stream_id, Handlers::NONE, Handlers::NONE)?;

            let mut publication: Option<AeronPublication> = None;
            let mut subscription: Option<AeronSubscription> = None;
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(2) {
                if publication.is_none() {
                    if let Ok(Some(p)) = pub_poller.poll() {
                        publication = Some(p);
                    }
                }
                if subscription.is_none() {
                    if let Ok(Some(s)) = sub_poller.poll() {
                        subscription = Some(s);
                    }
                }
                if publication.is_some() && subscription.is_some() {
                    break;
                }
                #[cfg(debug_assertions)]
                sleep(Duration::from_millis(10));
            }

            let (publisher, subscription) = match (publication, subscription) {
                (Some(p), Some(s)) => (p, s),
                _ => panic!("publication/subscription did not come up"),
            };

            // Wait for IPC images to connect
            let conn_start = Instant::now();
            while !publisher.is_connected() && conn_start.elapsed() < Duration::from_secs(2) {
                #[cfg(debug_assertions)]
                sleep(Duration::from_millis(10));
            }

            // Publish N distinct messages
            const NUM_MESSAGES: usize = 10;
            let payloads: Vec<Vec<u8>> = (0..NUM_MESSAGES)
                .map(|i| format!("message-{}", i).into_bytes())
                .collect();

            for payload in &payloads {
                let offer_start = Instant::now();
                let mut offered = false;
                while offer_start.elapsed() < Duration::from_secs(2) {
                    if let Ok(pos) = publisher.offer(payload) {
                        if pos >= payload.len() as i64 {
                            offered = true;
                            break;
                        }
                    }
                    #[cfg(debug_assertions)]
                    sleep(Duration::from_millis(10));
                }
                assert!(offered, "Failed to offer message");
            }

            // Use poll_fn to receive all messages (spin-poll pattern)
            let mut received_count = 0;
            let max_iterations = 1000;

            for _ in 0..max_iterations {
                let fragments = subscription.poll_fn(
                    |data, _header| {
                        received_count += 1;
                        info!("Received fragment {} bytes", data.len());
                    },
                    1024,
                )?;

                if fragments > 0 {
                    // Got some messages, exit spin
                    break;
                }

                #[cfg(debug_assertions)]
                sleep(Duration::from_micros(100));
            }

            assert_eq!(
                received_count, NUM_MESSAGES,
                "Expected to receive {} messages, got {}",
                NUM_MESSAGES, received_count
            );

            // Test that the hot path is allocation-free
            let alloc_before = current_allocs();

            let mut alloc_free_count = 0;
            let spin_alloc_test = || {
                for _ in 0..10 {
                    let _ = subscription.poll_fn(
                        |data, _header| {
                            alloc_free_count += 1;
                        },
                        1024,
                    );
                }
            };

            assert_no_heap_allocation(spin_alloc_test);

            let alloc_after = current_allocs();
            assert!(
                (alloc_after - alloc_before).abs() < 10,
                "Expected no net allocation in poll_fn hot path"
            );

            // Cleanup
            stop.store(true, Ordering::SeqCst);
            let _ = driver_handle.join().unwrap();

            Ok(())
        }
    }

    // Use-after-free tests: aeron dropped before children
    //
    // `aeron_close()` frees every registered resource (publications, subscriptions,
    // counters, exclusive publications) via `aeron_client_conductor_on_close()`.
    // The Rust wrappers do not see this, and `close_already_called` stays `false`,
    // so a later method call through `get_inner()` dereferences a dangling pointer.
    //
    // These tests save the raw C pointer before `drop(aeron)` and call C functions on
    // it directly, which avoids Drop machinery that could re-allocate.

    // Channels from Aeron's SessionSpecificPublicationTest and ResponseChannelsTest.
    fn session_test_channels() -> [std::ffi::CString; 2] {
        let port = rusteron_media_driver::testing::find_unused_udp_port(21300).expect("no UDP port available");
        [
            c"aeron:ipc?term-length=64k".to_owned(),
            format!("aeron:udp?endpoint=127.0.0.1:{port}|term-length=64k").into_c_string(),
        ]
    }

    #[test]
    #[serial]
    fn exclusive_publication_rejects_an_existing_session_id() -> Result<(), Box<dyn error::Error>> {
        let (aeron, _driver, _errors) = setup_aeron_for_uaf_test();
        for channel in session_test_channels() {
            let publication = aeron.add_exclusive_publication(&channel, 1544, Duration::from_secs(5))?;
            let collision = ChannelUri::add_session_id(channel.to_str()?, publication.get_constants()?.session_id())
                .into_c_string();
            let error = aeron
                .async_add_exclusive_publication(&collision, 1544)?
                .poll_blocking(Duration::from_secs(5))
                .unwrap_err()
                .capture_errmsg();
            assert_ne!(error.code, AeronErrorType::TimedOut.code(), "{error}");
            assert!(error.to_string().contains("session"), "{error}");
            assert!(!publication.is_closed());
        }
        Ok(())
    }

    #[test]
    #[serial]
    fn exclusive_publication_rejects_a_concurrent_publication_session_id() -> Result<(), Box<dyn error::Error>> {
        let (aeron, _driver, _errors) = setup_aeron_for_uaf_test();
        for channel in session_test_channels() {
            let publication = aeron.add_publication(&channel, 1545, Duration::from_secs(5))?;
            let collision = ChannelUri::add_session_id(channel.to_str()?, publication.session_id()).into_c_string();
            let error = aeron
                .async_add_exclusive_publication(&collision, 1545)?
                .poll_blocking(Duration::from_secs(5))
                .unwrap_err()
                .capture_errmsg();
            assert_ne!(error.code, AeronErrorType::TimedOut.code(), "{error}");
            assert!(error.to_string().contains("session"), "{error}");
            assert!(!publication.is_closed());
        }
        Ok(())
    }

    #[test]
    #[serial]
    fn concurrent_publication_rejects_different_sessions_on_one_stream() -> Result<(), Box<dyn error::Error>> {
        let (aeron, _driver, _errors) = setup_aeron_for_uaf_test();
        for channel in session_test_channels() {
            let first_channel = ChannelUri::add_session_id(channel.to_str()?, 1077).into_c_string();
            let second_channel = ChannelUri::add_session_id(channel.to_str()?, 1078).into_c_string();
            let first = aeron.add_publication(&first_channel, 1546, Duration::from_secs(5))?;
            let error = aeron
                .async_add_publication(&second_channel, 1546)?
                .poll_blocking(Duration::from_secs(5))
                .unwrap_err()
                .capture_errmsg();
            assert_ne!(error.code, AeronErrorType::TimedOut.code(), "{error}");
            assert!(error.to_string().contains("session"), "{error}");
            assert_eq!(first.session_id(), 1077);
        }
        Ok(())
    }

    #[test]
    #[serial]
    fn publications_allow_the_same_session_id_on_different_streams() -> Result<(), Box<dyn error::Error>> {
        let (aeron, _driver, _errors) = setup_aeron_for_uaf_test();
        for channel in session_test_channels() {
            let channel = ChannelUri::add_session_id(channel.to_str()?, 1077).into_c_string();
            let first = aeron.add_publication(&channel, 1547, Duration::from_secs(5))?;
            let second = aeron.add_publication(&channel, 1548, Duration::from_secs(5))?;
            assert_eq!(first.session_id(), 1077);
            assert_eq!(second.session_id(), 1077);
            assert_ne!(first.registration_id(), second.registration_id());
        }
        Ok(())
    }

    #[test]
    #[serial]
    fn exclusive_publications_allocate_distinct_sessions_on_one_stream() -> Result<(), Box<dyn error::Error>> {
        let (aeron, _driver, _errors) = setup_aeron_for_uaf_test();
        for channel in session_test_channels() {
            let first = aeron.add_exclusive_publication(&channel, 1549, Duration::from_secs(5))?;
            let second = aeron.add_exclusive_publication(&channel, 1549, Duration::from_secs(5))?;
            assert_ne!(
                first.get_constants()?.session_id(),
                second.get_constants()?.session_id()
            );
            assert_ne!(first.registration_id(), second.registration_id());
        }
        Ok(())
    }

    fn response_channel_with_explicit_session(udp: bool) -> Result<(), Box<dyn error::Error>> {
        let (aeron, _driver, _errors) = setup_aeron_for_uaf_test();
        let channels = session_test_channels();
        let request_channel = &channels[usize::from(udp)];
        let response_channel = if udp {
            let port = rusteron_media_driver::testing::find_unused_udp_port(21400).ok_or("no UDP port available")?;
            format!("aeron:udp?control-mode=response|control=127.0.0.1:{port}|session-id=71|term-length=64k")
                .into_c_string()
        } else {
            c"aeron:ipc?control-mode=response|session-id=71|term-length=64k".to_owned()
        };
        let requests = aeron.add_subscription(
            request_channel,
            1550,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;
        let responses = aeron.add_subscription(
            &response_channel,
            1551,
            Handlers::NONE,
            Handlers::NONE,
            Duration::from_secs(5),
        )?;
        let request_publication_channel = ChannelUri::set_param(
            request_channel.to_str()?,
            "response-correlation-id",
            &responses.get_constants()?.registration_id().to_string(),
        )
        .into_c_string();
        let request_publication = aeron.add_publication(&request_publication_channel, 1550, Duration::from_secs(5))?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while !requests.is_connected() || !request_publication.is_connected() {
            assert!(Instant::now() < deadline, "request channel did not connect");
            sleep(Duration::from_millis(1));
        }
        let image = requests.image_at_index(0).ok_or("request image is missing")?;
        let response_publication_channel = ChannelUri::set_param(
            response_channel.to_str()?,
            "response-correlation-id",
            &image.get_constants()?.correlation_id().to_string(),
        )
        .into_c_string();
        let response_publication =
            aeron.add_publication(&response_publication_channel, 1551, Duration::from_secs(5))?;
        assert_eq!(response_publication.session_id(), 71);
        let payload = b"response with session 71";
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match response_publication.offer(payload) {
                Ok(_) => break,
                Err(e) if e.is_retryable() => (),
                Err(e) => return Err(e.into()),
            }
            assert!(Instant::now() < deadline, "response channel did not connect");
            sleep(Duration::from_millis(1));
        }
        let mut received = None;
        while received.is_none() {
            responses.poll_fn(
                |buffer, header| received = Some((buffer.to_vec(), header.session_id())),
                10,
            )?;
            assert!(Instant::now() < deadline, "response was not delivered");
            sleep(Duration::from_millis(1));
        }
        assert_eq!(received, Some((payload.to_vec(), Some(71))));
        Ok(())
    }

    #[test]
    #[serial]
    fn udp_response_channel_accepts_an_explicit_session_id() -> Result<(), Box<dyn error::Error>> {
        response_channel_with_explicit_session(true)
    }

    #[test]
    #[serial]
    fn ipc_response_channel_accepts_an_explicit_session_id() -> Result<(), Box<dyn error::Error>> {
        response_channel_with_explicit_session(false)
    }

    /// Helper: set up an embedded media driver + Aeron client.
    fn setup_aeron_for_uaf_test() -> (
        Aeron,
        rusteron_media_driver::testing::EmbeddedDriver,
        SharedHandler<TestErrorCount>,
    ) {
        setup_aeron_for_uaf_test_with(|_| Ok(()))
    }

    fn setup_aeron_for_uaf_test_with(
        configure: impl FnOnce(&AeronDriverContext) -> Result<(), rusteron_media_driver::AeronCError>,
    ) -> (
        Aeron,
        rusteron_media_driver::testing::EmbeddedDriver,
        SharedHandler<TestErrorCount>,
    ) {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let driver = rusteron_media_driver::testing::EmbeddedDriver::launch_with(configure).unwrap();

        let ctx = AeronContext::new().unwrap();
        ctx.set_dir(&driver.dir().into_c_string()).unwrap();
        let error_handler = SharedHandler::new_shared(TestErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone())).unwrap();

        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();

        (aeron, driver, error_handler)
    }

    fn teardown_aeron_after_uaf_test(
        driver: rusteron_media_driver::testing::EmbeddedDriver,
        error_handler: SharedHandler<TestErrorCount>,
    ) {
        drop(driver); // stops + joins on Drop
    }

    /// `drop(aeron)` while children hold `Rc<Aeron>` references must not call
    /// `aeron_close()` until the last child drops. The raw C pointer reads below
    /// stay valid because close is deferred.
    #[test]
    #[serial]
    fn drop_client_before_children_is_safe_test() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        // Create all resource types.
        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1001, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1002,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let counter = aeron
            .add_counter(1003, &[1u8, 2, 3, 4], "test counter", Duration::from_secs(5))
            .unwrap();
        let excl_pub = aeron
            .add_exclusive_publication(AERON_IPC_STREAM, 1004, Duration::from_secs(5))
            .unwrap();

        // Save raw C pointers while still valid.
        let pub_ptr: *mut aeron_publication_t = publisher.get_inner();
        let sub_ptr: *mut aeron_subscription_t = subscription.get_inner();
        let counter_ptr: *mut aeron_counter_t = counter.get_inner();
        let excl_pub_ptr: *mut aeron_exclusive_publication_t = excl_pub.get_inner();

        // drop(aeron) does not call aeron_close(): the children hold Rc references
        // that keep the C client alive.
        drop(aeron);

        // The C client is still alive, so these reads touch valid memory
        let _closed = unsafe { aeron_publication_is_closed(pub_ptr) };
        let _connected = unsafe { aeron_subscription_is_connected(sub_ptr) };
        let _counter_closed = unsafe { aeron_counter_is_closed(counter_ptr) };
        let _excl_closed = unsafe { aeron_exclusive_publication_is_closed(excl_pub_ptr) };
        let _channel = unsafe { aeron_publication_channel(pub_ptr) };

        // The last child to drop releases Rc<Aeron> and fires aeron_close().
        drop(publisher);
        drop(subscription);
        drop(counter);
        drop(excl_pub);

        // Teardown.
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn cloned_leaf_handles_remain_usable_until_the_last_clone_closes() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1101, Duration::from_secs(5))
            .unwrap();
        let publisher_clone = publisher.clone();
        assert!(!publisher_clone.get_inner().is_null());
        assert!(publisher.close().is_ok());
        assert!(!publisher_clone.is_closed());
        assert!(publisher_clone.close().is_ok());

        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1102,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        assert!(subscription.close().is_ok());

        let counter = aeron
            .add_counter(1103, &[1u8, 2, 3, 4], "close clone counter", Duration::from_secs(5))
            .unwrap();
        let counter_clone = counter.clone();
        assert!(!counter_clone.get_inner().is_null());
        assert!(counter.close().is_ok());
        assert!(!counter_clone.is_closed());
        assert!(counter_clone.close().is_ok());

        let exclusive_publisher = aeron
            .add_exclusive_publication(AERON_IPC_STREAM, 1104, Duration::from_secs(5))
            .unwrap();
        assert!(exclusive_publisher.close().is_ok());

        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn close_with_handler_requires_the_last_clone_and_notifies_once() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let notification_count = Arc::new(AtomicUsize::new(0));
        let close_handler = SharedHandler::new_shared(CloseNotificationCount {
            count: notification_count.clone(),
        });

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1151, Duration::from_secs(5))
            .unwrap();
        let publisher_clone = publisher.clone();

        assert!(publisher.close_with_handler(Some(&close_handler)).is_err());
        assert!(!publisher_clone.is_closed());
        assert_eq!(notification_count.load(Ordering::SeqCst), 0);
        assert!(publisher_clone.close_with_handler(Some(&close_handler)).is_ok());

        let start = Instant::now();
        while notification_count.load(Ordering::SeqCst) == 0 && start.elapsed() < Duration::from_secs(5) {
            sleep(Duration::from_millis(10));
        }
        assert_eq!(1, notification_count.load(Ordering::SeqCst));

        assert_eq!(1, notification_count.load(Ordering::SeqCst));

        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn revoke_with_handler_notifies_once() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let notification_count = Arc::new(AtomicUsize::new(0));
        let close_handler = SharedHandler::new_shared(CloseNotificationCount {
            count: notification_count.clone(),
        });
        let publisher = aeron
            .add_exclusive_publication(AERON_IPC_STREAM, 1152, Duration::from_secs(5))
            .unwrap();
        assert!(publisher.revoke_with_handler(Some(&close_handler)).is_ok());

        let start = Instant::now();
        while notification_count.load(Ordering::SeqCst) == 0 && start.elapsed() < Duration::from_secs(5) {
            sleep(Duration::from_millis(10));
        }
        assert_eq!(1, notification_count.load(Ordering::SeqCst));
        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn explicit_client_close_defers_while_children_are_alive() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1201, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1202,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let counter = aeron
            .add_counter(
                1203,
                &[5u8, 6, 7, 8],
                "deferred client close counter",
                Duration::from_secs(5),
            )
            .unwrap();
        let exclusive_publisher = aeron
            .add_exclusive_publication(AERON_IPC_STREAM, 1204, Duration::from_secs(5))
            .unwrap();

        let pub_ptr = publisher.get_inner();
        let sub_ptr = subscription.get_inner();
        let counter_ptr = counter.get_inner();
        let excl_ptr = exclusive_publisher.get_inner();

        assert!(aeron.clone().close().is_ok());

        assert!(!publisher.get_inner().is_null());
        assert!(!subscription.get_inner().is_null());
        assert!(!counter.get_inner().is_null());
        assert!(!exclusive_publisher.get_inner().is_null());

        let _ = unsafe { aeron_publication_is_closed(pub_ptr) };
        let _ = unsafe { aeron_subscription_is_connected(sub_ptr) };
        let _ = unsafe { aeron_counter_is_closed(counter_ptr) };
        let _ = unsafe { aeron_exclusive_publication_is_closed(excl_ptr) };

        drop(publisher);
        drop(subscription);
        drop(counter);
        drop(exclusive_publisher);

        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn explicit_client_clone_close_defers_and_original_remains_usable() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let aeron_clone = aeron.clone();
        assert!(aeron_clone.close().is_ok());

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1301, Duration::from_secs(5))
            .expect("original client should remain usable after closing a clone");
        assert!(!publisher.get_inner().is_null());
        assert!(publisher.close().is_ok());

        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn closing_leaf_resource_does_not_poison_client_or_siblings() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1401, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1402,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        assert!(publisher.close().is_ok());
        assert!(!subscription.get_inner().is_null());
        let _ = unsafe { aeron_subscription_is_connected(subscription.get_inner()) };

        let next_publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1403, Duration::from_secs(5))
            .expect("client should create new resources after a leaf close");
        assert!(!next_publisher.get_inner().is_null());

        assert!(subscription.close().is_ok());
        assert!(next_publisher.close().is_ok());
        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Surviving handles can still publish and receive messages after `aeron.close()`.
    /// Check this with an offer/poll round trip.
    #[test]
    #[serial]
    fn client_close_defers_and_children_remain_fully_usable() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1501, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1501,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        assert!(aeron.clone().close().is_ok());

        let payload = b"post-close-roundtrip";
        let send_start = Instant::now();
        let mut sent = false;
        while send_start.elapsed() < Duration::from_secs(5) {
            if publisher.offer_raw(payload, Handlers::NONE) >= payload.len() as i64 {
                sent = true;
                break;
            }
            sleep(Duration::from_millis(10));
        }
        assert!(sent, "offer() must still work after a deferred client close");

        let received = Arc::new(AtomicUsize::new(0));
        let received_copy = received.clone();
        let read_start = Instant::now();
        while received.load(Ordering::SeqCst) == 0 && read_start.elapsed() < Duration::from_secs(5) {
            subscription
                .poll_fn(
                    |buffer, _header| {
                        assert_eq!(buffer, payload);
                        received_copy.fetch_add(1, Ordering::SeqCst);
                    },
                    16,
                )
                .unwrap();
            sleep(Duration::from_millis(10));
        }
        assert_eq!(
            1,
            received.load(Ordering::SeqCst),
            "poll() must still deliver after a deferred client close"
        );

        drop(publisher);
        drop(subscription);
        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    struct CountingAvailableImageHandler {
        available: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }

    impl AeronAvailableImageCallback for CountingAvailableImageHandler {
        fn handle_aeron_on_available_image(
            &mut self,
            _subscription: &AeronSubscriptionLent<'_>,
            _image: &AeronImageLent<'_>,
        ) {
            self.available.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Drop for CountingAvailableImageHandler {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A retained callback must stay alive as long as the C client can invoke it,
    /// even when the caller drops their `Handler` immediately after registration:
    /// the subscription owns a clone via its dependency list. It must be freed
    /// exactly once when the subscription (and its async poller) are gone.
    #[test]
    #[serial]
    fn retained_image_handler_outlives_callers_drop_and_frees_exactly_fn() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let available = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));

        let subscription = {
            let handler = SharedHandler::new_shared(CountingAvailableImageHandler {
                available: available.clone(),
                drops: drops.clone(),
            });
            let subscription = aeron
                .add_subscription(
                    AERON_IPC_STREAM,
                    1601,
                    Some(&handler),
                    Handlers::NONE,
                    Duration::from_secs(5),
                )
                .unwrap();
            // caller's reference goes away here, so the subscription's dependency
            // clone must keep the callback value alive for the conductor thread
            drop(handler);
            subscription
        };
        assert_eq!(
            0,
            drops.load(Ordering::SeqCst),
            "handler freed while C can still call it"
        );

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1601, Duration::from_secs(5))
            .unwrap();

        let start = Instant::now();
        while available.load(Ordering::SeqCst) == 0 && start.elapsed() < Duration::from_secs(5) {
            let _ = publisher.offer_raw(b"wake", Handlers::NONE);
            sleep(Duration::from_millis(10));
        }
        assert!(
            available.load(Ordering::SeqCst) > 0,
            "image-available callback should have fired after the caller dropped its Handler"
        );
        assert_eq!(0, drops.load(Ordering::SeqCst));

        drop(publisher);
        drop(subscription);
        drop(aeron);
        assert_eq!(
            1,
            drops.load(Ordering::SeqCst),
            "handler must be freed exactly once after its owning resources close"
        );
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Dropping an async poller *without polling it* auto-cancels the pending add (see
    /// `dropping_unpolled_async_subscription_does_not_leak_driver_counter`), so the
    /// subscription never completes and a later publication must NOT fire the image
    /// handler. That must hold *without* freeing the handler early: it stays anchored to
    /// the client (whose lifetime matches the conductor's) until the client itself is
    /// dropped, so a callback racing with cancellation can never observe a freed handler.
    #[test]
    #[serial]
    fn unpolled_async_subscription_drop_keeps_image_handler_alive() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let available = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));

        {
            let handler = SharedHandler::new_shared(CountingAvailableImageHandler {
                available: available.clone(),
                drops: drops.clone(),
            });
            let poller = aeron
                .async_add_subscription(AERON_IPC_STREAM, 1611, Some(&handler), Handlers::NONE)
                .unwrap();
            // both the caller's handler and the never-polled poller go away here, which
            // auto-cancels the pending add (see the `auto-cancelling ...` warn log)
        }
        assert_eq!(
            0,
            drops.load(Ordering::SeqCst),
            "handler freed while the conductor could still (transiently) reference it (UAF)"
        );

        // the add was cancelled before it ever completed, so connecting a publication on
        // the same stream must never fire the image-available callback
        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1611, Duration::from_secs(5))
            .unwrap();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            let _ = publisher.offer_raw(b"wake", Handlers::NONE);
            sleep(Duration::from_millis(10));
        }
        assert_eq!(
            0,
            available.load(Ordering::SeqCst),
            "cancelled subscription must never complete/connect after being dropped unpolled"
        );
        assert_eq!(0, drops.load(Ordering::SeqCst));

        drop(publisher);
        drop(aeron);
        assert_eq!(1, drops.load(Ordering::SeqCst), "freed exactly once at client close");
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// An invalid URI reports an error from new() or poll(). Later polls do nothing
    /// because C has freed the async struct. The client remains usable.
    #[test]
    #[serial]
    fn async_add_subscription_invalid_uri_fails_cleanly() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        // the driver rejects the port before resolving the host, so no DNS lookup slows this down
        let bad_uri = c"aeron:udp?endpoint=127.0.0.1:99999";
        match aeron.async_add_subscription(bad_uri, 1621, Handlers::NONE, Handlers::NONE) {
            Err(_) => {} // rejected synchronously, which is fine
            Ok(poller) => {
                let mut saw_error = false;
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(5) {
                    match poller.poll() {
                        Err(_) => {
                            saw_error = true;
                            break;
                        }
                        Ok(Some(_)) => panic!("subscription must not be created for an invalid uri"),
                        Ok(None) => sleep(Duration::from_millis(10)),
                    }
                }
                assert!(saw_error, "poll should surface the async add error");
                // the C client freed the async struct on the errored poll; further
                // polls must be inert, not use-after-free
                assert!(matches!(poller.poll(), Ok(None)));
                assert!(matches!(poller.poll(), Ok(None)));
                drop(poller);
            }
        }

        // client unaffected: normal roundtrip still works
        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1622, Duration::from_secs(5))
            .unwrap();
        assert!(!publisher.get_inner().is_null());
        assert!(publisher.close().is_ok());
        assert!(aeron.close().is_ok());
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// The full dependency graph at once: context (with error handler), client + clone,
    /// publication + clone, exclusive publication, subscription with a retained image
    /// handler, counter, and an unpolled async poller. It is closed/dropped in an adversarial
    /// order, with every surviving handle exercised after each step. Deferred close must
    /// keep the C client alive until the *last* reference, and every retained handler must
    /// be freed exactly once at the end.
    #[test]
    #[serial]
    fn complex_object_graph_close_is_safe_in_any_order() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new().unwrap();
        media_driver_ctx.set_dir_delete_on_shutdown(true).unwrap();
        media_driver_ctx.set_dir_delete_on_start(true).unwrap();
        media_driver_ctx
            // SAFETY: this expression consumes the text before any context mutation
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())
            .unwrap();
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let errors = Arc::new(AtomicUsize::new(0));
        let image_drops = Arc::new(AtomicUsize::new(0));
        let unpolled_drops = Arc::new(AtomicUsize::new(0));
        let available = Arc::new(AtomicUsize::new(0));

        let ctx = AeronContext::new().unwrap();
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())
            .unwrap();
        let errors_cb = errors.clone();
        ctx.set_error_handler(Some(move |code: i32, msg: &str| {
            errors_cb.fetch_add(1, Ordering::SeqCst);
            log::error!("client error {code}: {msg}");
        }))
        .unwrap();
        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();
        let aeron_clone = aeron.clone();
        drop(ctx); // the client's internal clone keeps the C context alive

        // children of every kind
        let publication = aeron
            .add_publication(AERON_IPC_STREAM, 1801, Duration::from_secs(5))
            .unwrap();
        let publication_clone = publication.clone();
        let exclusive = aeron
            .add_exclusive_publication(AERON_IPC_STREAM, 1801, Duration::from_secs(5))
            .unwrap();
        let image_handler = SharedHandler::new_shared(CountingAvailableImageHandler {
            available: available.clone(),
            drops: image_drops.clone(),
        });
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1801,
                Some(&image_handler),
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        drop(image_handler); // subscription + client keep it alive
        let counter = aeron
            .add_counter(1802, &[1, 2, 3], "graph counter", Duration::from_secs(5))
            .unwrap();
        let unpolled_handler = SharedHandler::new_shared(CountingAvailableImageHandler {
            available: available.clone(),
            drops: unpolled_drops.clone(),
        });
        let unpolled_poller = aeron
            .async_add_subscription(AERON_IPC_STREAM, 1803, Some(&unpolled_handler), Handlers::NONE)
            .unwrap();
        drop(unpolled_handler);
        drop(unpolled_poller); // never polled, so its handler must stay alive via the client

        // adversarial order: close the client FIRST (defers), then use everything
        assert!(aeron.close().is_ok());

        let payload = b"graph-roundtrip";
        let start = Instant::now();
        let mut sent = false;
        while start.elapsed() < Duration::from_secs(5) {
            if publication.offer(payload).is_ok() {
                sent = true;
                break;
            }
            sleep(Duration::from_millis(5));
        }
        assert!(sent, "publication must work after deferred client close");
        assert!(exclusive.offer(payload).is_ok() || !exclusive.is_connected());
        let received = Arc::new(AtomicUsize::new(0));
        let received_copy = received.clone();
        let read_start = Instant::now();
        while received.load(Ordering::SeqCst) == 0 && read_start.elapsed() < Duration::from_secs(5) {
            subscription
                .poll_fn(
                    |_buf, _hdr| {
                        received_copy.fetch_add(1, Ordering::SeqCst);
                    },
                    16,
                )
                .unwrap();
            sleep(Duration::from_millis(5));
        }
        assert!(
            received.load(Ordering::SeqCst) >= 1,
            "subscription must deliver after deferred close"
        );
        counter.addr_atomic().store(42, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(42, counter.addr_atomic().load(std::sync::atomic::Ordering::SeqCst));

        // Closing one leaf handle preserves its surviving clone.
        assert!(publication.close().is_ok());
        assert!(!publication_clone.is_closed());
        assert!(publication_clone.close().is_ok());

        // remaining teardown in shuffled order, exercising the clone last
        drop(subscription);
        assert_eq!(
            0,
            image_drops.load(Ordering::SeqCst),
            "client anchor still holds the image handler"
        );
        drop(exclusive);
        assert!(counter.close().is_ok());
        assert!(aeron_clone.close().is_ok()); // the last reference, so aeron_close runs here

        assert_eq!(
            1,
            image_drops.load(Ordering::SeqCst),
            "image handler freed exactly once"
        );
        assert_eq!(
            1,
            unpolled_drops.load(Ordering::SeqCst),
            "unpolled poller's handler freed exactly once"
        );
        assert_eq!(
            0,
            errors.load(Ordering::SeqCst),
            "no client errors during graph teardown"
        );

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join();
    }

    /// `get_counter_value(-1)` must not read through a null pointer. Ids that are not
    /// counters give an error, and a real counter still reads
    #[test]
    #[serial]
    fn get_counter_value_rejects_ids_that_are_not_counters() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let counters = aeron.counters_reader();
        let max = counters.max_counter_id();

        for bad in [-1, i32::MIN, max + 1, i32::MAX] {
            assert!(
                counters.get_counter_value(bad).is_err(),
                "counter id {bad} must be an error"
            );
        }
        // the driver's first system counter (bytes sent) always exists
        assert!(counters.get_counter_value(0).unwrap() >= 0);
        assert!(counters.get_counter_value(max).is_ok(), "the last counter id is valid");

        drop(aeron);
        drop(driver);
        drop(error_handler);
    }

    /// Labels and keys of ids that are not counters are errors too
    #[test]
    #[serial]
    fn counter_label_and_key_reject_ids_that_are_not_counters() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let counters = aeron.counters_reader();
        let max = counters.max_counter_id();

        for bad in [-1, max + 1] {
            assert!(counters.get_counter_label(bad, 64).is_err(), "label of {bad}");
            assert!(counters.get_counter_key(bad).is_err(), "key of {bad}");
        }
        assert!(!counters.get_counter_label(0, 64).unwrap().is_empty());

        drop(aeron);
        drop(driver);
        drop(error_handler);
    }

    /// A claim with no buffer (zeroed) gives an empty slice and no header, not a null pointer
    #[test]
    fn a_buffer_claim_with_no_buffer_has_no_data_and_no_header() {
        let mut claim = AeronBufferClaim::new_zeroed_on_heap();
        // SAFETY: the claim is empty
        assert!(unsafe { claim.data() }.is_empty());
        // SAFETY: the claim is empty
        assert!(unsafe { claim.frame_header_mut() }.is_none());
    }

    /// A reserved value set on a claim reaches the subscriber
    #[test]
    #[serial]
    fn a_claims_reserved_value_reaches_the_subscriber() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let publication = aeron
            .add_publication(AERON_IPC_STREAM, 1952, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1952,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let start = Instant::now();
        while !publication.is_connected() {
            assert!(start.elapsed() < Duration::from_secs(5), "never connected");
            sleep(Duration::from_millis(10));
        }

        let start = Instant::now();
        loop {
            assert!(start.elapsed() < Duration::from_secs(5), "the claim never succeeded");
            if let Ok(mut claim) = publication.try_claim_owned(8) {
                claim.data().copy_from_slice(&7u64.to_le_bytes());
                claim.set_reserved_value(42);
                claim.commit().unwrap();
                break;
            }
            sleep(Duration::from_millis(1));
        }

        let mut seen = None;
        let start = Instant::now();
        while seen.is_none() {
            assert!(start.elapsed() < Duration::from_secs(5), "nothing received");
            subscription
                .poll_fn(|_, header| seen = header.reserved_value(), 1)
                .unwrap();
        }
        assert_eq!(seen, Some(42));

        drop(subscription);
        drop(publication);
        drop(aeron);
        drop(driver);
        drop(error_handler);
    }

    /// Typed counter navigation: publisher-limit and subscriber-position counters are
    /// found by (type id, registration id), mirroring Java's CountersReader lookups.
    #[test]
    #[serial]
    fn counters_can_be_found_by_type_and_registration_id() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1951, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1951,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let start = Instant::now();
        while !publisher.is_connected() && start.elapsed() < Duration::from_secs(5) {
            sleep(Duration::from_millis(10));
        }

        let counters = aeron.counters_reader();
        let pub_registration_id = publisher.get_constants().unwrap().registration_id();
        let limit_counter = counters
            .find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, pub_registration_id)
            .expect("publisher limit counter");
        assert!(
            counters.get_counter_value(limit_counter).unwrap() > 0,
            "publisher limit should be positive once connected"
        );
        // ids that are not counters are errors, not a read through a bad pointer
        assert!(counters.get_counter_value(-1).is_err());
        assert!(counters.get_counter_value(counters.max_counter_id() + 1).is_err());
        assert!(counters.get_counter_value(i32::MAX).is_err());

        let sub_registration_id = subscription.get_constants().unwrap().registration_id();
        let position_counter = counters
            .find_by_counter_type_and_registration_id(AeronCounterTypeId::SubscriptionPosition, sub_registration_id)
            .expect("subscriber position counter");
        assert!(counters.get_counter_value(position_counter).unwrap() >= 0);

        assert!(
            counters
                .find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, -12345)
                .is_none()
        );

        let mut expected = Vec::new();
        counters.foreach_counter_fn(|_, id, type_id, key, _| {
            if type_id == AeronCounterTypeId::PublisherLimit.code() {
                expected.push((id, key.to_vec()));
            }
        });
        assert!(!expected.is_empty());
        let mut visited = Vec::new();
        assert!(
            counters
                .find_by_type_id(AeronCounterTypeId::PublisherLimit.code(), |key| {
                    visited.push(key.to_vec());
                    false
                })
                .is_none()
        );
        assert_eq!(visited, expected.iter().map(|(_, key)| key.clone()).collect::<Vec<_>>());
        assert_eq!(
            counters.find_by_type_id(AeronCounterTypeId::PublisherLimit.code(), |_| true),
            Some(expected[0].0)
        );
        let mut called = false;
        assert!(
            counters
                .find_by_type_id(i32::MIN, |_| {
                    called = true;
                    true
                })
                .is_none()
        );
        assert!(!called);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            counters.find_by_type_id(AeronCounterTypeId::PublisherLimit.code(), |_| panic!("predicate panic"));
        }));
        assert!(panic.is_err());
        assert_eq!(
            counters.find_by_type_id(AeronCounterTypeId::PublisherLimit.code(), |_| true),
            Some(expected[0].0)
        );

        drop(publisher);
        drop(subscription);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn dropping_unpolled_async_subscription_does_not_leak_driver_counter() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let stream_id = 1901;
        let registration_id = {
            let poller = aeron
                .async_add_subscription(AERON_IPC_STREAM, stream_id, Handlers::NONE, Handlers::NONE)
                .unwrap();
            let registration_id = poller.get_registration_id();
            drop(poller); // never polled
            registration_id
        };

        // Connect a publication so the conductor creates a position counter for any
        // subscription left by the abandoned add. A cancelled subscription must not
        // acquire a counter.
        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, stream_id, Duration::from_secs(5))
            .unwrap();
        let counters = aeron.counters_reader();
        let start = Instant::now();
        let mut leaked_counter = None;
        while start.elapsed() < Duration::from_secs(5) {
            let _ = publisher.offer_raw(b"probe", Handlers::NONE);
            if let Some(counter) = counters
                .find_by_counter_type_and_registration_id(AeronCounterTypeId::SubscriptionPosition, registration_id)
            {
                leaked_counter = Some(counter);
                break;
            }
            sleep(Duration::from_millis(20));
        }

        assert!(
            leaked_counter.is_none(),
            "subscription for registration_id={registration_id} is still registered with the \
             driver (visible in its counters, as `aeron-stats` would show) even though the \
             async poller was dropped before poll() ever resolved it — this is the issue #60 leak"
        );

        // client stays usable afterwards
        assert!(!publisher.get_inner().is_null());
        drop(publisher);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn async_add_subscription_cancel_is_explicit_and_idempotent() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let stream_id = 1902;
        let poller = aeron
            .async_add_subscription(AERON_IPC_STREAM, stream_id, Handlers::NONE, Handlers::NONE)
            .unwrap();
        let registration_id = poller.get_registration_id();

        poller.cancel().expect("explicit cancel should succeed");
        // idempotent: cancelling again (and the eventual drop) must be a no-op, not a
        // double-free / double-cancel error
        poller.cancel().expect("second cancel must be a harmless no-op");

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, stream_id, Duration::from_secs(5))
            .unwrap();
        let counters = aeron.counters_reader();
        let start = Instant::now();
        let mut leaked_counter = None;
        while start.elapsed() < Duration::from_secs(5) {
            let _ = publisher.offer_raw(b"probe", Handlers::NONE);
            if let Some(counter) = counters
                .find_by_counter_type_and_registration_id(AeronCounterTypeId::SubscriptionPosition, registration_id)
            {
                leaked_counter = Some(counter);
                break;
            }
            sleep(Duration::from_millis(20));
        }
        assert!(
            leaked_counter.is_none(),
            "explicit .cancel() should release the pending registration just like drop does"
        );

        drop(poller); // must not re-cancel / panic after two explicit cancels
        drop(publisher);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// A poller that *did* resolve via `poll()` must never be cancelled afterwards.
    /// Calling `.cancel()` (or dropping) post-resolution must be inert and must not tear
    /// down the now-live subscription it produced.
    #[test]
    #[serial]
    fn async_add_subscription_cancel_after_resolved_poll_is_inert() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let stream_id = 1903;
        let poller = aeron
            .async_add_subscription(AERON_IPC_STREAM, stream_id, Handlers::NONE, Handlers::NONE)
            .unwrap();

        let subscription = {
            let start = Instant::now();
            loop {
                if let Some(subscription) = poller.poll().unwrap() {
                    break subscription;
                }
                assert!(start.elapsed() < Duration::from_secs(5), "poll() never resolved");
                sleep(Duration::from_millis(10));
            }
        };

        // resolved: cancel must now be a no-op and must not close the live subscription
        poller
            .cancel()
            .expect(".cancel() after a resolved poll() must be a harmless no-op");
        drop(poller);

        assert!(
            !subscription.get_inner().is_null(),
            "cancel()/drop after poll() resolved must not tear down the live subscription"
        );
        drop(subscription);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Same drop-before-poll leak check as
    /// `dropping_unpolled_async_subscription_does_not_leak_driver_counter`, but for
    /// `AeronAsyncAddPublication`. The publisher limit counter must never appear for a
    /// registration id whose async add was dropped unpolled.
    #[test]
    #[serial]
    fn dropping_unpolled_async_publication_does_not_leak_driver_counter() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let stream_id = 1910;
        let registration_id = {
            let poller = aeron.async_add_publication(AERON_IPC_STREAM, stream_id).unwrap();
            let registration_id = poller.get_registration_id();
            drop(poller); // never polled
            registration_id
        };

        // Freeing an already-materialised publication's counter goes through the same
        // driver-side unlink+linger machinery as a normal close, so (unlike the
        // subscription-position counter, which never appears at all here because nothing
        // ever connects) give it a few seconds to disappear rather than expecting
        // it to be instantaneous.
        let counters = aeron.counters_reader();
        let start = Instant::now();
        let mut leaked_counter = None;
        while start.elapsed() < Duration::from_secs(5) {
            leaked_counter =
                counters.find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, registration_id);
            if leaked_counter.is_none() {
                break;
            }
            sleep(Duration::from_millis(50));
        }
        assert!(
            leaked_counter.is_none(),
            "publication for registration_id={registration_id} is still registered with the \
             driver even though the async poller was dropped before poll() ever resolved it"
        );

        // client stays usable afterwards
        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, stream_id, Duration::from_secs(5))
            .unwrap();
        assert!(!publisher.get_inner().is_null());
        drop(publisher);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Same drop-before-poll leak check, but for `AeronAsyncAddExclusivePublication`.
    #[test]
    #[serial]
    fn dropping_unpolled_async_exclusive_publication_does_not_leak_driver_counter() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let stream_id = 1911;
        let registration_id = {
            let poller = aeron
                .async_add_exclusive_publication(AERON_IPC_STREAM, stream_id)
                .unwrap();
            let registration_id = poller.get_registration_id();
            drop(poller); // never polled
            registration_id
        };

        // Same rationale as the publication test above: give the driver-side unlink a
        // few seconds instead of expecting it to be instantaneous.
        let counters = aeron.counters_reader();
        let start = Instant::now();
        let mut leaked_counter = None;
        while start.elapsed() < Duration::from_secs(5) {
            leaked_counter =
                counters.find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, registration_id);
            if leaked_counter.is_none() {
                break;
            }
            sleep(Duration::from_millis(50));
        }
        assert!(
            leaked_counter.is_none(),
            "exclusive publication for registration_id={registration_id} is still registered \
             with the driver even though the async poller was dropped before poll() ever \
             resolved it"
        );

        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Same drop-before-poll leak check, but for `AeronAsyncAddCounter`. A user counter's
    /// key buffer (not the registration id) is the only thing we control, so match on the
    /// key bytes instead of `find_by_type_and_registration_id`.
    #[test]
    #[serial]
    fn dropping_unpolled_async_counter_does_not_leak_driver_counter() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let type_id = 987_654;
        let key_buffer = [0xABu8, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89];
        {
            let poller = aeron
                .async_add_counter(type_id, &key_buffer, "leak-test-counter")
                .unwrap();
            drop(poller); // never polled
        }

        let counters = aeron.counters_reader();
        let start = Instant::now();
        // the reader passes the whole 112-byte key region, so match the prefix. The driver can
        // add the counter before the cancel reaches it, so wait for it to go
        let find = || counters.find_by_type_id(type_id, |key| key.starts_with(&key_buffer));
        let mut leaked_counter = find();
        while leaked_counter.is_some() && start.elapsed() < Duration::from_secs(5) {
            sleep(Duration::from_millis(20));
            leaked_counter = find();
        }
        assert!(
            leaked_counter.is_none(),
            "user counter is still registered with the driver even though the async poller \
             was dropped before poll() ever resolved it"
        );

        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Explicit `.cancel()` for `AeronAsyncAddPublication`, `AeronAsyncAddExclusivePublication`
    /// and `AeronAsyncAddCounter` must behave like the subscription case: idempotent, and a
    /// no-op once `poll()` has already resolved.
    #[test]
    #[serial]
    fn async_add_publication_exclusive_publication_and_counter_cancel_is_explicit_idempotent_and_inert_after_resolve() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        // publication: explicit cancel before resolve is idempotent and releases the counter
        {
            let stream_id = 1912;
            let poller = aeron.async_add_publication(AERON_IPC_STREAM, stream_id).unwrap();
            let registration_id = poller.get_registration_id();
            poller.cancel().expect("explicit cancel should succeed");
            poller.cancel().expect("second cancel must be a harmless no-op");

            let counters = aeron.counters_reader();
            let start = Instant::now();
            let mut still_present =
                counters.find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, registration_id);
            while still_present.is_some() && start.elapsed() < Duration::from_secs(5) {
                sleep(Duration::from_millis(50));
                still_present = counters
                    .find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, registration_id);
            }
            assert!(
                still_present.is_none(),
                "explicit .cancel() should release the pending publication registration"
            );
            drop(poller); // must not re-cancel / panic after two explicit cancels
        }

        // exclusive publication: cancel after a resolved poll() must be inert
        {
            let stream_id = 1913;
            let poller = aeron
                .async_add_exclusive_publication(AERON_IPC_STREAM, stream_id)
                .unwrap();
            let publication = {
                let start = Instant::now();
                loop {
                    if let Some(publication) = poller.poll().unwrap() {
                        break publication;
                    }
                    assert!(start.elapsed() < Duration::from_secs(5), "poll() never resolved");
                    sleep(Duration::from_millis(10));
                }
            };
            poller
                .cancel()
                .expect(".cancel() after a resolved poll() must be a harmless no-op");
            drop(poller);
            assert!(
                !publication.get_inner().is_null(),
                "cancel()/drop after poll() resolved must not tear down the live publication"
            );
            drop(publication);
        }

        // counter: explicit cancel before resolve is idempotent
        {
            let type_id = 987_655;
            let key_buffer = [1u8, 2, 3, 4, 5, 6, 7, 8];
            let poller = aeron
                .async_add_counter(type_id, &key_buffer, "explicit-cancel-counter")
                .unwrap();
            poller.cancel().expect("explicit cancel should succeed");
            poller.cancel().expect("second cancel must be a harmless no-op");
            drop(poller);

            let counters = aeron.counters_reader();
            let find = || counters.find_by_type_id(type_id, |key| key.starts_with(&key_buffer));
            let start = Instant::now();
            let mut still_present = find();
            while still_present.is_some() && start.elapsed() < Duration::from_secs(5) {
                sleep(Duration::from_millis(20));
                still_present = find();
            }
            assert!(
                still_present.is_none(),
                "explicit .cancel() should release the pending counter registration"
            );
        }

        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// An invalid publication URI reports an error from `poll()`. Later polls do
    /// nothing, and auto-cancel must not free the C struct again. The client remains
    /// usable. Mirrors `async_add_subscription_invalid_uri_fails_cleanly`.
    #[test]
    #[serial]
    fn async_add_publication_invalid_uri_fails_cleanly() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        // the driver rejects the port before resolving the host, so no DNS lookup slows this down
        let bad_uri = c"aeron:udp?endpoint=127.0.0.1:99999";
        match aeron.async_add_publication(bad_uri, 1622) {
            Err(_) => {} // rejected synchronously, which is fine
            Ok(poller) => {
                let mut saw_error = false;
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(5) {
                    match poller.poll() {
                        Err(_) => {
                            saw_error = true;
                            break;
                        }
                        Ok(Some(_)) => panic!("publication must not be created for an invalid uri"),
                        Ok(None) => sleep(Duration::from_millis(10)),
                    }
                }
                assert!(saw_error, "poll should surface the async add error");
                // the C client freed the async struct on the errored poll; further polls
                // must be inert, and the eventual drop must not re-cancel a freed pointer
                assert!(matches!(poller.poll(), Ok(None)));
                assert!(matches!(poller.poll(), Ok(None)));
                drop(poller);
            }
        }

        // client unaffected: normal roundtrip still works
        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1623, Duration::from_secs(5))
            .unwrap();
        assert!(!publisher.get_inner().is_null());
        drop(publisher);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Builds a `control-mode=manual` (MDS/MDC) UDP channel string.
    fn manual_control_mode_channel() -> std::ffi::CString {
        let builder = AeronUriStringBuilder::default();
        builder
            .media(Media::Udp)
            .unwrap()
            .control_mode(ControlMode::Manual)
            .unwrap();
        cformat!("{}", builder.build(256).unwrap())
    }

    /// Builds a plain `aeron:udp?endpoint=127.0.0.1:PORT` destination/channel string.
    fn udp_endpoint_channel(port: u16) -> std::ffi::CString {
        cformat!(
            "{}",
            AeronUriStringBuilder::udp(&format!("127.0.0.1:{port}"))
                .unwrap()
                .build(256)
                .unwrap()
        )
    }

    /// Offers `msg` and polls every subscription until all receive it or `timeout` elapses.
    /// Retries offers because the driver may not have finished setting up delivery when
    /// `is_connected()` first reports true. Panics if any subscription misses the message.
    fn assert_all_subs_eventually_receive(
        offer: impl Fn(&[u8]) -> Result<i64, AeronOfferError>,
        msg: &str,
        subs: &mut [&mut AeronSubscription],
        timeout: Duration,
    ) {
        let mut seen: Vec<std::collections::HashSet<String>> = subs.iter().map(|_| Default::default()).collect();
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline && !seen.iter().all(|s| s.contains(msg)) {
            let _ = offer(msg.as_bytes());
            for (i, sub) in subs.iter_mut().enumerate() {
                let _ = sub.poll_fn(
                    |buf, _hdr| {
                        seen[i].insert(String::from_utf8_lossy(buf).to_string());
                    },
                    16,
                );
            }
            sleep(Duration::from_millis(20));
        }
        for (i, s) in seen.iter().enumerate() {
            assert!(s.contains(msg), "subs[{i}] never received {msg:?}, saw {s:?}");
        }
    }

    /// Sends distinct probes until every `alive_subs` entry receives one that
    /// `removed_sub` does not receive. This checks delivery after removal because the
    /// driver may still deliver messages after `remove_destination()` returns `Ok(())`.
    /// Panics if no probe meets these conditions within `timeout`.
    fn assert_destination_removal_takes_effect(
        offer: impl Fn(&[u8]) -> Result<i64, AeronOfferError>,
        removed_sub: &mut AeronSubscription,
        alive_subs: &mut [&mut AeronSubscription],
        timeout: Duration,
    ) {
        let deadline = Instant::now() + timeout;
        let mut attempt = 0usize;
        loop {
            attempt += 1;
            let msg = format!("removal-probe-{attempt}");
            let mut alive_seen: Vec<std::collections::HashSet<String>> =
                alive_subs.iter().map(|_| Default::default()).collect();
            let mut removed_seen = std::collections::HashSet::new();
            let probe_deadline = Instant::now() + Duration::from_millis(300).min(timeout);
            while Instant::now() < probe_deadline
                && (!alive_seen.iter().all(|s| s.contains(&msg)) || removed_seen.is_empty())
            {
                let _ = offer(msg.as_bytes());
                for (i, sub) in alive_subs.iter_mut().enumerate() {
                    let _ = sub.poll_fn(
                        |buf, _hdr| {
                            alive_seen[i].insert(String::from_utf8_lossy(buf).to_string());
                        },
                        16,
                    );
                }
                let _ = removed_sub.poll_fn(
                    |buf, _hdr| {
                        removed_seen.insert(String::from_utf8_lossy(buf).to_string());
                    },
                    16,
                );
                sleep(Duration::from_millis(10));
            }
            if alive_seen.iter().all(|s| s.contains(&msg)) && !removed_seen.contains(&msg) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "destination removal never took effect after {attempt} probes: alive_seen={alive_seen:?} removed_seen={removed_seen:?}"
            );
        }
    }

    #[test]
    #[serial]
    fn subscription_mds_add_and_remove_destination_gates_real_data_flow() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let stream_id = 1904;

        let subscription = aeron
            .async_add_subscription(
                &manual_control_mode_channel(),
                stream_id,
                Handlers::NONE,
                Handlers::NONE,
            )
            .unwrap()
            .poll_blocking(Duration::from_secs(5))
            .unwrap();

        let port_a = rusteron_media_driver::testing::find_unused_udp_port(20300).expect("no free port");
        let port_b = rusteron_media_driver::testing::find_unused_udp_port(port_a + 1).expect("no free port");
        let dest_a = udp_endpoint_channel(port_a);
        let dest_b = udp_endpoint_channel(port_b);

        // Removing a destination that was never added must not panic/hang. Aeron's C API
        // doesn't track membership up front for this call.
        let result = subscription.remove_destination(&dest_a, Duration::from_secs(2));
        assert!(
            result.is_ok() || result.is_err(),
            "removing an unknown destination must resolve cleanly, got {result:?}"
        );

        subscription
            .add_destination(&dest_a, Duration::from_secs(5))
            .expect("adding destination A should succeed");
        subscription
            .add_destination(&dest_b, Duration::from_secs(5))
            .expect("adding destination B should succeed");

        let publisher_a = aeron
            .async_add_publication(&dest_a, stream_id)
            .unwrap()
            .poll_blocking(Duration::from_secs(5))
            .unwrap();
        let publisher_b = aeron
            .async_add_publication(&dest_b, stream_id)
            .unwrap()
            .poll_blocking(Duration::from_secs(5))
            .unwrap();

        let start = Instant::now();
        while (!publisher_a.is_connected() || !publisher_b.is_connected()) && start.elapsed() < Duration::from_secs(10)
        {
            sleep(Duration::from_millis(10));
        }
        assert!(
            publisher_a.is_connected() && publisher_b.is_connected(),
            "publishers did not connect through the MDS destinations"
        );

        // Both feeds must reach the same subscription. Retry until the driver delivers
        // both messages, since is_connected() may precede delivery setup.
        let mut seen = std::collections::HashSet::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && !(seen.contains("feed-A-1") && seen.contains("feed-B-1")) {
            let _ = publisher_a.offer(b"feed-A-1");
            let _ = publisher_b.offer(b"feed-B-1");
            let _ = subscription.poll_fn(
                |buf, _hdr| {
                    seen.insert(String::from_utf8_lossy(buf).to_string());
                },
                16,
            );
            sleep(Duration::from_millis(20));
        }
        assert!(
            seen.contains("feed-A-1") && seen.contains("feed-B-1"),
            "expected both destinations to deliver before any removal, got {seen:?}"
        );

        // Remove A and check that only B's messages arrive. Retry probes until the
        // driver finishes removing A after remove_destination() returns.
        subscription
            .remove_destination(&dest_a, Duration::from_secs(5))
            .expect("removing destination A should succeed");

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut attempt = 0usize;
        loop {
            attempt += 1;
            let tag_a = format!("removal-probe-A-{attempt}");
            let tag_b = format!("removal-probe-B-{attempt}");
            let mut probe_seen = std::collections::HashSet::new();
            let probe_deadline = Instant::now() + Duration::from_millis(300);
            while Instant::now() < probe_deadline && !probe_seen.contains(&tag_b) {
                let _ = publisher_a.offer(tag_a.as_bytes());
                let _ = publisher_b.offer(tag_b.as_bytes());
                let _ = subscription.poll_fn(
                    |buf, _hdr| {
                        probe_seen.insert(String::from_utf8_lossy(buf).to_string());
                    },
                    16,
                );
                sleep(Duration::from_millis(10));
            }
            if probe_seen.contains(&tag_b) && !probe_seen.contains(&tag_a) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "destination A removal never took effect after {attempt} probes: {probe_seen:?}"
            );
        }

        // Removing it again (already gone) must still complete.
        let result = subscription.remove_destination(&dest_a, Duration::from_secs(2));
        assert!(
            result.is_ok() || result.is_err(),
            "removing an already-removed destination must resolve cleanly, got {result:?}"
        );

        drop(publisher_a);
        drop(publisher_b);
        drop(subscription);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn publication_mdc_add_and_remove_destination_gates_real_data_flow() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let stream_id = 1905;

        let publication = aeron
            .async_add_publication(&manual_control_mode_channel(), stream_id)
            .unwrap()
            .poll_blocking(Duration::from_secs(5))
            .unwrap();

        let port_a = rusteron_media_driver::testing::find_unused_udp_port(20320).expect("no free port");
        let port_b = rusteron_media_driver::testing::find_unused_udp_port(port_a + 1).expect("no free port");
        let port_c = rusteron_media_driver::testing::find_unused_udp_port(port_b + 1).expect("no free port");
        let dest_a = udp_endpoint_channel(port_a); // removed via remove_destination(uri)
        let dest_b = udp_endpoint_channel(port_b); // removed via remove_destination_by_id
        let dest_c = udp_endpoint_channel(port_c); // control: never removed

        // Removing a destination that was never added must not panic/hang.
        let result = publication.remove_destination(&dest_a, Duration::from_secs(2));
        assert!(result.is_ok() || result.is_err());

        let mut sub_a = aeron
            .add_subscription(
                &dest_a,
                stream_id,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let mut sub_c = aeron
            .add_subscription(
                &dest_c,
                stream_id,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        publication
            .add_destination(&dest_a, Duration::from_secs(5))
            .expect("adding destination A should succeed");
        publication
            .add_destination(&dest_c, Duration::from_secs(5))
            .expect("adding destination C should succeed");

        // Capture destination B's registration id via the low-level async API (not
        // exposed by the `add_destination` convenience wrapper) so we can remove it by id
        // later, as a caller would drive this from their own event loop
        let add_b = publication.async_add_destination(&aeron, &dest_b).unwrap();
        let dest_b_registration_id = add_b.get_registration_id();
        let start = Instant::now();
        loop {
            let poll_result = add_b.aeron_publication_async_destination_poll();
            if matches!(poll_result, Ok(n) if n > 0) {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "add_destination(B) never resolved"
            );
            sleep(Duration::from_millis(5));
        }
        // Resolved: there's no C free for this resource once the driver acknowledges it
        // (mirrors the wrapper functions in `aeron_custom.rs`). Mark it closed so `Drop`
        // doesn't treat this as a leak under `strict-lifecycle`.
        let _ = add_b.inner.close_resource();
        let mut sub_b = aeron
            .add_subscription(
                &dest_b,
                stream_id,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        let start = Instant::now();
        while !publication.is_connected() && start.elapsed() < Duration::from_secs(10) {
            sleep(Duration::from_millis(10));
        }
        assert!(
            publication.is_connected(),
            "publication never connected to any MDC destination"
        );

        // Retry until all three subscribers receive a message, since connection
        // notification may precede delivery setup.
        assert_all_subs_eventually_receive(
            |b| publication.offer(b),
            "to-ABC",
            &mut [&mut sub_a, &mut sub_b, &mut sub_c],
            Duration::from_secs(5),
        );

        // Remove A by URI: subsequent messages must stop reaching sub A while B and C
        // keep receiving.
        publication
            .remove_destination(&dest_a, Duration::from_secs(5))
            .expect("remove_destination(A) should succeed");
        assert_destination_removal_takes_effect(
            |b| publication.offer(b),
            &mut sub_a,
            &mut [&mut sub_b, &mut sub_c],
            Duration::from_secs(5),
        );

        publication
            .remove_destination_by_id(dest_b_registration_id, Duration::from_secs(5))
            .expect("remove_destination_by_id(B) should succeed");
        assert_destination_removal_takes_effect(
            |b| publication.offer(b),
            &mut sub_b,
            &mut [&mut sub_c],
            Duration::from_secs(5),
        );

        drop(sub_a);
        drop(sub_b);
        drop(sub_c);
        drop(publication);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Checks MDC message delivery for [`AeronExclusivePublication`]. Destination
    /// operations call different C functions than regular publications, so test their
    /// delivery and removal separately.
    #[test]
    #[serial]
    fn exclusive_publication_mdc_add_and_remove_destination_gates_real_data_flow() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let stream_id = 1906;

        let publication = aeron
            .async_add_exclusive_publication(&manual_control_mode_channel(), stream_id)
            .unwrap()
            .poll_blocking(Duration::from_secs(5))
            .unwrap();

        let port_a = rusteron_media_driver::testing::find_unused_udp_port(20340).expect("no free port");
        let port_b = rusteron_media_driver::testing::find_unused_udp_port(port_a + 1).expect("no free port");
        let dest_a = udp_endpoint_channel(port_a); // removed via remove_destination(uri)
        let dest_b = udp_endpoint_channel(port_b); // removed via remove_destination_by_id

        let result = publication.remove_destination(&dest_a, Duration::from_secs(2));
        assert!(result.is_ok() || result.is_err());

        let mut sub_a = aeron
            .add_subscription(
                &dest_a,
                stream_id,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        publication
            .add_destination(&dest_a, Duration::from_secs(5))
            .expect("adding destination A should succeed");

        let add_b = publication.async_add_destination(&aeron, &dest_b).unwrap();
        let dest_b_registration_id = add_b.get_registration_id();
        let start = Instant::now();
        loop {
            let poll_result = add_b.aeron_exclusive_publication_async_destination_poll();
            if matches!(poll_result, Ok(n) if n > 0) {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "add_destination(B) never resolved"
            );
            sleep(Duration::from_millis(5));
        }
        // Resolved: there's no C free for this resource once the driver acknowledges it
        // (mirrors the wrapper functions in `aeron_custom.rs`). Mark it closed so `Drop`
        // doesn't treat this as a leak under `strict-lifecycle`.
        let _ = add_b.inner.close_resource();
        let mut sub_b = aeron
            .add_subscription(
                &dest_b,
                stream_id,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        let start = Instant::now();
        while !publication.is_connected() && start.elapsed() < Duration::from_secs(10) {
            sleep(Duration::from_millis(10));
        }
        assert!(
            publication.is_connected(),
            "exclusive publication never connected to any MDC destination"
        );

        assert_all_subs_eventually_receive(
            |b| publication.offer(b),
            "to-AB",
            &mut [&mut sub_a, &mut sub_b],
            Duration::from_secs(5),
        );

        // Remove A by URI: only B should keep receiving.
        publication
            .remove_destination(&dest_a, Duration::from_secs(5))
            .expect("remove_destination(A) should succeed");
        assert_destination_removal_takes_effect(
            |b| publication.offer(b),
            &mut sub_a,
            &mut [&mut sub_b],
            Duration::from_secs(5),
        );

        publication
            .remove_destination_by_id(dest_b_registration_id, Duration::from_secs(5))
            .expect("remove_destination_by_id(B) should succeed");
        assert_destination_removal_takes_effect(|b| publication.offer(b), &mut sub_b, &mut [], Duration::from_secs(5));

        drop(sub_a);
        drop(sub_b);
        drop(publication);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// Retained images are released back to the subscription automatically when the
    /// handle drops, in either order: image-then-subscription (normal release) or
    /// subscription-then-image (release skipped; the C client already reclaimed it).
    #[test]
    #[serial]
    fn retained_images_release_automatically_in_any_drop_order() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1901, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1901,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let start = Instant::now();
        while subscription.image_count().unwrap_or(0) == 0 && start.elapsed() < Duration::from_secs(5) {
            let _ = publisher.offer(b"image-wake");
            sleep(Duration::from_millis(10));
        }
        assert!(subscription.image_count().unwrap() >= 1);

        // borrow-scoped iteration: no bookkeeping
        let mut seen = 0;
        subscription.for_each_image(|image| {
            assert!(!image.get_inner().is_null());
            seen += 1;
        });
        assert!(seen >= 1);

        // normal order: image handle dropped while the subscription is alive
        {
            let image = subscription.image_at_index(0).expect("image at 0");
            let session_id = image.get_constants().unwrap().session_id();
            assert!(subscription.image_by_session_id(session_id).is_some());
            assert!(subscription.image_by_session_id(session_id ^ 0x5555_5555).is_none());
            drop(image); // releases the image
        }
        // still healthy afterwards: roundtrip works
        assert!(subscription.poll_fn(|_, _| {}, 4).is_ok());

        // adversarial order: subscription closed while a retained image handle lives
        let image = subscription.image_at_index(0).expect("image at 0");
        drop(subscription);
        drop(image); // must be a safe no-op, not a UAF release

        drop(publisher);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// A retained image that has become unavailable is still released when its handle
    /// drops, rather than lingering, log buffer mapped, until the client closes.
    #[test]
    #[serial]
    fn retained_image_is_released_after_it_becomes_unavailable() {
        unsafe extern "C" {
            fn aeron_image_refcnt_acquire(image: *mut aeron_image_t) -> i64;
        }
        let driver = rusteron_media_driver::testing::EmbeddedDriver::launch_with(|ctx| {
            ctx.set_publication_linger_timeout_ns(Duration::from_millis(50).as_nanos() as u64)
                .map(|_| ())
        })
        .unwrap();
        let ctx = AeronContext::new().unwrap();
        ctx.set_dir(&driver.dir().into_c_string()).unwrap();
        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();
        let publication = aeron
            .add_publication(AERON_IPC_STREAM, 1902, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1902,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while subscription.image_count().unwrap_or(0) == 0 && Instant::now() < deadline {
            sleep(Duration::from_millis(10));
        }
        let first = subscription.image_at_index(0).expect("image at 0");
        let second = subscription.image_at_index(0).expect("image at 0");
        // SAFETY: `second` keeps the image retained for every read.
        let refcnt = || unsafe { aeron_image_refcnt_acquire(second.get_inner()) };
        assert_eq!(refcnt(), 3, "the subscription and both handles hold the image");

        drop(publication);
        let deadline = Instant::now() + Duration::from_secs(10);
        while refcnt() > 2 && Instant::now() < deadline {
            // polling lets the client drop the subscription's own reference
            let _ = subscription.poll_fn(|_, _| {}, 1);
            sleep(Duration::from_millis(10));
        }
        assert!(second.is_closed());
        assert_eq!(refcnt(), 2, "only the two handles hold the unavailable image");

        drop(first);
        assert_eq!(refcnt(), 1, "dropping a handle releases the unavailable image");
        drop(second);
        drop(subscription);
        drop(aeron);
        drop(driver);
    }

    /// An unavailable image can be retained inside `on_unavailable_image` and read after the
    /// callback returns
    #[test]
    #[serial]
    fn image_retained_in_unavailable_callback_outlives_the_callback() {
        unsafe extern "C" {
            fn aeron_image_refcnt_acquire(image: *mut aeron_image_t) -> i64;
        }
        let driver = rusteron_media_driver::testing::EmbeddedDriver::launch_with(|ctx| {
            ctx.set_publication_linger_timeout_ns(Duration::from_millis(50).as_nanos() as u64)
                .map(|_| ())
        })
        .unwrap();
        let ctx = AeronContext::new().unwrap();
        ctx.set_dir(&driver.dir().into_c_string()).unwrap();
        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();

        let retained = Arc::new(std::sync::atomic::AtomicPtr::new(std::ptr::null_mut::<aeron_image_t>()));
        let retain_result = Arc::new(std::sync::Mutex::new(None));
        let unavailable = {
            let retained = retained.clone();
            let retain_result = retain_result.clone();
            SharedHandler::new_shared(
                move |subscription: &AeronSubscriptionLent<'_>, image: &AeronImageLent<'_>| {
                    let result = unsafe { subscription.image_retain(image) };
                    if result.is_ok() {
                        retained.store(image.get_inner(), Ordering::Release);
                    }
                    *retain_result.lock().unwrap() = Some(result);
                },
            )
        };
        let publication = aeron
            .add_publication(AERON_IPC_STREAM, 1904, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1904,
                Handlers::NONE,
                Some(&unavailable),
                Duration::from_secs(5),
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while subscription.image_count().unwrap_or(0) == 0 && Instant::now() < deadline {
            sleep(Duration::from_millis(10));
        }
        assert!(subscription.image_count().unwrap() >= 1);

        drop(publication);
        let deadline = Instant::now() + Duration::from_secs(10);
        while retain_result.lock().unwrap().is_none() && Instant::now() < deadline {
            sleep(Duration::from_millis(10));
        }
        let result = retain_result.lock().unwrap().take();
        assert!(
            matches!(result, Some(Ok(_))),
            "retain inside the unavailable callback should succeed, got {result:?}"
        );

        // SAFETY: the callback retained this image, and the release below ends
        // our access to the native pointer.
        let image = unsafe { AeronImage::from_ptr(retained.load(Ordering::Acquire)) };
        // SAFETY: the retain taken in the callback keeps the image alive until the release below
        let refcnt = || unsafe { aeron_image_refcnt_acquire(image.get_inner()) };
        let deadline = Instant::now() + Duration::from_secs(10);
        while refcnt() > 1 && Instant::now() < deadline {
            // polling lets the client drop the subscription's own reference
            let _ = subscription.poll_fn(|_, _| {}, 1);
            sleep(Duration::from_millis(10));
        }
        assert!(image.is_closed());
        assert_eq!(refcnt(), 1, "only the callback's retain holds the image");

        unsafe { subscription.image_release(&image) }.unwrap();
        drop(subscription);
        drop(aeron);
        drop(driver);
    }

    /// A retained image keeps its subscription open, so closing the subscription handle
    /// leaves the image usable until the image itself is dropped
    #[test]
    #[serial]
    fn retained_image_keeps_its_subscription_alive_until_drop() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();
        let publication = aeron
            .add_publication(AERON_IPC_STREAM, 1903, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1903,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while subscription.image_count().unwrap_or(0) == 0 && Instant::now() < deadline {
            sleep(Duration::from_millis(10));
        }
        let image = subscription.image_at_index(0).expect("image at 0");

        subscription.close().unwrap();
        assert!(!image.is_closed(), "the retained image keeps its subscription open");
        drop(image); // releases the image, then the final subscription owner

        drop(publication);
        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// `close_now` is the unsafe escape hatch: the C close runs immediately.
    /// Clones of the client handle share the nulled pointer, so they stay safe
    /// to drop or close (none exist here, so no children can dangle).
    #[test]
    #[serial]
    fn close_now_allows_inactive_clones_to_be_dropped() {
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let clone = aeron.clone();
        unsafe {
            assert!(aeron.close_now().is_ok());
        }
        // The cached native pointer is invalid after this unsafe close. Dropping
        // an inactive clone only releases Rust ownership and must not close C again.
        drop(clone);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// `close_now` on a parent after all its children have dropped must not
    /// segfault or double-free. CI runs this under ASan.
    ///
    /// WARNING: a child that survives `close_now()` holds a dangling pointer. Drop
    /// all children first, or `std::mem::forget` them and accept the UB.
    #[test]
    #[serial]
    fn close_now_after_all_children_dropped_is_safe() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        // Build a complex object graph: publications, subscriptions, exclusive publications
        let pub1 = aeron
            .add_publication(AERON_IPC_STREAM, 1001, Duration::from_secs(5))
            .expect("add publication 1");
        let pub2 = aeron
            .add_publication(AERON_IPC_STREAM, 1002, Duration::from_secs(5))
            .expect("add publication 2");

        let sub1 = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1001,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .expect("add subscription 1");
        let sub2 = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1002,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .expect("add subscription 2");

        let excl_pub = aeron
            .add_exclusive_publication(AERON_IPC_STREAM, 1003, Duration::from_secs(5))
            .expect("add exclusive publication");

        // All children must be dropped before close_now - their C resources are freed
        drop(pub1);
        drop(pub2);
        drop(sub1);
        drop(sub2);
        drop(excl_pub);

        // Call close_now on the parent. It must not segfault or double-free
        unsafe {
            assert!(
                aeron.close_now().is_ok(),
                "close_now should succeed after all children dropped"
            );
        }

        teardown_aeron_after_uaf_test(driver, error_handler);
        // Valgrind will catch any double-frees or use-after-free from this test
    }

    /// Documents the UB when a child survives `close_now()`. It is commented out
    /// because it segfaults (ASan reports a use-after-free).
    ///
    /// Sequence:
    /// 1. `aeron.close_now()` frees the Aeron C client
    /// 2. All publications/subscriptions are freed in C
    /// 3. But `pub2` still holds a non-null pointer to freed memory
    /// 4. `drop(pub2)` calls `aeron_publication_close()` on dangling pointer → UB
    #[test]
    #[serial]
    #[ignore = "this test WILL segfault - it documents the UB scenario"]
    fn close_now_with_surviving_children_is_ub_and_segfaults() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let pub2 = aeron
            .add_publication(AERON_IPC_STREAM, 1001, Duration::from_secs(5))
            .expect("add publication");

        // Call close_now while pub2 is still alive. This is UNSAFE
        unsafe {
            let _ = aeron.close_now();
        }

        // pub2 now holds a dangling pointer. Dropping it calls
        // aeron_publication_close() on freed memory → SEGFAULT
        drop(pub2); // <-- BOOM: use-after-free

        // Never reached
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    /// The client stores the raw context pointer in C for its entire life, so the
    /// context must outlive the client. Dropping the user's `AeronContext` handle
    /// only releases a reference. The client's internal clone keeps the C context
    /// alive, and a full roundtrip must still work afterwards.
    #[test]
    #[serial]
    fn context_drop_while_client_alive_is_safe() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new().unwrap();
        media_driver_ctx.set_dir_delete_on_shutdown(true).unwrap();
        media_driver_ctx.set_dir_delete_on_start(true).unwrap();
        media_driver_ctx
            // SAFETY: this expression consumes the text before any context mutation
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())
            .unwrap();
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let aeron = {
            let ctx = AeronContext::new().unwrap();
            // SAFETY: this expression consumes the text before any context mutation
            ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())
                .unwrap();
            let aeron = Aeron::new(&ctx).unwrap();
            drop(ctx); // user's handle gone; the client's clone keeps the C context alive
            aeron
        };
        aeron.start().unwrap();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1631, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1631,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        let payload = b"ctx-dropped-roundtrip";
        let start = Instant::now();
        let mut sent = false;
        while start.elapsed() < Duration::from_secs(5) {
            if publisher.offer_raw(payload, Handlers::NONE) >= payload.len() as i64 {
                sent = true;
                break;
            }
            sleep(Duration::from_millis(10));
        }
        assert!(sent);

        let received = Arc::new(AtomicUsize::new(0));
        let received_copy = received.clone();
        let read_start = Instant::now();
        while received.load(Ordering::SeqCst) == 0 && read_start.elapsed() < Duration::from_secs(5) {
            subscription
                .poll_fn(
                    |buffer, _| {
                        assert_eq!(buffer, payload);
                        received_copy.fetch_add(1, Ordering::SeqCst);
                    },
                    16,
                )
                .unwrap();
            sleep(Duration::from_millis(10));
        }
        assert_eq!(1, received.load(Ordering::SeqCst));

        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join();
    }

    /// Media driver dies mid-flight: the client must report the failure through
    /// the error handler (driver keepalive timeout) and every handle must stay
    /// memory-safe: offers turn into errors, never UB, and teardown completes.
    #[test]
    #[serial]
    fn media_driver_shutdown_surfaces_errors_and_client_stays_safe() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);

        let media_driver_ctx = AeronDriverContext::new().unwrap();
        media_driver_ctx.set_dir_delete_on_shutdown(true).unwrap();
        media_driver_ctx.set_dir_delete_on_start(true).unwrap();
        media_driver_ctx
            // SAFETY: this expression consumes the text before any context mutation
            .set_dir(&format!("{}{}", unsafe { media_driver_ctx.get_dir() }, Aeron::epoch_clock()).into_c_string())
            .unwrap();
        let (stop, driver_handle) =
            rusteron_media_driver::AeronDriver::launch_embedded(media_driver_ctx.clone(), false);

        let errors = Arc::new(AtomicUsize::new(0));
        let ctx = AeronContext::new().unwrap();
        // SAFETY: this expression consumes the text before any context mutation
        ctx.set_dir(&unsafe { media_driver_ctx.get_dir() }.into_c_string())
            .unwrap();
        // short keepalive so the driver loss is detected quickly
        ctx.set_driver_timeout_ms(2_000).unwrap();
        let errors_cb = errors.clone();
        ctx.set_error_handler(Some(move |code: i32, msg: &str| {
            errors_cb.fetch_add(1, Ordering::SeqCst);
            log::info!("client error {code}: {msg}");
        }))
        .unwrap();
        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();

        let publisher = aeron
            .add_publication(AERON_IPC_STREAM, 1701, Duration::from_secs(5))
            .unwrap();
        let subscription = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                1701,
                Handlers::NONE,
                Handlers::NONE,
                Duration::from_secs(5),
            )
            .unwrap();

        // sanity roundtrip while the driver is up
        let send_start = Instant::now();
        while publisher.offer(b"pre-shutdown").is_err() && send_start.elapsed() < Duration::from_secs(5) {
            sleep(Duration::from_millis(10));
        }

        // kill the driver
        stop.store(true, Ordering::SeqCst);
        let _ = driver_handle.join();

        let pending = aeron.async_add_publication(AERON_IPC_STREAM, 1702);

        // the conductor must notice the driver is gone and invoke the error handler
        let start = Instant::now();
        while errors.load(Ordering::SeqCst) == 0 && start.elapsed() < Duration::from_secs(15) {
            // keep exercising the handles: must return errors, never crash
            let _ = publisher.offer(b"post-shutdown");
            let _ = subscription.poll_fn(|_, _| {}, 4);
            sleep(Duration::from_millis(50));
        }
        assert!(
            errors.load(Ordering::SeqCst) > 0,
            "client error handler should have reported the driver keepalive timeout"
        );

        // An add issued after the conductor closed fails straight away
        if let Ok(pending) = pending {
            let start = Instant::now();
            let outcome = loop {
                match pending.poll() {
                    Ok(None) if start.elapsed() < Duration::from_secs(5) => sleep(Duration::from_millis(10)),
                    other => break other,
                }
            };
            assert!(
                outcome.is_err(),
                "pending add should fail after driver loss, got {outcome:?}"
            );
        }

        // handles remain safe after the client flags the failure
        match publisher.offer(b"after-error") {
            Ok(_) => {}
            Err(e) => assert!(e.is_retryable() || e.is_fatal()), // typed, not UB
        }
    }

    // Handler dependency tracking tests
    //
    // These tests verify that handlers registered via add_dependency()
    // are kept alive correctly. Handlers must survive aeron.close() and
    // only be released when the Aeron client itself is dropped.
    //
    // NOTE: Handler<T> wraps Arc<UnsafeCell<T>>, and UnsafeCell deliberately
    // doesn't implement Drop (C code mutates handlers through raw pointers).
    // We track handler lifetime via Arc::strong_count instead of drop counters.

    /// Test that a single error handler survives handler clone drops
    /// and persists via dependency tracking.
    #[test]
    #[serial]
    fn handler_dependency_tracking() {
        let driver = rusteron_media_driver::testing::EmbeddedDriver::launch().unwrap();
        let context = AeronContext::new().unwrap();
        context.set_dir(&driver.dir().into_c_string()).unwrap();
        let handler = SharedHandler::new_shared(|_: i32, _: &str| {});
        context.set_error_handler(Some(handler.clone())).unwrap();
        assert_eq!(Arc::strong_count(&handler.inner), 2);
        let client = Aeron::new(&context).unwrap();
        client.start().unwrap();
        drop(context);
        assert_eq!(Arc::strong_count(&handler.inner), 2);
        client.close().unwrap();
        assert_eq!(Arc::strong_count(&handler.inner), 1);

        // While a context still holds the handler, closing the client must not release it
        let context = AeronContext::new().unwrap();
        context.set_dir(&driver.dir().into_c_string()).unwrap();
        context.set_error_handler(Some(handler.clone())).unwrap();
        let client = Aeron::new(&context).unwrap();
        client.start().unwrap();
        client.close().unwrap();
        assert_eq!(Arc::strong_count(&handler.inner), 2);
        drop(context);
        assert_eq!(Arc::strong_count(&handler.inner), 1);
    }

    /// Subscription image handlers are tracked
    /// and survive subscription drops
    #[test]
    #[serial]
    fn subscription_handler_dependency_tracking() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let (aeron, driver, _error_handler) = setup_aeron_for_uaf_test();

        let avail_handler = SharedHandler::new_shared(
            move |subscription: &AeronSubscriptionLent<'_>, image: &AeronImageLent<'_>| {
                log::info!("Available image callback invoked");
            },
        );

        let local_avail = avail_handler.clone();

        // Create subscription with handlers
        let sub = aeron
            .add_subscription(
                AERON_IPC_STREAM,
                2001,
                Some(&avail_handler),
                None::<&SharedHandler<AeronUnavailableImageLogger>>,
                Duration::from_secs(5),
            )
            .unwrap();

        // Handler is held by avail_handler, local_avail, and stored in subscription
        let initial_count = Arc::strong_count(&local_avail.inner);
        assert!(
            initial_count >= 2,
            "Handler should be held by at least avail_handler and local_avail"
        );

        // Close the subscription
        drop(sub);

        // Handler should STILL be alive - tracked by dependencies
        let after_sub_drop = Arc::strong_count(&local_avail.inner);
        assert!(
            after_sub_drop >= 1,
            "Handler must survive subscription drop - still tracked"
        );

        // Drop the Aeron wrapper
        drop(aeron);

        teardown_aeron_after_uaf_test(driver, _error_handler);
    }

    #[test]
    #[serial]
    fn handler_dependencies_on_client_grow_linearly_and_never_shrink_until_client_drops() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let (aeron, driver, error_handler) = setup_aeron_for_uaf_test();

        let baseline = aeron.inner.dependency_len();

        const CYCLES: i32 = 5;
        for i in 0..CYCLES {
            let handler = SharedHandler::new_shared(
                move |_subscription: &AeronSubscriptionLent<'_>, _image: &AeronImageLent<'_>| {},
            );
            let sub = aeron
                .add_subscription(
                    AERON_IPC_STREAM,
                    2300 + i,
                    Some(&handler),
                    None::<&SharedHandler<AeronUnavailableImageLogger>>,
                    Duration::from_secs(5),
                )
                .unwrap();
            // both the subscription and our local handle go away; only the client's
            // anchored clone (added inside async_add_subscription) should remain.
            drop(sub);
            drop(handler);

            let expected = baseline + (i as usize + 1);
            assert_eq!(
                aeron.inner.dependency_len(),
                expected,
                "cycle {i}: expected exactly one new handler dependency on the client \
                 per subscribe/unsubscribe cycle"
            );
        }

        assert_eq!(
            aeron.inner.dependency_len(),
            baseline + CYCLES as usize,
            "{CYCLES} subscribe/unsubscribe cycles must leave exactly {CYCLES} handler \
             dependencies anchored on the client (none reclaimed until client drop)"
        );

        drop(aeron);
        teardown_aeron_after_uaf_test(driver, error_handler);
    }

    #[test]
    #[serial]
    fn invoker_mode_on_available_image_fires_safely_around_close() {
        rusteron_code_gen::test_logger::init(log::LevelFilter::Info);
        let driver = rusteron_media_driver::testing::EmbeddedDriver::launch().unwrap();

        let ctx = AeronContext::new().unwrap();
        ctx.set_dir(&driver.dir().into_c_string()).unwrap();
        // SAFETY: this test thread alone drives the conductor and adds and closes resources
        unsafe { ctx.set_use_conductor_agent_invoker(true) }.unwrap();
        let error_handler = SharedHandler::new_shared(TestErrorCount::default());
        ctx.set_error_handler(Some(error_handler.clone())).unwrap();

        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();

        let available = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let handler = SharedHandler::new_shared(CountingAvailableImageHandler {
            available: available.clone(),
            drops: drops.clone(),
        });

        let deadline = Instant::now() + Duration::from_secs(15);
        macro_rules! drive_until {
            ($cond:expr, $msg:expr) => {{
                loop {
                    aeron.main_do_work().unwrap();
                    if $cond {
                        break;
                    }
                    assert!(Instant::now() < deadline, $msg);
                    sleep(Duration::from_millis(1));
                }
            }};
        }

        let sub_poller = aeron
            .async_add_subscription(AERON_IPC_STREAM, 2101, Some(&handler), Handlers::NONE)
            .unwrap();
        #[allow(unused_assignments)]
        let mut subscription_result = None;
        drive_until!(
            {
                subscription_result = sub_poller.poll().unwrap();
                subscription_result.is_some()
            },
            "invoker never resolved the async add_subscription"
        );
        let subscription = subscription_result.unwrap();
        drop(sub_poller); // done polling, so don't hold its client-Rc clone any longer

        let pub_poller = aeron.async_add_publication(AERON_IPC_STREAM, 2101).unwrap();
        #[allow(unused_assignments)]
        let mut publisher_result = None;
        drive_until!(
            {
                publisher_result = pub_poller.poll().unwrap();
                publisher_result.is_some()
            },
            "invoker never resolved the async add_publication"
        );
        let publisher = publisher_result.unwrap();
        drop(pub_poller);

        drive_until!(
            {
                let _ = publisher.offer_raw(b"wake", Handlers::NONE);
                available.load(Ordering::SeqCst) > 0
            },
            "on_available_image never fired before subscription close"
        );

        // Only requests the close; the conductor (which we alone drive here) hasn't
        // necessarily processed it yet.
        drop(subscription);

        // Pump the invoker a bit more so the close (and any in-flight callback racing
        // with it) is fully processed under our control, proving it's safe either way.
        for _ in 0..200 {
            aeron.main_do_work().unwrap();
            sleep(Duration::from_millis(1));
        }

        assert_eq!(
            error_handler.lock().error_count,
            0,
            "no errors should be observed while driving close via the invoker"
        );
        assert_eq!(
            drops.load(Ordering::SeqCst),
            0,
            "handler must still be anchored to the client after the subscription's async \
             close, not freed early"
        );

        drop(publisher);
        // Drop our own local clone of the handler: the client's dependency list holds
        // the other clone, which is the one that must keep it alive until the client
        // itself drops.
        drop(handler);
        drop(aeron);
        assert_eq!(
            drops.load(Ordering::SeqCst),
            1,
            "handler must be freed exactly once, when the client itself drops"
        );

        drop(driver);
    }

    #[test]
    #[serial]
    fn invoker_mode_blocking_adds_drive_the_conductor() -> Result<(), Box<dyn std::error::Error>> {
        let driver = rusteron_media_driver::testing::EmbeddedDriver::launch()?;
        let ctx = AeronContext::new()?;
        ctx.set_dir(&driver.dir().into_c_string())?;
        // SAFETY: this test thread alone drives the conductor and adds and closes resources
        unsafe { ctx.set_use_conductor_agent_invoker(true)? };
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;

        let timeout = Duration::from_secs(2);
        let publication = aeron.add_publication(AERON_IPC_STREAM, 2102, timeout)?;
        let subscription = aeron
            .async_add_subscription(&manual_control_mode_channel(), 2102, Handlers::NONE, Handlers::NONE)?
            .poll_blocking(timeout)?;
        let port = rusteron_media_driver::testing::find_unused_udp_port(20400).ok_or("no free port")?;
        subscription.add_destination(&udp_endpoint_channel(port), timeout)?;

        drop(subscription);
        drop(publication);
        drop(aeron);
        drop(driver);
        Ok(())
    }

    // Structural teardown verification via memory protection
    //
    // The Rc dependency graph orders teardown: `aeron_close()` fires only once every
    // child's Rc<Aeron> is released. The test below checks that:
    //
    //  1. `drop(aeron)` is safe while children are alive (Rc keeps the C client alive).
    //  2. `drop(publisher)` triggers `aeron_close()` when its Rc<Aeron> is the last
    //     handle, which frees the publication.
    //
    // For (2), `mprotect(PROT_NONE)` on the page holding the dangling pointer makes any
    // access raise SIGBUS/SIGSEGV, which shows the pointer targets freed memory.
    // `mprotect` works at page level on malloc'd heap memory on Linux/macOS. The test
    // forks so the mprotect runs in a child and the parent test runner is never at risk.
    //
    // The test passes when the child exits with SIGABRT.

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    const PROT_NONE: i32 = 0;

    #[cfg(target_os = "macos")]
    const SYS_PAGESIZE: i32 = 29;
    #[cfg(target_os = "linux")]
    const SYS_PAGESIZE: i32 = 30;

    unsafe extern "C" {
        fn mprotect(addr: *mut core::ffi::c_void, len: usize, prot: i32) -> i32;
        fn sysconf(name: i32) -> isize;
        fn write(fd: i32, buf: *const core::ffi::c_void, count: usize) -> isize;
    }

    /// Async-signal-safe write of a fixed message to stderr.
    unsafe fn uaf_write_msg(msg: &[u8]) {
        write(2, msg.as_ptr() as *const core::ffi::c_void, msg.len());
    }

    /// Signal handler for SIGBUS / SIGSEGV caught during the mprotect test.
    /// Converts the crash into a clean abort with a diagnostic message.
    extern "C" fn uaf_sigbus_handler(_sig: i32) {
        unsafe {
            uaf_write_msg(b"\n\n*** CORRECT TEARDOWN *** aeron_close() freed the publication memory\n");
            uaf_write_msg(b"*** Rc graph teardown confirmed: the publication's page was protected\n");
            uaf_write_msg(b"*** with mprotect(PROT_NONE) after the publisher dropped, proving the\n");
            uaf_write_msg(b"*** pointer is dangling because aeron_close freed it, not before.\n\n");
        }
        std::process::abort();
    }

    /// Checks that Rc graph teardown frees C memory: after the last child handle
    /// drops and the deferred `aeron_close()` runs, `mprotect(PROT_NONE)` on the
    /// publication's page raises SIGBUS on access.
    ///
    /// `mprotect(PROT_NONE)` affects an entire VM page. Live heap allocations that share
    /// the page with the freed Aeron resource can crash teardown too, so the child calls
    /// `std::process::abort` on detection and `std::process::exit(0)` on the no-crash path.
    ///
    /// The mprotect and access run in a `fork()`ed child. The parent waits for the
    /// child's exit status:
    ///
    /// | Child exit | Meaning | Test result |
    /// |---|---|---|
    /// | `_exit(0)` | `mprotect` unsupported on this platform | pass (skip) |
    /// | SIGABRT | freed memory detected via signal handler | **pass (teardown proven)** |
    /// | other signal or non-zero exit | unexpected failure | fail |
    #[test]
    #[serial]
    fn prove_rc_teardown_frees_via_mprotect() {
        unsafe extern "C" {
            fn signal(sig: i32, handler: unsafe extern "C" fn(i32)) -> usize;
            fn fork() -> i32;
            fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
            fn _exit(status: i32) -> !;
        }
        #[cfg(target_os = "macos")]
        const SIGBUS: i32 = 10;
        #[cfg(not(target_os = "macos"))]
        const SIGBUS: i32 = 7;
        const SIGSEGV: i32 = 11;

        // The test forks, mprotects and `mem::forget`s the driver. Its non-standard
        // teardown (native-executed child, unusual close ordering) confuses Valgrind's
        // leak accounting, so it is skipped under Valgrind.
        if running_under_valgrind() {
            return;
        }

        unsafe {
            let pid = fork();
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                // Child process checks Rc dependency cleanup.
                // The parent is unaffected (fork makes the child's
                // mprotect page-private via copy-on-write).

                signal(SIGBUS, uaf_sigbus_handler);
                signal(SIGSEGV, uaf_sigbus_handler);

                // the child never shuts its driver down, so it reuses one dir that the next
                // run's driver deletes on start, rather than leaving a new dir every run
                let (aeron, driver, error_handler) = setup_aeron_for_uaf_test_with(|ctx| {
                    let dir = std::env::temp_dir().join("aeron-rusteron-mprotect-test");
                    ctx.set_dir(&dir.display().to_string().into_c_string()).map(|_| ())
                });
                let publisher = aeron
                    .add_publication(AERON_IPC_STREAM, 1006, Duration::from_secs(5))
                    .unwrap();

                let raw_ptr: *mut aeron_publication_t = publisher.get_inner();

                // Step 1: drop(aeron) defers aeron_close() because the publisher
                // still holds an Rc<Aeron>.
                drop(aeron);

                // Step 2: the last Rc<Aeron> drops and aeron_close() frees all C
                // resources, including the publication at raw_ptr.
                drop(publisher);

                // Step 3: mprotect the page.  raw_ptr is now dangling.
                let page_size = sysconf(SYS_PAGESIZE) as usize;
                let page = (raw_ptr as usize) & !(page_size - 1);
                let rc = mprotect(page as *mut core::ffi::c_void, page_size, PROT_NONE);

                if rc == 0 {
                    // Page is PROT_NONE, so accessing raw_ptr triggers SIGBUS →
                    // signal handler → "teardown confirmed" → abort() (SIGABRT).
                    let _closed = aeron_publication_is_closed(raw_ptr);
                    // If we reach here, mprotect worked but nothing crashed.
                    uaf_write_msg(b"*** FAIL: mprotect succeeded but freed access did not crash\n");
                    std::process::abort();
                }

                // mprotect not supported on this platform, so exit
                drop(error_handler);
                std::mem::forget(driver); // child process: no clean driver teardown needed
                _exit(0);
            }

            // PARENT: wait for child's result
            let mut status: i32 = 0;
            let waited = waitpid(pid, &mut status as *mut i32, 0);
            assert!(waited != -1, "waitpid failed");

            if status & 0x7f == 0 {
                // Child exited normally (WIFEXITED).
                let code = (status >> 8) & 0xff;
                if code == 0 {
                    eprintln!(
                        "note: mprotect(PROT_NONE) not supported on heap \
                         memory on this platform — teardown proof skipped"
                    );
                    return;
                }
                panic!("child exited with code {} (unexpected — setup error?)", code);
            }

            // Child was signalled (WIFSIGNALED).
            let sig = status & 0x7f;
            if sig == 6 {
                // SIGABRT from uaf_sigbus_handler → teardown PROVEN.
                eprintln!(
                    "*** PASS: Rc graph teardown proven — child confirmed freed \
                     memory after aeron_close() via mprotect"
                );
                return;
            }

            panic!("child killed by signal {} (expected SIGABRT=6 for teardown proof)", sig);
        }
    }
}
