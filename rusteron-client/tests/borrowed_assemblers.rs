//! Borrowed delegates used by the native C fragment assemblers.
use rusteron_client::bindings::aeron_controlled_fragment_handler_action_t;
use rusteron_client::*;
use rusteron_media_driver::{AeronThreadingMode, testing::EmbeddedDriver};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Messages {
    received: Vec<Vec<u8>>,
    panic_next: bool,
    abort_next: bool,
}
impl AeronFragmentHandlerCallback for Messages {
    fn handle_aeron_fragment_handler(&mut self, bytes: &[u8], _: &AeronHeader) {
        if std::mem::take(&mut self.panic_next) {
            panic!("borrowed assembler delegate");
        }
        self.received.push(bytes.to_vec());
    }
}
impl AeronControlledFragmentHandlerCallback for Messages {
    fn handle_aeron_controlled_fragment_handler(
        &mut self,
        bytes: &[u8],
        header: &AeronHeader,
    ) -> aeron_controlled_fragment_handler_action_t {
        if std::mem::take(&mut self.abort_next) {
            return aeron_controlled_fragment_handler_action_t::AERON_ACTION_ABORT;
        }
        self.handle_aeron_fragment_handler(bytes, header);
        aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE
    }
}

#[test]
fn borrowed_delegates_reassemble_abort_and_recover_after_panics() {
    let instrumented = std::env::var_os("RUSTERON_VALGRIND").is_some();
    let timeout = Duration::from_secs(if instrumented { 180 } else { 30 });
    let directory = std::env::temp_dir().join(format!(
        "rusteron-borrowed-{}-{}",
        std::process::id(),
        Aeron::nano_clock()
    ));
    let driver = EmbeddedDriver::launch_with(|context| {
        context.set_dir(&directory.to_string_lossy().into_c_string())?;
        context.set_threading_mode(AeronThreadingMode::Shared)?;
        context.set_ipc_term_buffer_length(1024 * 1024)?;
        context.set_ipc_mtu_length(1280)?;
        if instrumented {
            context.set_client_liveness_timeout_ns(180_000_000_000)?;
            context.set_image_liveness_timeout_ns(180_000_000_000)?;
            context.set_publication_unblock_timeout_ns(185_000_000_000)?;
            context.set_driver_timeout_ms(180_000)?;
        }
        Ok(())
    })
    .unwrap();
    let context = AeronContext::new().unwrap();
    context.set_dir(&driver.dir().into_c_string()).unwrap();
    if instrumented {
        context.set_driver_timeout_ms(180_000).unwrap();
    }
    let client = Aeron::new(&context).unwrap();
    client.start().unwrap();
    let publication = client.add_exclusive_publication(c"aeron:ipc", 7501, timeout).unwrap();
    let subscription = client
        .add_subscription(c"aeron:ipc", 7501, Handlers::NONE, Handlers::NONE, timeout)
        .unwrap();
    let deadline = Instant::now() + timeout;
    while !publication.is_connected() || subscription.image_count().unwrap() == 0 {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let image = subscription.image_at_index(0).unwrap();
    macro_rules! check {
        ($assembler:ident, $source:expr, $controlled:expr) => {{
            let mut messages = Messages::default();
            {
                let assembler = $assembler::new_borrowed(&mut messages).unwrap();
                // Moving the assembler must not move the borrowed delegate.
                let mut moved = Box::new(assembler);
                for size in [0, 32, 256, 1408, 8192] {
                    let bytes: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
                    moved.handler_mut().abort_next = $controlled;
                    let before = moved.handler().received.len();
                    let deadline = Instant::now() + timeout;
                    while publication.offer(&bytes).is_err() {
                        assert!(Instant::now() < deadline);
                        std::thread::yield_now();
                    }
                    while moved.handler().received.len() == before {
                        moved.poll($source, 1).unwrap();
                        assert!(Instant::now() < deadline);
                    }
                    assert_eq!(moved.handler().received.last().unwrap(), &bytes);
                    assert_eq!(moved.handler().received.len(), before + 1);
                }
                moved.handler_mut().panic_next = true;
                publication.offer(b"panic").unwrap();
                let deadline = Instant::now() + timeout;
                loop {
                    if catch_unwind(AssertUnwindSafe(|| moved.poll($source, 1))).is_err() {
                        break;
                    }
                    assert!(Instant::now() < deadline);
                }
                publication.offer(b"after panic").unwrap();
                let deadline = Instant::now() + timeout;
                while moved.handler().received.last().map(Vec::as_slice) != Some(b"after panic") {
                    moved.poll($source, 1).unwrap();
                    assert!(Instant::now() < deadline);
                }
            }
            assert_eq!(messages.received.last().unwrap(), b"after panic");
        }};
    }
    check!(FragmentAssembler, &subscription, false);
    check!(ControlledFragmentAssembler, &subscription, true);
    check!(AeronImageFragmentAssembler, &image, false);
    check!(AeronImageControlledFragmentAssembler, &image, true);
}
