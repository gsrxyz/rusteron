//! Retained image clones keep their subscription and client alive through release.
use rusteron_client::*;
use rusteron_media_driver::{AeronThreadingMode, testing::EmbeddedDriver};
use std::time::{Duration, Instant};

#[test]
fn retained_image_clones_read_after_the_subscription_and_client_handles_drop() {
    let timeout = Duration::from_secs(30);
    let driver = EmbeddedDriver::launch_with(|context| {
        context.set_threading_mode(AeronThreadingMode::Shared)?;
        context.set_ipc_term_buffer_length(64 * 1024)?;
        context.set_ipc_mtu_length(4096)?;
        Ok(())
    })
    .unwrap();
    let context = AeronContext::new().unwrap();
    context.set_dir(&driver.dir().into_c_string()).unwrap();
    context.set_idle_strategy_kind(AeronIdleStrategyKind::Yielding).unwrap();
    let client = Aeron::new(&context).unwrap();
    client.start().unwrap();
    let publication = client.add_exclusive_publication(c"aeron:ipc", 7517, timeout).unwrap();
    let subscription = client
        .add_subscription(c"aeron:ipc", 7517, Handlers::NONE, Handlers::NONE, timeout)
        .unwrap();
    let deadline = Instant::now() + timeout;
    while !publication.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let original = subscription.image_at_index(0).unwrap();
    let image = original.clone();
    let by_session = subscription
        .image_by_session_id(publication.session_id().unwrap())
        .unwrap();
    assert_eq!(image.get_inner(), by_session.get_inner());
    drop(original);
    subscription.close().unwrap();
    drop(client);
    drop(context);
    for size in [32, 256, 1408] {
        let payload = vec![size as u8; size];
        let deadline = Instant::now() + timeout;
        while publication.offer(&payload).is_err() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let mut received = 0;
        while received == 0 {
            image
                .poll_fn(
                    |bytes, header| {
                        assert_eq!(bytes, payload);
                        let values = AeronHeaderValues::default();
                        let remaining = values.clone();
                        drop(values);
                        header.values(&remaining).unwrap();
                        assert_eq!(remaining.frame().stream_id(), 7517);
                        received += 1;
                    },
                    1,
                )
                .unwrap();
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert_eq!(by_session.position(), image.position());
    }
    drop(image);
    assert!(!by_session.is_closed());
    drop(by_session);
}
