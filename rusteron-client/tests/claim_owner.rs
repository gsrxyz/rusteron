//! A shared Rust claim owner passed to native C claim, commit and abort calls.
use rusteron_client::*;
use rusteron_media_driver::{AeronThreadingMode, testing::EmbeddedDriver};
use std::time::{Duration, Instant};

#[test]
fn claim_owner_clones_keep_native_claim_storage_live() {
    let timeout = Duration::from_secs(30);
    let path = std::env::temp_dir().join(format!(
        "rusteron-claim-owner-{}-{}",
        std::process::id(),
        Aeron::nano_clock()
    ));
    let driver = EmbeddedDriver::launch_with(|context| {
        context.set_dir(&path.to_string_lossy().into_c_string())?;
        context.set_threading_mode(AeronThreadingMode::Shared)?;
        context.set_ipc_term_buffer_length(1024 * 1024)?;
        context.set_ipc_mtu_length(4096)?;
        Ok(())
    })
    .unwrap();
    let client = Aeron::connect_dir(driver.dir()).unwrap();
    let publication = client.add_exclusive_publication(c"aeron:ipc", 7497, timeout).unwrap();
    let subscription = client
        .add_subscription(c"aeron:ipc", 7497, Handlers::NONE, Handlers::NONE, timeout)
        .unwrap();
    let deadline = Instant::now() + timeout;
    while !publication.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    for size in [32, 256, 1408] {
        let data = vec![size as u8; size];
        for abort in [false, true] {
            let claim = AeronBufferClaim::default();
            let retained = claim.clone();
            let pointer = claim.get_inner();
            drop(claim);
            loop {
                match publication.try_claim(size, &retained) {
                    Ok(_) => break,
                    Err(AeronOfferError::AdminAction | AeronOfferError::BackPressured) => {
                        assert!(Instant::now() < deadline);
                        std::thread::yield_now();
                    }
                    Err(error) => panic!("{error}"),
                }
            }
            assert_eq!(retained.get_inner(), pointer);
            // SAFETY: successful native claim grants size writable payload bytes.
            unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), (*pointer).data, size) };
            let final_owner = retained.clone();
            drop(retained);
            if abort {
                final_owner.abort().unwrap();
                while publication.offer(&data).is_err() {
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
            } else {
                final_owner.commit().unwrap();
            }
            drop(final_owner);
            let mut received = false;
            while !received {
                subscription
                    .poll_fn(
                        |bytes, _| {
                            assert_eq!(bytes, data);
                            assert!(!received);
                            received = true;
                        },
                        1,
                    )
                    .unwrap();
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
        }
    }
}
