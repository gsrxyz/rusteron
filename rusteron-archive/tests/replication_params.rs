//! Replication parameters encoded by the native C proxy.
use rusteron_archive::bindings::*;
use rusteron_archive::*;
use rusteron_media_driver::{AeronThreadingMode, testing::EmbeddedDriver};
use std::time::{Duration, Instant};

#[test]
fn replication_builder_matches_native_wire_bytes_after_input_and_owner_drop() {
    let timeout = Duration::from_secs(if std::env::var_os("RUSTERON_VALGRIND").is_some() {
        90
    } else {
        30
    });
    let path = std::env::temp_dir().join(format!(
        "rusteron-replication-{}-{}",
        std::process::id(),
        Aeron::nano_clock()
    ));
    let driver = EmbeddedDriver::launch_with(|context| {
        context.set_dir(&path.to_string_lossy().into_c_string())?;
        context.set_threading_mode(AeronThreadingMode::Shared)?;
        context.set_ipc_term_buffer_length(1024 * 1024)?;
        context.set_ipc_mtu_length(8192)?;
        Ok(())
    })
    .unwrap();
    let client = Aeron::connect_dir(driver.dir()).unwrap();
    let publication = client.add_exclusive_publication(c"aeron:ipc", 7499, timeout).unwrap();
    let subscription = client
        .add_subscription(c"aeron:ipc", 7499, Handlers::NONE, Handlers::NONE, timeout)
        .unwrap();
    let deadline = Instant::now() + timeout;
    while !publication.is_connected() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let context = AeronArchiveContext::new().unwrap();
    context.set_aeron(&client).unwrap();
    let proxy = AeronArchiveProxy::new(&context, &publication, 1).unwrap();
    proxy.set_control_session_id(42).unwrap();
    for text in [
        "".to_owned(),
        "x".repeat(32),
        "x".repeat(256),
        "x".repeat(1408),
        "é☃🦀".repeat(32),
    ] {
        for fields in [0, 1, 4] {
            let mut builder = {
                let input = "z".repeat(if fields == 4 { text.len() + 32 } else { text.len() / 2 });
                let mut builder = AeronArchiveReplicationParams::builder()
                    .stop_position(4096)
                    .extend_recording(17);
                if fields > 0 {
                    builder = builder.live_destination(&input);
                }
                if fields == 4 {
                    builder = builder
                        .replication_channel(&input)
                        .src_response_channel(&input)
                        .encoded_credentials(&input);
                }
                builder
            };
            if fields > 0 {
                builder = builder.live_destination(&text);
            }
            if fields == 4 {
                builder = builder
                    .replication_channel(&text)
                    .src_response_channel(&text)
                    .encoded_credentials(&text);
            }
            let builder_copy = builder.clone();
            let owned = builder_copy.build().unwrap();
            let params = AeronArchiveReplicationParams::clone(&owned);
            drop(owned);
            let text = std::ffi::CString::new(text.clone()).unwrap();
            let mut credentials = aeron_archive_encoded_credentials_t {
                data: text.as_ptr(),
                length: text.to_bytes().len() as u32,
            };
            let mut native = aeron_archive_replication_params_t::default();
            // SAFETY: C initializes the live native struct. Its strings stay live through encoding.
            unsafe { assert_eq!(aeron_archive_replication_params_init(&raw mut native), 0) };
            native.stop_position = 4096;
            native.dst_recording_id = 17;
            if fields > 0 {
                native.live_destination = text.as_ptr();
            }
            if fields == 4 {
                native.replication_channel = text.as_ptr();
                native.src_response_channel = text.as_ptr();
                native.encoded_credentials = &raw mut credentials;
            }
            let mut received = Vec::new();
            for api in 0..3 {
                let deadline = Instant::now() + timeout;
                loop {
                    let sent = if api == 0 {
                        // SAFETY: the proxy and native parameters remain live until this call returns.
                        unsafe {
                            aeron_archive_proxy_replicate(
                                proxy.get_inner(),
                                123,
                                456,
                                101,
                                c"aeron:ipc".as_ptr(),
                                &raw mut native,
                            )
                        }
                    } else if api == 1 {
                        proxy.replicate(123, 456, 101, c"aeron:ipc", &params)
                    } else {
                        builder
                            .with_params(|params| proxy.replicate(123, 456, 101, c"aeron:ipc", params))
                            .unwrap()
                    };
                    if sent {
                        break;
                    }
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
                while received.len() < api + 1 {
                    subscription
                        .poll_fn(|bytes, _| received.push(bytes.to_vec()), 1)
                        .unwrap();
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
            }
            assert_eq!(
                received[0],
                received[1],
                "field count {fields}, text bytes {}",
                text.to_bytes().len()
            );
            assert_eq!(received[0], received[2], "scoped params must match native C");
        }
    }
}
