//! Native response polling without a Java process or Archive handshake.
use rusteron_archive::bindings::*;
use rusteron_archive::*;
use rusteron_media_driver::{AeronThreadingMode, testing::EmbeddedDriver};
use std::ptr::null_mut;
use std::time::{Duration, Instant};

pub const SESSION: i64 = 42;
pub const TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Default)]
struct Parts {
    publication: *mut aeron_exclusive_publication_t,
    proxy: *mut aeron_archive_proxy_t,
    control: *mut aeron_archive_control_response_poller_t,
    descriptors: *mut aeron_archive_recording_descriptor_poller_t,
    subscriptions: *mut aeron_archive_recording_subscription_descriptor_poller_t,
}
impl Drop for Parts {
    fn drop(&mut self) {
        // SAFETY: each non-null pointer owns one native allocation. A proxy owns
        // its publication. Successful Archive construction transfers all parts.
        unsafe {
            if !self.proxy.is_null() {
                aeron_archive_proxy_delete(self.proxy);
            } else if !self.publication.is_null() {
                aeron_exclusive_publication_close(self.publication, None, null_mut());
            }
            if !self.control.is_null() {
                aeron_archive_control_response_poller_close(self.control);
            }
            if !self.descriptors.is_null() {
                aeron_archive_recording_descriptor_poller_close(self.descriptors);
            }
            if !self.subscriptions.is_null() {
                aeron_archive_recording_subscription_descriptor_poller_close(self.subscriptions);
            }
        }
    }
}

pub struct NativeArchive {
    pointer: *mut aeron_archive_t,
    pub responses: AeronExclusivePublication,
    _subscription: AeronSubscription,
    _context: AeronArchiveContext,
    _client: Aeron,
    _driver: EmbeddedDriver,
}
impl NativeArchive {
    pub fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "rusteron-native-archive-{}-{}-{id}",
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
        let responses = client.add_exclusive_publication(c"aeron:ipc", 7497, TIMEOUT).unwrap();
        let subscription = client
            .add_subscription(c"aeron:ipc", 7497, Handlers::NONE, Handlers::NONE, TIMEOUT)
            .unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while !responses.is_connected() || !subscription.is_connected() {
            assert!(Instant::now() < deadline, "response IPC did not connect");
            std::thread::yield_now();
        }
        let context = AeronArchiveContext::new().unwrap();
        context.set_aeron(&client).unwrap();
        let mut parts = Parts::default();
        // SAFETY: C constructors initialize their output pointers. The client,
        // context and subscription outlive the Archive. Parts cleans up on panic.
        let pointer = unsafe {
            let mut pending = null_mut();
            assert_eq!(
                aeron_async_add_exclusive_publication(
                    &raw mut pending,
                    client.get_inner(),
                    c"aeron:ipc".as_ptr(),
                    7498
                ),
                0
            );
            while parts.publication.is_null() {
                assert!(aeron_async_add_exclusive_publication_poll(&raw mut parts.publication, pending) >= 0);
                assert!(Instant::now() < deadline, "request publication did not register");
                std::thread::yield_now();
            }
            assert_eq!(
                aeron_archive_proxy_create(&raw mut parts.proxy, context.get_inner(), parts.publication, 1),
                0
            );
            assert_eq!(
                aeron_archive_control_response_poller_create(&raw mut parts.control, subscription.get_inner(), 1),
                0
            );
            assert_eq!(
                aeron_archive_recording_descriptor_poller_create(
                    &raw mut parts.descriptors,
                    context.get_inner(),
                    subscription.get_inner(),
                    SESSION,
                    1
                ),
                0
            );
            assert_eq!(
                aeron_archive_recording_subscription_descriptor_poller_create(
                    &raw mut parts.subscriptions,
                    context.get_inner(),
                    subscription.get_inner(),
                    SESSION,
                    1
                ),
                0
            );
            let mut archive = null_mut();
            assert_eq!(
                aeron_archive_create(
                    &raw mut archive,
                    context.get_inner(),
                    parts.proxy,
                    subscription.get_inner(),
                    parts.control,
                    parts.descriptors,
                    parts.subscriptions,
                    SESSION,
                    1
                ),
                0
            );
            // Rust owns these two resources. Native close still owns and frees
            // the proxy, its separate request publication and all three pollers.
            (*archive).owns_ctx = false;
            (*archive).owns_control_response_subscription = false;
            parts.publication = null_mut();
            parts.proxy = null_mut();
            parts.control = null_mut();
            parts.descriptors = null_mut();
            parts.subscriptions = null_mut();
            archive
        };
        Self {
            pointer,
            responses,
            _subscription: subscription,
            _context: context,
            _client: client,
            _driver: driver,
        }
    }

    pub fn pointer(&self) -> *mut aeron_archive_t {
        self.pointer
    }

    pub fn offer(&self, bytes: &[u8]) {
        let deadline = Instant::now() + TIMEOUT;
        while self.responses.offer(bytes).is_err() {
            assert!(Instant::now() < deadline, "response publication was back pressured");
            std::thread::yield_now();
        }
    }
}
impl Drop for NativeArchive {
    fn drop(&mut self) {
        // SAFETY: the Archive owns its native children. All Rust dependencies
        // stay live until native close returns.
        assert_eq!(unsafe { aeron_archive_close(self.pointer) }, 0);
    }
}

pub fn response(session: i64, message: &[u8]) -> Vec<u8> {
    // SBE ControlResponse, schema 101 version 14. The native C poller decodes it.
    let mut bytes = Vec::with_capacity(44 + message.len());
    for value in [32u16, 1, 101, 14] {
        bytes.extend(value.to_le_bytes());
    }
    for value in [session, 7, 10] {
        bytes.extend(value.to_le_bytes());
    }
    bytes.extend(1i32.to_le_bytes());
    bytes.extend(0i32.to_le_bytes());
    bytes.extend(u32::try_from(message.len()).unwrap().to_le_bytes());
    bytes.extend(message);
    bytes
}
