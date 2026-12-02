
impl<S: ResourceStorage<aeron_t>> Aeron<S> {
    #[inline]
    unsafe fn update_client_handler<H: ResourceHandleExt>(
        &self,
        pair: &H,
        retain: bool,
        name: &str,
        call: unsafe extern "C" fn(*mut aeron_t, *mut H::Native) -> i32,
    ) -> Result<i32, AeronCError>
    where
        SharedResource: AcceptHandleDependency<H::Native>,
    {
        if retain {
            let owner = self
                .inner
                .as_owned()
                .ok_or_else(|| AeronCError::with_message(-1, "callback registration requires an owning client"))?;
            // A failed add can still be queued in C. Retain before submitting it.
            owner.add_handle_dependency(pair);
        }
        // SAFETY: the caller guarantees conductor progress before the native timeout.
        let result = unsafe { call(self.get_inner(), pair.resource().get()) };
        #[cfg(feature = "log-c-bindings")]
        log::info!(
            "{name}({:p}, {:p}) -> {result}",
            self.get_inner(),
            pair.resource().get()
        );
        if result < 0 {
            Err(AeronCError::from_code(result))
        } else {
            Ok(result)
        }
    }

    /// Adds a handler for available counters.
    /// The client retains the handler until cleanup, including when C returns an error.
    ///
    /// # Safety
    /// The conductor must process this command before the driver timeout. Aeron C
    /// leaves a pointer to a stack command queued on timeout. Use conductor invoker
    /// mode for synchronous processing. Keep the client live throughout the call.
    #[inline]
    pub unsafe fn add_available_counter_handler(&self, pair: &AeronAvailableCounterPair) -> Result<i32, AeronCError> {
        // SAFETY: the caller guarantees the native command completes before timeout.
        unsafe {
            self.update_client_handler(
                pair,
                true,
                stringify!(aeron_add_available_counter_handler),
                aeron_add_available_counter_handler,
            )
        }
    }

    /// Removes a handler for available counters.
    /// Removal keeps Rust's retained handler alive until client cleanup.
    ///
    /// # Safety
    /// The conductor must process this command before the driver timeout. Aeron C
    /// leaves a pointer to a stack command queued on timeout. Use conductor invoker
    /// mode for synchronous processing. Keep the client live throughout the call.
    #[inline]
    pub unsafe fn remove_available_counter_handler(
        &self,
        pair: &AeronAvailableCounterPair,
    ) -> Result<i32, AeronCError> {
        // SAFETY: the caller guarantees the native command completes before timeout.
        unsafe {
            self.update_client_handler(
                pair,
                false,
                stringify!(aeron_remove_available_counter_handler),
                aeron_remove_available_counter_handler,
            )
        }
    }

    /// Adds a handler for unavailable counters.
    /// The client retains the handler until cleanup, including when C returns an error.
    ///
    /// # Safety
    /// The conductor must process this command before the driver timeout. Aeron C
    /// leaves a pointer to a stack command queued on timeout. Use conductor invoker
    /// mode for synchronous processing. Keep the client live throughout the call.
    #[inline]
    pub unsafe fn add_unavailable_counter_handler(
        &self,
        pair: &AeronUnavailableCounterPair,
    ) -> Result<i32, AeronCError> {
        // SAFETY: the caller guarantees the native command completes before timeout.
        unsafe {
            self.update_client_handler(
                pair,
                true,
                stringify!(aeron_add_unavailable_counter_handler),
                aeron_add_unavailable_counter_handler,
            )
        }
    }

    /// Removes a handler for unavailable counters.
    /// Removal keeps Rust's retained handler alive until client cleanup.
    ///
    /// # Safety
    /// The conductor must process this command before the driver timeout. Aeron C
    /// leaves a pointer to a stack command queued on timeout. Use conductor invoker
    /// mode for synchronous processing. Keep the client live throughout the call.
    #[inline]
    pub unsafe fn remove_unavailable_counter_handler(
        &self,
        pair: &AeronUnavailableCounterPair,
    ) -> Result<i32, AeronCError> {
        // SAFETY: the caller guarantees the native command completes before timeout.
        unsafe {
            self.update_client_handler(
                pair,
                false,
                stringify!(aeron_remove_unavailable_counter_handler),
                aeron_remove_unavailable_counter_handler,
            )
        }
    }

    /// Adds a handler for client close.
    /// The client retains the handler until cleanup, including when C returns an error.
    ///
    /// # Safety
    /// The conductor must process this command before the driver timeout. Aeron C
    /// leaves a pointer to a stack command queued on timeout. Use conductor invoker
    /// mode for synchronous processing. Keep the client live throughout the call.
    #[inline]
    pub unsafe fn add_close_handler(&self, pair: &AeronCloseClientPair) -> Result<i32, AeronCError> {
        // SAFETY: the caller guarantees the native command completes before timeout.
        unsafe { self.update_client_handler(pair, true, stringify!(aeron_add_close_handler), aeron_add_close_handler) }
    }

    /// Removes a handler for client close.
    /// Removal keeps Rust's retained handler alive until client cleanup.
    ///
    /// # Safety
    /// The conductor must process this command before the driver timeout. Aeron C
    /// leaves a pointer to a stack command queued on timeout. Use conductor invoker
    /// mode for synchronous processing. Keep the client live throughout the call.
    #[inline]
    pub unsafe fn remove_close_handler(&self, pair: &AeronCloseClientPair) -> Result<i32, AeronCError> {
        // SAFETY: the caller guarantees the native command completes before timeout.
        unsafe {
            self.update_client_handler(
                pair,
                false,
                stringify!(aeron_remove_close_handler),
                aeron_remove_close_handler,
            )
        }
    }
}

// SAFETY: The claim value stays inside its owner until the last handle drops.
unsafe impl NativeResource for aeron_buffer_claim_t {
    type Policy = LocalResource;
    type Pointer = CachedPointer<Self, InlineResourceValue<Self>>;
}

// SAFETY: Copied header values stay inside their owner and have no native cleanup.
unsafe impl NativeResource for aeron_header_values_t {
    type Policy = LocalResource;
    type Pointer = CachedPointer<Self, InlineResourceValue<Self>>;
}

// SAFETY: Native close frees builder entries without freeing the inline struct.
unsafe impl NativeResource for aeron_uri_string_builder_t {
    type Policy = LocalResource;
    type Pointer = ReloadPointer<InlineResourceValue<Self>>;
}

// SAFETY: The owner supplies a stable parse address and closes native URI parameters first.
unsafe impl NativeResource for aeron_uri_t {
    type Policy = LocalResource;
    type Pointer = ReloadPointer<InlineResourceValue<Self>>;
}

// code here is included in all modules and extends generated classes
pub static AERON_IPC_STREAM: &std::ffi::CStr = c"aeron:ipc";

/// Max buffer parts accepted by [`AeronPublication::offer_parts`] /
/// [`AeronExclusivePublication::offer_parts`]. The `aeron_iovec_t` array is
/// built on the stack, so it has a fixed capacity. Use the raw `offerv` with
/// your own iovec array for larger gathers.
pub const MAX_OFFER_PARTS: usize = 8;

/// A borrowed buffer in the native vector layout.
/// Construct an array once and reuse it with a publication's `offer_vectored`.
/// The buffers remain borrowed for as long as the vectors are used.
#[repr(transparent)]
#[derive(Clone, Copy, Debug)]
pub struct AeronIoSlice<'a> {
    native: aeron_iovec_t,
    _buffer: std::marker::PhantomData<&'a [u8]>,
}

impl<'a> AeronIoSlice<'a> {
    #[inline]
    pub const fn new(buffer: &'a [u8]) -> Self {
        Self {
            native: aeron_iovec_t { iov_base: buffer.as_ptr().cast_mut(), iov_len: buffer.len() },
            _buffer: std::marker::PhantomData,
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.native.iov_len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

// SAFETY: the lifetime keeps immutable byte slices borrowed. The native offer
// functions only read the vectors and their buffers during the call.
unsafe impl Send for AeronIoSlice<'_> {}
unsafe impl Sync for AeronIoSlice<'_> {}

impl AeronPublicationErrorValues {
    /// Borrow a publication error frame without taking ownership.
    ///
    /// # Safety
    /// `ptr` must point to a complete Aeron error frame, including the message
    /// storage required by `aeron_publication_error_values_copy`. The frame must
    /// remain live and unchanged for every use of the returned view.
    #[inline]
    pub unsafe fn from_ptr(ptr: *mut aeron_publication_error_values_t) -> Self {
        Self {
            inner: unsafe { Borrowed::new_unchecked(ptr) },
        }
    }

    /// Copy an empty-message error frame into inline storage.
    ///
    /// # Safety
    /// `value.error_message_length` must be zero. Inline storage cannot hold
    /// the trailing bytes that Aeron's copy function reads for a message.
    #[inline]
    pub unsafe fn from_native(
        value: aeron_publication_error_values_t,
    ) -> AeronPublicationErrorValues<Inline<aeron_publication_error_values_t>> {
        AeronPublicationErrorValues::from_resource(Inline::new(value))
    }

    /// Copy this error frame and its full message so it can outlive the callback.
    /// Aeron allocates the copy. Reading the borrowed frame does not allocate.
    pub fn try_to_owned(&self) -> Result<AeronPublicationErrorValuesOwned, AeronCError> {
        let ptr = ManagedCResource::initialise(|out| unsafe {
            aeron_publication_error_values_copy(out, self.get_inner())
        })?;
        // The native copy owns the full frame and message.
        Ok(AeronPublicationErrorValuesOwned(unsafe { Self::from_ptr(ptr) }))
    }
}

/// A publication error frame copied by [`AeronPublicationErrorValues::try_to_owned`].
pub struct AeronPublicationErrorValuesOwned(AeronPublicationErrorValuesRef);

impl AeronPublicationErrorValuesOwned {
    /// The full message as UTF-8. Invalid UTF-8 returns `"<invalid UTF-8>"`.
    /// Use [`Self::error_message_bytes`] to read the original bytes.
    pub fn error_message(&self) -> &str {
        std::str::from_utf8(self.error_message_bytes()).unwrap_or("<invalid UTF-8>")
    }

    /// The full message bytes.
    pub fn error_message_bytes(&self) -> &[u8] {
        let ptr = self.0.get_inner();
        // Aeron copied the trailing message. `error_message` marks its first byte.
        unsafe {
            std::slice::from_raw_parts(
                std::ptr::addr_of!((*ptr).error_message).cast::<u8>(),
                self.0.error_message_length() as usize,
            )
        }
    }
}

impl std::fmt::Debug for AeronPublicationErrorValuesOwned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronPublicationErrorValuesOwned")
            .field("registration_id", &self.registration_id())
            .field("session_id", &self.session_id())
            .field("stream_id", &self.stream_id())
            .field("error_code", &self.error_code())
            .field("error_message", &self.error_message())
            .finish()
    }
}

impl std::fmt::Display for AeronPublicationErrorValuesOwned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "publication error {} (registration {})",
            self.error_code(),
            self.registration_id()
        )?;
        let message = self.error_message();
        if !message.is_empty() {
            write!(f, ": {message}")?;
        }
        Ok(())
    }
}

impl std::ops::Deref for AeronPublicationErrorValuesOwned {
    type Target = AeronPublicationErrorValuesRef;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// SAFETY: the copy holds immutable values and bytes. Aeron frees it with no thread affinity.
unsafe impl Send for AeronPublicationErrorValuesOwned {}
unsafe impl Sync for AeronPublicationErrorValuesOwned {}

impl Drop for AeronPublicationErrorValuesOwned {
    fn drop(&mut self) {
        unsafe { aeron_publication_error_values_delete(self.0.get_inner()) };
    }
}

// Threading policies and the shared-handle allowlist live in thread_safety.rs.

/// High-level connection state of a publication or subscription.
///
/// [`AeronPublication::status`] / [`AeronSubscription::status`] derive
/// `Disconnected` / `Connected` / `Closed` from the handle's `is_closed` /
/// `is_connected` flags. `BackPressured` is only observable at `offer` /
/// `try_claim` time (via the returned error) and is reported by
/// [`AeronStatus::from_error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AeronStatus {
    /// No publication/subscription image is currently connected.
    Disconnected,
    /// At least one image/publication is connected and the channel is usable.
    Connected,
    /// The publication is applying back-pressure; retry the offer shortly.
    BackPressured,
    /// The publication/subscription has been closed and is unusable.
    Closed,
}

impl AeronStatus {
    /// Derive a status from an `offer` / `try_claim` error when it corresponds
    /// to a known transition (`BackPressured` / `Closed`). Returns `None` for
    /// errors that are not status-like (e.g. `MaxPositionExceeded`).
    pub const fn from_error(error: &AeronOfferError) -> Option<Self> {
        match error {
            AeronOfferError::BackPressured => Some(Self::BackPressured),
            AeronOfferError::Closed => Some(Self::Closed),
            AeronOfferError::NotConnected => Some(Self::Disconnected),
            _ => None,
        }
    }
}

/// Aeron's named idle strategies, as accepted by the context / media-driver
/// `set_*_idle_strategy` options (the C `aeron_idle_strategy_load` symbol table).
///
/// Strategy parameters are configured separately via `set_idle_strategy_init_args`:
/// - `Sleeping`: sleep period in nanoseconds (e.g. `"1000000"` = 1ms)
/// - `Backoff`: `maxSpins-maxYields-minParkNs-maxParkNs` (e.g. `"10-20-1000-1000000"`)
/// - Others: init args ignored
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AeronIdleStrategyKind {
    /// Sleep when idle (`"sleeping"`); period from the init args.
    Sleeping,
    /// Yield the OS thread when idle (`"yield"`).
    Yielding,
    /// Busy-spin (`"spin"`). Never sleeps or yields, and does not pin a core
    BusySpin,
    /// Never back off (`"noop"`).
    NoOp,
    /// Spin, then yield, then park with exponential backoff (`"backoff"`).
    /// The media driver's default. The client conductor defaults to `sleep-ns`
    Backoff,
}

impl AeronIdleStrategyKind {
    /// The name the C loader expects.
    pub const fn name(&self) -> &'static str {
        match self {
            AeronIdleStrategyKind::Sleeping => "sleeping",
            AeronIdleStrategyKind::Yielding => "yield",
            AeronIdleStrategyKind::BusySpin => "spin",
            AeronIdleStrategyKind::NoOp => "noop",
            AeronIdleStrategyKind::Backoff => "backoff",
        }
    }

    /// [`Self::name`] as a compile-time C string, so setters can pass it straight to
    /// the FFI with no runtime allocation.
    pub const fn name_c(&self) -> &'static std::ffi::CStr {
        match self {
            AeronIdleStrategyKind::Sleeping => c"sleeping",
            AeronIdleStrategyKind::Yielding => c"yield",
            AeronIdleStrategyKind::BusySpin => c"spin",
            AeronIdleStrategyKind::NoOp => c"noop",
            AeronIdleStrategyKind::Backoff => c"backoff",
        }
    }
}

impl AeronIdleStrategyKind {
    /// Default init args accepted by this strategy's loader (the C client validates the
    /// currently-set init args when the strategy is set, so they must be coherent):
    /// sleeping takes a period in ns; backoff takes `maxSpins-maxYields-minParkNs-maxParkNs`
    /// (hyphen-separated); the rest ignore init args.
    pub const fn default_init_args(&self) -> &'static str {
        match self {
            AeronIdleStrategyKind::Sleeping => "1000000",           // 1ms
            AeronIdleStrategyKind::Backoff => "10-20-1000-1000000", // aeron defaults
            _ => "",
        }
    }

    /// [`Self::default_init_args`] as a compile-time C string (no runtime allocation).
    pub const fn default_init_args_c(&self) -> &'static std::ffi::CStr {
        match self {
            AeronIdleStrategyKind::Sleeping => c"1000000",           // 1ms
            AeronIdleStrategyKind::Backoff => c"10-20-1000-1000000", // aeron defaults
            _ => c"",
        }
    }
}

impl Aeron {
    /// Connect to a media driver in one call: context, client, and conductor start.
    ///
    /// `dir` is the media driver directory (`None` uses the aeron default). For tuned
    /// setups with custom error handlers, driver timeout or idle strategy, build the
    /// [`AeronContext`] yourself and use [`Aeron::new`].
    /// Aeron's default error handler exits the process on a fatal error. To recover
    /// instead, install your own handler on the context
    pub fn connect(dir: Option<&str>) -> Result<Aeron, AeronCError> {
        let ctx = AeronContext::new()?;
        if let Some(dir) = dir {
            ctx.set_dir(&dir.into_c_string())?;
        }
        let aeron = Aeron::new(&ctx)?;
        aeron.start()?;
        Ok(aeron)
    }

    /// Connect to a media driver in the default aeron directory. Equivalent to
    /// [`Self::connect`]`(None)`, but reads more naturally at the call site.
    #[inline]
    pub fn connect_default() -> Result<Aeron, AeronCError> {
        Self::connect(None)
    }

    /// Connect to a media driver in `dir`. Equivalent to
    /// [`Self::connect`]`(Some(dir))`.
    #[inline]
    pub fn connect_dir(dir: &str) -> Result<Aeron, AeronCError> {
        Self::connect(Some(dir))
    }
}

// Aeron uses signed nanosecond clocks even where its context setters accept u64
fn duration_to_nanos(value: std::time::Duration) -> Result<i64, AeronCError> {
    i64::try_from(value.as_nanos())
        .map_err(|_| AeronCError::with_message(-1, "duration exceeds Aeron's i64 nanosecond range"))
}

fn duration_to_millis(value: std::time::Duration) -> Result<u64, AeronCError> {
    let millis = value.as_nanos().div_ceil(1_000_000);
    if millis > (i64::MAX / 1_000_000) as u128 {
        return Err(AeronCError::with_message(
            -1,
            "rounded duration exceeds Aeron's i64 nanosecond range",
        ));
    }
    Ok(millis as u64)
}

impl AeronContext {
    /// Typed variant of [`Self::set_idle_strategy`]: configures the conductor's idle
    /// strategy without stringly-typed names, setting coherent default init args
    /// (override afterwards with [`Self::set_idle_strategy_init_args`] if needed).
    ///
    /// This is how to make the conductor busier: [`Self::set_idle_sleep_duration_ns`] does
    /// not change its sleep once the context exists, only how often it checks timeouts.
    pub fn set_idle_strategy_kind(&self, kind: AeronIdleStrategyKind) -> Result<i32, AeronCError> {
        self.set_idle_strategy_init_args(kind.default_init_args_c())?;
        self.set_idle_strategy(kind.name_c())
    }
}

/// **Counters and Control (CnC) file** is the shared-memory interface between the
/// media driver and its clients.
///
/// The CnC file contains:
/// - **Counters**: stream positions, recording positions, liveness indicators,
///   and application-defined counters.
/// - **Error log**: distinct driver errors with observation counts and timestamps.
/// - **To-driver / to-clients** command buffers.
///
/// `AeronCnc` is a read-only view of the CnC file. Use it to inspect driver
/// state, dump counters, or read the error log. Loss reports are in the separate
/// `loss-report.dat` file, read with `loss_reporter_read`
///
/// # Two access patterns
///
/// [`Self::read`] opens the CnC file, runs a closure, then closes it. Use it for
/// one-shot queries
///
/// [`Self::open`] returns an owning handle that keeps the file mapped until drop.
/// Use it for repeated queries
impl AeronCnc {
    /// Open the CnC file, run `handler`, then close it. Accepts `&CStr` so `c""`
    /// literals work directly
    #[inline]
    pub fn read(aeron_dir: &std::ffi::CStr, mut handler: impl FnMut(&mut AeronCncRef)) -> Result<(), AeronCError> {
        let cnc = ManagedCResource::initialise(move |cnc| unsafe { aeron_cnc_init(cnc, aeron_dir.as_ptr(), 0) })?;
        // Close on unwind too, so a panicking handler does not leak the mapped file
        struct CloseOnDrop(*mut aeron_cnc_t);
        impl Drop for CloseOnDrop {
            fn drop(&mut self) {
                unsafe { aeron_cnc_close(self.0) };
            }
        }
        let _close = CloseOnDrop(cnc);
        let mut cnc = unsafe { AeronCnc::from_ptr(cnc) };
        handler(&mut cnc);
        Ok(())
    }

    /// Open the CnC file and return an **owned handle** you can store and poll
    /// repeatedly (e.g. a monitoring loop). Allocates the resource wrapper on
    /// the heap; closed on drop. Accepts `&CStr` so `c""` literals work.
    #[inline]
    pub fn open(aeron_dir: &std::ffi::CStr) -> Result<AeronCnc, AeronCError> {
        let resource = ManagedCResource::<aeron_cnc_t>::new(
            move |cnc| unsafe { aeron_cnc_init(cnc, aeron_dir.as_ptr(), 0) },
            Some(Box::new(move |cnc| unsafe {
                aeron_cnc_close(*cnc);
                0
            })),
            false,
        )?;

        let result = Self {
            inner: CResource::new(ResourceRef::new(resource)),
        };
        Ok(result)
    }
}
impl<S: ResourceStorage<aeron_cnc_t>> AeronCnc<S> {
    #[doc = " Gets the timestamp of the last heartbeat sent to the media driver from any client.\n\n @param aeron_cnc to query\n @return last heartbeat timestamp in ms."]
    #[inline]
    pub fn get_to_driver_heartbeat_ms(&self) -> Result<i64, AeronCError> {
        unsafe {
            let timestamp = aeron_cnc_to_driver_heartbeat(self.get_inner());
            if timestamp >= 0 {
                return Ok(timestamp);
            } else {
                return Err(AeronCError::from_code(timestamp as i32));
            }
        }
    }
}

impl<S: ResourceStorage<aeron_header_t>> AeronHeader<S> {
    /// The image for this header, borrowed for the header's lifetime.
    pub fn image(&self) -> Option<Ref<'_, AeronImage>> {
        let ptr = self.context();
        if ptr.is_null() {
            None
        } else {
            // SAFETY: image polls set the context to the image (aeron_image.c) and the fragment
            // assembler copies it (aeron_fragment_assembler.h), so non-null is always an image
            Some(Ref::new(unsafe { AeronImage::from_ptr(ptr as *mut aeron_image_t) }))
        }
    }

    /// The fragment's data frame, read in place; `None` for a null header.
    #[inline]
    fn frame_values(&self) -> Option<&aeron_data_header_t> {
        // SAFETY: `aeron_header_t` (aeron_image.h) starts with its `aeron_data_header_t *frame`,
        // which stays valid for the handler call; rusteron-client's
        // `aeron_claim_commit_roundtrip_is_received` test catches a layout change.
        unsafe { self.get_inner().cast::<*const aeron_data_header_t>().as_ref()?.as_ref() }
    }

    /// Session id of this fragment, or `None` if Aeron could not read the header.
    #[inline]
    pub fn session_id(&self) -> Option<i32> {
        self.frame_values().map(|f| f.session_id)
    }

    /// Stream id of this fragment, or `None` if Aeron could not read the header.
    #[inline]
    pub fn stream_id(&self) -> Option<i32> {
        self.frame_values().map(|f| f.stream_id)
    }

    /// Reserved value of this fragment, or `None` if Aeron could not read the header. A
    /// sender can stamp a timestamp here (see [`AeronClaim::set_reserved_value`]) so the
    /// receiver can measure end-to-end latency.
    #[inline]
    pub fn reserved_value(&self) -> Option<i64> {
        self.frame_values().map(|f| f.reserved_value)
    }

    /// Term id of this fragment, or `None` if Aeron could not read the header.
    #[inline]
    pub fn term_id(&self) -> Option<i32> {
        self.frame_values().map(|f| f.term_id)
    }

    /// Term offset of this fragment, or `None` if Aeron could not read the header.
    #[inline]
    pub fn term_offset(&self) -> Option<i32> {
        self.frame_values().map(|f| f.term_offset)
    }
}

impl AeronCncMetadata {
    #[inline]
    /// allocates on heap
    pub fn load_from_file(aeron_dir: &str) -> Result<Self, AeronCError> {
        let aeron_dir = std::ffi::CString::new(aeron_dir).map_err(|_| AeronCError::from_code(-1))?;
        // Shared between init and cleanup so the mapping populated by
        // aeron_cnc_map_existing_file_and_load_metadata stays live for aeron_unmap on drop.
        let mapped_file = std::rc::Rc::new(std::cell::RefCell::new(aeron_mapped_file_t {
            addr: std::ptr::null_mut(),
            length: 0,
        }));
        let mapped_file_for_cleanup = mapped_file.clone();
        let resource = ManagedCResource::<aeron_cnc_metadata_t>::new(
            move |ctx| {
                let mut g = mapped_file.borrow_mut();
                let result = unsafe {
                    aeron_cnc_map_existing_file_and_load_metadata(
                        aeron_dir.as_ptr(),
                        &mut *g as *mut aeron_mapped_file_t,
                        ctx,
                    )
                };
                if result == aeron_cnc_load_result_t::AERON_CNC_LOAD_SUCCESS {
                    1
                } else {
                    -1
                }
            },
            Some(Box::new(move |_ctx| {
                let mut g = mapped_file_for_cleanup.borrow_mut();
                unsafe { aeron_unmap(&mut *g as *mut aeron_mapped_file_t) };
                0
            })),
            false,
        )?;

        let result = Self {
            inner: CResource::new(ResourceRef::new(resource)),
        };
        Ok(result)
    }

    #[inline]
    /// allocates on stack
    pub fn read_from_file(
        aeron_dir: &std::ffi::CString,
        mut handler: impl FnMut(&AeronCncMetadataRef),
    ) -> Result<(), AeronCError> {
        let mut mapped_file = aeron_mapped_file_t {
            addr: std::ptr::null_mut(),
            length: 0,
        };
        let ctx = ManagedCResource::initialise(move |ctx| {
            let result = unsafe {
                aeron_cnc_map_existing_file_and_load_metadata(
                    aeron_dir.as_ptr(),
                    &mut mapped_file as *mut aeron_mapped_file_t,
                    ctx,
                )
            };
            if result == aeron_cnc_load_result_t::AERON_CNC_LOAD_SUCCESS {
                1
            } else {
                -1
            }
        })?;

        let result = unsafe { AeronCncMetadata::from_ptr(ctx) };

        handler(&result);
        unsafe { aeron_unmap(&mut mapped_file as *mut aeron_mapped_file_t) };
        Ok(())
    }
}

unsafe extern "C" fn rusteron_image_visitor<F: FnMut(&AeronImageRef)>(
    image: *mut aeron_image_t,
    clientd: *mut ::std::os::raw::c_void,
) {
    let f = &mut *(clientd as *mut F);
    let image = unsafe { AeronImage::from_ptr(image) };
    // caught so C can release the image list refcount, then raised by for_each_image
    catch_panic((), || f(&image));
}

/// Shared polling loop for the `add_destination`/`remove_destination[_by_id]` blocking
/// convenience wrappers on `AeronSubscription`/`AeronPublication`/`AeronExclusivePublication`.
///
/// Returns C errors, such as an invalid destination URI, as `Err` immediately.
/// Returns [`AeronErrorType::TimedOut`] if the operation remains pending until
/// `timeout` elapses.
fn poll_destination_op_to_completion<C: std::fmt::Debug>(
    client: &Aeron,
    result: &AeronAsyncDestination,
    timeout: std::time::Duration,
    context: C,
) -> Result<(), AeronCError> {
    let invoker = client.uses_agent_invoker();
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if invoker {
            client.main_do_work()?;
        }
        match result.aeron_subscription_async_destination_poll() {
            Ok(v) if v > 0 => {
                let _ = result.inner.close_resource();
                return Ok(());
            }
            Ok(_) => {
                // still pending, keep polling until deadline
            }
            Err(e) => {
                let _ = result.inner.close_resource();
                log::error!("async destination op failed for {context:?} {result:?}: {e:?}");
                return Err(e);
            }
        }
        if std::time::Instant::now() >= deadline {
            log::error!("failed async poll for {context:?} {result:?}");
            return Err(AeronErrorType::TimedOut.into());
        }
        #[cfg(debug_assertions)]
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

impl<S: ResourceStorage<aeron_t>> Aeron<S> {
    /// Whether this client's conductor runs only in [`Self::main_do_work`], so blocking
    /// helpers must call it while they wait.
    #[inline]
    fn uses_agent_invoker(&self) -> bool {
        self.context().get_use_conductor_agent_invoker()
    }
}

impl AeronSubscription {
    /// A retained image handle for `index`, or `None` when no such image exists.
    ///
    /// The returned [`AeronImage`] releases the image when it drops. Until then the image
    /// stays valid even once it becomes unavailable: [`AeronImage::is_closed`] turns true,
    /// polling reads nothing more, and its log buffer stays mapped. The image keeps the
    /// native subscription open, so [`Self::close`] waits for the image to drop
    ///
    /// Each call returns a new handle, and every handle to the same image shares one position
    /// with the subscription, which the borrow checker cannot see. Do not poll one handle
    /// inside a poll of another handle to the same image or of its subscription, and do not
    /// keep polling it on this thread after the subscription moves to another thread. Either
    /// one races on the image position and can deliver fragments twice. Aeron Java and C++
    /// do not check for this either
    ///
    /// The image is one publisher session: a publisher that reconnects with a new session
    /// is a new image, so poll the subscription, or fetch the new image, to follow it. To
    /// keep an image passed to an image callback, whose arguments are valid only during the
    /// call, retain it here (or with [`Self::image_by_session_id`]) on your own subscription.
    pub fn image_at_index(&self, index: usize) -> Option<AeronImage> {
        let image = unsafe { aeron_subscription_image_at_index(self.get_inner(), index) };
        self.wrap_retained_image(image)
    }

    /// A retained image handle for `session_id`, or `None` when no such image exists.
    /// Same automatic-release semantics as [`Self::image_at_index`].
    pub fn image_by_session_id(&self, session_id: i32) -> Option<AeronImage> {
        let image = unsafe { aeron_subscription_image_by_session_id(self.get_inner(), session_id) };
        self.wrap_retained_image(image)
    }

    /// Use an image during this closure without allocating a retained Rust handle.
    /// Calls the native indexed lookup and releases its image reference on return
    /// or panic. Use [`Self::image_at_index`] when the handle must outlive the closure.
    /// Its restrictions on polling aliases also apply here.
    #[inline]
    pub fn with_image_at_index<R>(&self, index: usize, f: impl FnOnce(&AeronImageRef) -> R) -> Option<R> {
        // SAFETY: the subscription is live and native lookup retains a found image.
        let image = unsafe { aeron_subscription_image_at_index(self.get_inner(), index) };
        self.with_retained_image(image, f)
    }

    /// Use a session's image during this closure without allocating a Rust handle.
    /// The native lookup and release have the same semantics as [`Self::image_by_session_id`].
    /// The polling restrictions in [`Self::image_at_index`] also apply here.
    #[inline]
    pub fn with_image_by_session_id<R>(&self, session_id: i32, f: impl FnOnce(&AeronImageRef) -> R) -> Option<R> {
        // SAFETY: the subscription is live and native lookup retains a found image.
        let image = unsafe { aeron_subscription_image_by_session_id(self.get_inner(), session_id) };
        self.with_retained_image(image, f)
    }

    #[inline]
    fn with_retained_image<R>(&self, image: *mut aeron_image_t, f: impl FnOnce(&AeronImageRef) -> R) -> Option<R> {
        if image.is_null() {
            return None;
        }
        struct Release(*mut aeron_image_t);
        impl Drop for Release {
            fn drop(&mut self) {
                // SAFETY: this guard owns one reference returned by native lookup.
                unsafe { aeron_image_release(self.0) };
            }
        }
        let _release = Release(image);
        // SAFETY: native lookup retained image, and the subscription borrow keeps
        // its parent alive. The non-clonable wrapper cannot escape the closure.
        let borrowed = unsafe { AeronImage::from_ptr(image) };
        Some(f(&borrowed))
    }

    fn wrap_retained_image(&self, image: *mut aeron_image_t) -> Option<AeronImage> {
        if image.is_null() {
            return None;
        }
        let resource = CResource::new(ResourceRef::new(ManagedCResource::with_pointer(
            image,
            Some(Box::new(|ctx| unsafe { aeron_image_release(*ctx) })),
            false,
        )));
        resource.add_handle_dependency(self);
        Some(AeronImage { inner: resource.into() })
    }

    /// Borrow-scoped iteration over the current images, with zero retain/release bookkeeping.
    /// The borrowed [`AeronImage`] is only valid inside the closure; call
    /// [`Self::image_at_index`] / [`Self::image_by_session_id`] for a handle that outlives it.
    pub fn for_each_image<F: FnMut(&AeronImageRef)>(&self, mut f: F) {
        unsafe {
            aeron_subscription_for_each_image(
                self.get_inner(),
                Some(rusteron_image_visitor::<F>),
                &mut f as *mut _ as *mut ::std::os::raw::c_void,
            )
        }
        resume_caught_panic();
    }

}

impl<S: ResourceStorage<aeron_uri_t>> AeronUri<S> {
    /// Parse the first `uri_length` bytes of a channel URI.
    #[inline]
    pub fn parse(&self, uri_length: usize, uri: &std::ffi::CStr) -> Result<i32, AeronCError> {
        if uri_length > uri.to_bytes().len() {
            return Err(AeronCError::with_message(-1, "URI length exceeds the supplied string"));
        }
        // SAFETY: C receives initialized URI storage and a bounded input string.
        let result = unsafe { aeron_uri_parse(uri_length, uri.as_ptr(), self.get_inner()) };
        if result < 0 {
            Err(AeronCError::from_code(result))
        } else {
            Ok(result)
        }
    }
}

impl AeronUri {
    /// Parse a URI in temporary storage and borrow it for the closure.
    /// Native C parses and closes the URI. Cleanup also runs if the closure panics.
    /// The parsed URI cannot leave the closure because its pointers refer into
    /// the temporary storage.
    #[inline]
    pub fn with_parsed<R>(uri: &std::ffi::CStr, f: impl FnOnce(&AeronUriRef) -> R) -> Result<R, AeronCError> {
        struct Close(*mut aeron_uri_t);
        impl Drop for Close {
            #[inline]
            fn drop(&mut self) {
                // SAFETY: parse initialized the URI and its storage is still live.
                unsafe { aeron_uri_close(self.0) };
            }
        }
        // Initialize the full buffer because generated getters can read it all.
        let mut native = std::mem::MaybeUninit::<aeron_uri_t>::zeroed();
        // SAFETY: C receives the complete input and writable native storage.
        let code = unsafe { aeron_uri_parse(uri.to_bytes().len(), uri.as_ptr(), native.as_mut_ptr()) };
        // Native parse resets the cleanup fields before it validates the input.
        let close = Close(native.as_mut_ptr());
        #[cfg(feature = "log-c-bindings")]
        log::info!("aeron_uri_parse({}) -> {code}", uri.to_bytes().len());
        if code < 0 {
            return Err(AeronCError::from_code(code));
        }
        // SAFETY: the storage does not move while the view or cleanup uses it.
        let view = unsafe { AeronUri::from_ptr(close.0) };
        Ok(f(&view))
    }
}

impl std::str::FromStr for AeronUriStringBuilder {
    type Err = AeronCError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let builder = AeronUriStringBuilder::default();
        with_uri_c_str(s, -1, |s| builder.init_on_string(s))?;
        Ok(builder)
    }
}

// AeronUriStringBuilder does not follow convention so manually adding Default method which calls close
impl Default for AeronUriStringBuilder {
    fn default() -> Self {
        // SAFETY: zeroed builder storage can be closed before native initialization.
        let native = unsafe { std::mem::zeroed() };
        Self {
            inner: CResource::owned_value_with_cleanup(
                native,
                Some(Box::new(|pointer| unsafe { aeron_uri_string_builder_close(*pointer) })),
            ),
        }
    }
}

impl AeronCError {
    /// Borrow the captured message or the current native thread's error buffer.
    /// # Safety
    /// If no message was captured, keep this thread alive and do not call native
    /// code that changes its error buffer until the returned text is no longer used.
    pub unsafe fn get_last_err_message(&self) -> &str {
        self.message().unwrap_or_else(|| unsafe { Aeron::errmsg() })
    }

    /// Copy the message into an owned string. This allocates for nonempty text.
    pub fn get_last_err_message_owned(&self) -> String {
        self.message().map(str::to_owned).unwrap_or_else(Aeron::errmsg_owned)
    }

    /// Read the message without a heap allocation. Native text is copied to the
    /// stack before the callback, so the callback can make other Aeron calls.
    pub fn with_last_err_message<R>(&self, callback: impl FnOnce(&str) -> R) -> R {
        match self.message() {
            Some(message) => callback(message),
            None => Aeron::with_errmsg(callback),
        }
    }

    /// Attach the current `aeron_errmsg()` text to this error (one allocation).
    /// Call at the error site when the error will be stored, logged later, or sent
    /// across threads. Otherwise `Display` reads the live buffer, which a later
    /// error can overwrite.
    #[cold]
    pub fn capture_errmsg(mut self) -> Self {
        if self.msg.is_none() {
            Aeron::with_errmsg(|message| self.msg = Some(message.to_owned().into()));
        }
        self
    }
}

impl std::fmt::Debug for AeronCError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.with_last_err_message(|message| f.debug_struct("AeronCError")
            .field("code", &self.code)
            .field("kind", &self.kind())
            .field("lastError", &message)
            .finish())
    }
}

impl std::fmt::Display for AeronCError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.with_last_err_message(|message| write!(
            f,
            "Aeron error {}: {:?} [lastError={}]",
            self.code,
            self.kind(),
            message
        ))
    }
}

impl std::error::Error for AeronCError {}

impl Aeron {
    /// Read this thread's native error message without a heap allocation.
    /// The stack copy stays valid if the callback changes the native error buffer.
    #[cold]
    #[inline(never)]
    pub fn with_errmsg<R>(callback: impl FnOnce(&str) -> R) -> R {
        let mut buffer = [std::mem::MaybeUninit::<u8>::uninit(); AERON_ERROR_MAX_TOTAL_LENGTH as usize];
        // SAFETY: aeron_errmsg returns this thread's live error buffer. No native
        // call or user callback occurs between reading and copying its bytes.
        let length = unsafe {
            let pointer = aeron_errmsg();
            if pointer.is_null() {
                0
            } else {
                let bytes = std::ffi::CStr::from_ptr(pointer).to_bytes();
                let length = bytes.len().min(buffer.len());
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.as_mut_ptr().cast::<u8>(), length);
                length
            }
        };
        // SAFETY: the first length bytes were initialized above. The callback
        // only borrows this local copy, not native memory.
        let bytes = unsafe { std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>(), length) };
        callback(std::str::from_utf8(bytes).unwrap_or(""))
    }
}

const PARSE_CSTR_ERROR_CODE: i32 = -132131;

impl AeronUriStringBuilder {
    /// Fresh builder for an `aeron:ipc` channel.
    pub fn ipc() -> Result<Self, AeronCError> {
        let builder = AeronUriStringBuilder::default();
        builder.init_new()?;
        builder.media(Media::Ipc)?;
        Ok(builder)
    }

    /// Fresh builder for an `aeron:udp` channel with the given `endpoint` (`host:port`).
    pub fn udp(endpoint: &str) -> Result<Self, AeronCError> {
        let builder = AeronUriStringBuilder::default();
        builder.init_new()?;
        builder.media(Media::Udp)?.endpoint(endpoint)?;
        Ok(builder)
    }

    /// Fresh builder for an `aeron:udp` multi-destination channel with the given
    /// `control` endpoint and [`ControlMode`] (`Dynamic` for MDC publications,
    /// `Manual` for MDS subscriptions/publications, `Response` for response channels).
    pub fn udp_control(control: &str, mode: ControlMode) -> Result<Self, AeronCError> {
        let builder = AeronUriStringBuilder::default();
        builder.init_new()?;
        builder.media(Media::Udp)?.control(control)?.control_mode(mode)?;
        Ok(builder)
    }

    /// Close previous builder state and run a re-init function.
    ///
    /// Closes the previous C builder state directly (reserving the cleanup
    /// closure for the final Drop), runs `f`, and re-arms the cleanup gate on
    /// success so ManagedCResource::Drop calls `aeron_uri_string_builder_close`
    /// on the new state.
    #[inline]
    fn reinit_run<F>(&self, log_msg: &str, f: F) -> Result<i32, AeronCError>
    where
        F: FnOnce(*mut aeron_uri_string_builder_t) -> i32,
    {
        if let Some(inner) = self.inner.as_owned() {
            if !inner.get_close_already_called() {
                unsafe {
                    aeron_uri_string_builder_close(inner.get());
                }
                inner.set_close_already_called(true);
            }
        }
        #[cfg(feature = "log-c-bindings")]
        log::info!("{}", log_msg);
        let result = unsafe { f(self.get_inner()) };
        if result < 0 {
            Err(AeronCError::from_code(result))
        } else {
            if let Some(inner) = self.inner.as_owned() {
                inner.set_close_already_called(false);
            }
            Ok(result)
        }
    }

    #[inline]
    #[doc = "Initialize a new AeronUriStringBuilder. If already initialized, it will close the previous builder to prevent memory leaks."]
    pub fn init_new(&self) -> Result<i32, AeronCError> {
        self.reinit_run("aeron_uri_string_builder_init_new(self.get_inner())", |ptr| unsafe {
            aeron_uri_string_builder_init_new(ptr)
        })
    }

    #[inline]
    #[doc = "Initialize AeronUriStringBuilder with an existing URI string. If already initialized, it will close the previous builder."]
    pub fn init_on_string(&self, uri: &std::ffi::CStr) -> Result<i32, AeronCError> {
        self.reinit_run(
            "aeron_uri_string_builder_init_on_string(self.get_inner(), uri)",
            |ptr| unsafe { aeron_uri_string_builder_init_on_string(ptr, uri.as_ptr()) },
        )
    }

}

impl<S: ResourceStorage<aeron_uri_string_builder_t>> AeronUriStringBuilder<S> {
    #[inline]
    pub fn build(&self, max_str_length: usize) -> Result<String, AeronCError> {
        let mut result = String::with_capacity(max_str_length);
        self.build_into(&mut result)?;
        Ok(result)
    }

    #[inline]
    pub fn put_str(&self, key: &std::ffi::CStr, value: &str) -> Result<&Self, AeronCError> {
        with_uri_c_str(value, PARSE_CSTR_ERROR_CODE, |value| self.put(key, value))?;
        Ok(self)
    }

    #[inline]
    pub fn build_into(&self, dst: &mut String) -> Result<(), AeronCError> {
        self.sprint_into(dst)?;
        Ok(())
    }

    /// Remove a key from the URI builder by setting it to null.
    ///
    /// # Example
    /// ```ignore
    /// let builder: AeronUriStringBuilder = "aeron:udp?endpoint=localhost:20121|tags=1,2".parse()?;
    /// builder.remove(c"tags")?;
    /// ```
    #[inline]
    pub fn remove(&self, key: &std::ffi::CStr) -> Result<i32, AeronCError> {
        unsafe {
            let result = aeron_uri_string_builder_put(self.get_inner(), key.as_ptr(), std::ptr::null());
            if result < 0 {
                Err(AeronCError::from_code(result))
            } else {
                Ok(result)
            }
        }
    }

    /// Remove a key from the URI builder by string slice.
    ///
    /// # Example
    /// ```ignore
    /// let builder: AeronUriStringBuilder = "aeron:udp?endpoint=localhost:20121|tags=1,2".parse()?;
    /// builder.remove_str("tags")?;
    /// ```
    #[inline]
    pub fn remove_str(&self, key: &str) -> Result<i32, AeronCError> {
        with_uri_c_str(key, PARSE_CSTR_ERROR_CODE, |key| self.remove(key))
    }
}

/// A URI builder whose native struct stays in Rust inline storage.
///
/// Native C owns the parameter entries. Drop closes them before the inline
/// storage expires. This builder cannot be cloned or shared between threads.
pub struct AeronUriStringBuilderStack {
    builder: AeronUriStringBuilder<Inline<aeron_uri_string_builder_t>>,
}

impl AeronUriStringBuilderStack {
    /// Initialize parameter storage through Aeron C without a Rust heap owner.
    #[inline]
    pub fn new() -> Result<Self, AeronCError> {
        // SAFETY: the native builder accepts zeroed storage before initialization.
        let builder = unsafe { AeronUriStringBuilder::new_zeroed_on_stack() };
        let result = Self { builder };
        // Match the shared owner's native close and initialization calls.
        unsafe { aeron_uri_string_builder_close(result.builder.get_inner()) };
        let code = unsafe { aeron_uri_string_builder_init_new(result.builder.get_inner()) };
        if code < 0 {
            return Err(AeronCError::from_code(code));
        }
        Ok(result)
    }
}

impl std::ops::Deref for AeronUriStringBuilderStack {
    type Target = AeronUriStringBuilder<Inline<aeron_uri_string_builder_t>>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.builder
    }
}

impl Drop for AeronUriStringBuilderStack {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: this is the only owner and its inline storage is still live.
        unsafe { aeron_uri_string_builder_close(self.builder.get_inner()) };
    }
}

#[inline]
fn with_uri_c_str<R>(value: &str, error_code: i32, call: impl FnOnce(&std::ffi::CStr) -> Result<R, AeronCError>) -> Result<R, AeronCError> {
    if value.len() >= 512 {
        let value = std::ffi::CString::new(value).map_err(|_| AeronCError::from_code(error_code))?;
        return call(&value);
    }
    let mut buffer = std::mem::MaybeUninit::<[u8; 512]>::uninit();
    let pointer = buffer.as_mut_ptr().cast::<u8>();
    // SAFETY: the length check leaves room for the terminator. Only the copied
    // prefix and terminator are read, and C copies this text before returning.
    let bytes = unsafe {
        std::ptr::copy_nonoverlapping(value.as_ptr(), pointer, value.len());
        pointer.add(value.len()).write(0);
        std::slice::from_raw_parts(pointer, value.len() + 1)
    };
    let value = std::ffi::CStr::from_bytes_with_nul(bytes).map_err(|_| AeronCError::from_code(error_code))?;
    call(value)
}

impl AeronCountersReader {
    /// A counter key has 112 bytes, as in Java's `CountersReader.MAX_KEY_LENGTH`.
    pub const MAX_KEY_LENGTH: usize = unsafe { std::mem::zeroed::<aeron_counter_metadata_descriptor_t>() }
        .key
        .len();
}

impl<S: ResourceStorage<aeron_counters_reader_t>> AeronCountersReader<S> {
    /// Atomic access to a counter value. The reader keeps its backing mapping alive.
    #[inline]
    pub fn addr_atomic(&self, counter_id: i32) -> &std::sync::atomic::AtomicI64 {
        assert!(
            counter_id >= 0 && counter_id <= self.max_counter_id(),
            "invalid counter id"
        );
        // SAFETY: Aeron aligns counter values to cache lines. The bounds check
        // keeps the pointer in the mapped values buffer.
        unsafe { std::sync::atomic::AtomicI64::from_ptr(self.addr(counter_id)) }
    }

    /// Find the first counter of `type_id` whose key matches `predicate`.
    /// Uses the native scan without decoding labels that the predicate cannot read.
    ///
    /// The type ids are the bindgen'd `AERON_COUNTER_*_TYPE_ID` constants; the key layout
    /// is type-specific (see `aeron_counters.h`). Mirrors Java's `CountersReader` lookups.
    pub fn find_by_type_id<F: FnMut(&[u8]) -> bool>(&self, type_id: i32, predicate: F) -> Option<i32> {
        struct Search<F> {
            type_id: i32,
            predicate: F,
            found: Option<i32>,
        }
        unsafe extern "C" fn visit<F: FnMut(&[u8]) -> bool>(
            _value: i64, id: i32, type_id: i32, key: *const u8, key_length: usize,
            _label: *const std::os::raw::c_char, _label_length: usize, clientd: *mut std::os::raw::c_void,
        ) {
            // SAFETY: the synchronous native scan borrows the search and each key.
            let search = unsafe { &mut *clientd.cast::<Search<F>>() };
            if search.found.is_none() && search.type_id == type_id {
                catch_panic((), || {
                    let key = if key.is_null() { &[] } else { unsafe { std::slice::from_raw_parts(key, key_length) } };
                    if (search.predicate)(key) {
                        search.found = Some(id);
                    }
                });
            }
        }
        let mut search = Search { type_id, predicate, found: None };
        #[cfg(feature = "log-c-bindings")]
        log::info!("aeron_counters_reader_foreach_counter()");
        // SAFETY: C retains neither the callback state nor its key slices.
        unsafe {
            aeron_counters_reader_foreach_counter(self.get_inner(), Some(visit::<F>), (&raw mut search).cast());
        }
        resume_caught_panic();
        search.found
    }

    /// Find the first counter of `type_id` keyed by `registration_id`, the layout used by
    /// aeron's per-stream counters (publisher limit/position, sender/receiver positions,
    /// subscriber position). The key starts with the registration id as a little-endian
    /// `i64`. Mirrors Java's `findCounterIdByRegistration`-style helpers, e.g.:
    ///
    /// ```no_compile
    /// let registration_id = publication.get_constants()?.registration_id;
    /// let limit_counter = counters_reader
    ///     .find_by_type_and_registration_id(AERON_COUNTER_PUBLISHER_LIMIT_TYPE_ID as i32, registration_id);
    /// // or, typed
    /// let limit_counter = counters_reader
    ///     .find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, registration_id);
    /// ```
    pub fn find_by_type_and_registration_id(&self, type_id: i32, registration_id: i64) -> Option<i32> {
        self.find_by_type_id(type_id, |key| {
            key.len() >= 8 && i64::from_le_bytes(key[..8].try_into().unwrap()) == registration_id
        })
    }

    /// [`Self::find_by_type_id`] with a typed counter type
    #[inline]
    pub fn find_by_counter_type(
        &self,
        counter_type: AeronCounterTypeId,
        predicate: impl FnMut(&[u8]) -> bool,
    ) -> Option<i32> {
        self.find_by_type_id(counter_type.code(), predicate)
    }

    /// [`Self::find_by_type_and_registration_id`] with a typed counter type, e.g.
    /// `reader.find_by_counter_type_and_registration_id(AeronCounterTypeId::PublisherLimit, registration_id)`
    #[inline]
    pub fn find_by_counter_type_and_registration_id(
        &self,
        counter_type: AeronCounterTypeId,
        registration_id: i64,
    ) -> Option<i32> {
        self.find_by_type_and_registration_id(counter_type.code(), registration_id)
    }

    /// [`Self::counter_type_id`] as an [`AeronCounterTypeId`]. Application-defined
    /// types come back as [`AeronCounterTypeId::Unknown`]
    #[inline]
    pub fn counter_type(&self, counter_id: i32) -> Result<AeronCounterTypeId, AeronCError> {
        self.counter_type_id(counter_id).map(AeronCounterTypeId::from_code)
    }

    /// [`Self::counter_state`] as an [`AeronCounterState`]
    #[inline]
    pub fn counter_record_state(&self, counter_id: i32) -> Result<AeronCounterState, AeronCError> {
        self.counter_state(counter_id).map(AeronCounterState::from_code)
    }

    /// The value of a media driver system counter. The driver refuses to start unless
    /// each system counter's id equals its enum value, so no lookup is needed
    #[inline]
    pub fn system_counter_value(&self, counter: AeronSystemCounterType) -> Result<i64, AeronCError> {
        self.get_counter_value(counter as i32)
    }

    /// [`Self::foreach_counter_fn`] with the type id converted to an [`AeronCounterTypeId`].
    /// The callback receives `(value, counter_id, counter_type, key, label)`
    #[inline]
    pub fn foreach_typed_counter_fn(&self, mut func: impl FnMut(i64, i32, AeronCounterTypeId, &[u8], &str)) {
        self.foreach_counter_fn(|value, id, type_id, key, label| {
            func(value, id, AeronCounterTypeId::from_code(type_id), key, label)
        });
    }

    #[inline]
    #[doc = "Get the label for a counter."]
    #[doc = ""]
    #[doc = " \n**param** counters_reader that contains the counter"]
    #[doc = " \n**param** counter_id to find"]
    #[doc = " \n**param** buffer to store the counter in."]
    #[doc = " \n**param** buffer_length length of the output buffer"]
    #[doc = " \n**return** -1 on failure, number of characters copied to buffer on success."]
    pub fn get_counter_label(&self, counter_id: i32, max_length: usize) -> Result<String, AeronCError> {
        let mut result = String::with_capacity(max_length);
        self.get_counter_label_into(counter_id, &mut result)?;
        Ok(result)
    }

    /// Copy a counter label into a buffer that can contain uninitialized bytes.
    ///
    /// Returns the number of initialized bytes. A short buffer truncates the label
    /// and can split a UTF-8 character. The output has no added NUL terminator.
    #[inline]
    pub fn counter_label_uninit(
        &self,
        counter_id: i32,
        buffer: &mut [std::mem::MaybeUninit<u8>],
    ) -> Result<usize, AeronCError> {
        let capacity = buffer.len();
        // SAFETY: C writes at most capacity bytes and returns their count.
        // An invalid counter returns a negative code without reading the buffer.
        let written = unsafe {
            aeron_counters_reader_counter_label(self.get_inner(), counter_id, buffer.as_mut_ptr().cast(), capacity)
        };
        #[cfg(feature = "log-c-bindings")]
        log::info!("aeron_counters_reader_counter_label({counter_id}, {capacity}) -> {written}");
        if written < 0 {
            return Err(AeronCError::from_code(written));
        }
        Ok(written as usize)
    }

    #[inline]
    #[doc = "Get the label for a counter."]
    pub fn get_counter_label_into(&self, counter_id: i32, dst: &mut String) -> Result<(), AeronCError> {
        // SAFETY: the String stays empty until C has written a valid UTF-8 prefix.
        let vec = unsafe { dst.as_mut_vec() };
        vec.clear();
        let written = self.counter_label_uninit(counter_id, vec.spare_capacity_mut())?;
        // SAFETY: C initialized exactly this prefix. A short buffer can split UTF-8.
        let bytes = unsafe { std::slice::from_raw_parts(vec.as_ptr(), written) };
        let valid = std::str::from_utf8(bytes).map_or_else(|e| e.valid_up_to(), str::len);
        // SAFETY: valid is the length of an initialized UTF-8 prefix.
        unsafe { vec.set_len(valid) };
        Ok(())
    }

    /// Get all [`AeronCountersReader::MAX_KEY_LENGTH`] bytes of a counter's key, zero padded.
    ///
    /// This also succeeds for a freed counter. To check a counter is live, also check
    /// [`Self::counter_state`] and [`Self::counter_type_id`].
    #[inline]
    pub fn get_counter_key(&self, counter_id: i32) -> Result<Vec<u8>, AeronCError> {
        let mut dst = Vec::with_capacity(AeronCountersReader::MAX_KEY_LENGTH);
        self.get_counter_key_into(counter_id, &mut dst)?;
        Ok(dst)
    }

    /// Replace `dst` with the counter's key. See [`Self::get_counter_key`].
    #[inline]
    pub fn get_counter_key_into(&self, counter_id: i32, dst: &mut Vec<u8>) -> Result<(), AeronCError> {
        dst.clear();
        // SAFETY: copied out straight away
        dst.extend_from_slice(unsafe { self.counter_key_bytes(counter_id)? });
        Ok(())
    }

    /// Get the bytes up to the first zero, or all of them if there is none.
    /// Use this for keys set from a string. Binary keys need [`Self::get_counter_key`].
    pub fn get_counter_key_str(&self, counter_id: i32) -> Result<String, AeronCError> {
        // SAFETY: copied into the returned `String` before returning
        let key = unsafe { self.counter_key_bytes(counter_id)? };
        let text = std::ffi::CStr::from_bytes_until_nul(key).map_or(key, std::ffi::CStr::to_bytes);
        std::str::from_utf8(text)
            .map(str::to_owned)
            .map_err(|_| AeronCError::from_code(PARSE_CSTR_ERROR_CODE))
    }

    /// Borrow all [`AeronCountersReader::MAX_KEY_LENGTH`] bytes of a counter's key without a copy.
    ///
    /// # Safety
    /// The slice points into driver memory. If the counter is freed while you hold it, the
    /// driver can reuse the slot and change these bytes. Only use it while the counter stays
    /// allocated. Otherwise, use [`Self::get_counter_key`].
    pub unsafe fn counter_key_bytes(&self, counter_id: i32) -> Result<&[u8], AeronCError> {
        let mut key_ptr: *mut u8 = std::ptr::null_mut();
        unsafe {
            let result = bindings::aeron_counters_reader_metadata_key(self.get_inner(), counter_id, &mut key_ptr);
            if result < 0 || key_ptr.is_null() {
                return Err(AeronCError::from_code(result));
            }
            Ok(std::slice::from_raw_parts(key_ptr, AeronCountersReader::MAX_KEY_LENGTH))
        }
    }

    /// The current value of a counter. An error if `counter_id` is not a counter id, for
    /// example `-1` from a lookup that found nothing
    #[inline]
    pub fn get_counter_value(&self, counter_id: i32) -> Result<i64, AeronCError> {
        // C checks only `counter_id < 0`; past `max_counter_id` it would point outside the buffer
        if counter_id < 0 || counter_id > self.max_counter_id() {
            return Err(AeronCError::with_message(
                -1,
                "get_counter_value: counter id is outside the reader's range",
            ));
        }
        let value = unsafe { bindings::aeron_counters_reader_addr(self.get_inner(), counter_id) };
        if value.is_null() {
            return Err(AeronCError::with_message(
                -1,
                "get_counter_value: counter has no address",
            ));
        }
        // the driver writes counters while we read them, so read atomically
        Ok(unsafe { std::sync::atomic::AtomicI64::from_ptr(value) }.load(std::sync::atomic::Ordering::Acquire))
    }
}

impl Aeron {
    pub fn new_blocking(context: &AeronContext, timeout: std::time::Duration) -> Result<Self, AeronCError> {
        if let Ok(aeron) = Aeron::new(&context) {
            return Ok(aeron);
        }
        let time = std::time::Instant::now();
        while time.elapsed() < timeout {
            if let Ok(aeron) = Aeron::new(&context) {
                return Ok(aeron);
            }
            #[cfg(debug_assertions)]
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        log::error!("failed to create aeron client for {:?}", context);
        Err(AeronErrorType::TimedOut.into())
    }
}

impl<S: ResourceStorage<aeron_buffer_claim_t>> AeronBufferClaim<S> {
    /// The claimed bytes, to write into. Empty before a successful `try_claim`
    ///
    /// # Safety
    /// Write the bytes before `commit` or `abort` and while the publication is open. After that
    /// they belong to the term buffer again. `AeronClaim` from `try_claim_owned` enforces this
    /// at compile time
    #[inline]
    pub fn data(&mut self) -> &mut [u8] {
        if (unsafe { self.get_inner_ref() }).data.is_null() {
            return &mut [];
        }
        unsafe {
            std::slice::from_raw_parts_mut(
                (unsafe { self.get_inner_ref() }).data,
                (unsafe { self.get_inner_ref() }).length,
            )
        }
    }

    /// The frame header of the claim, or `None` if the claim holds no buffer. Valid for as long
    /// as [`Self::data`]
    #[inline]
    pub fn frame_header_mut(&mut self) -> Option<&mut aeron_header_values_frame_t> {
        if (unsafe { self.get_inner_ref() }).frame_header.is_null() {
            return None;
        }
        Some(unsafe {
            &mut *(unsafe { self.get_inner_ref() })
                .frame_header
                .cast::<aeron_header_values_frame_t>()
        })
    }
}

/// Zero-copy claim on a publication's term buffer with a RAII commit-or-abort
/// lifecycle.
///
/// A `AeronClaim` that is dropped without being explicitly committed or aborted
/// is **aborted** in [`Drop`], releasing the term-buffer slot immediately
/// instead of waiting for `AERON_PUBLICATION_UNBLOCK_TIMEOUT_NS` (default 15s).
/// [`AeronClaim::commit`] / [`AeronClaim::abort`] consume `self`, encoding
/// Aeron's one-shot claim contract in the type system.
///
/// Construct via [`AeronPublication::try_claim_owned`] or
/// [`AeronExclusivePublication::try_claim_owned`]; the claim is returned only on
/// a successful `try_claim`, so its inner buffer is always a claimed
/// slot (never a null zero-default).
///
/// The claim borrows the publication handle used to create it until it is
/// committed, aborted, or dropped. Other aliases of that publication must not
/// close the underlying C resource while the claim is live
pub struct AeronClaim<'a> {
    native: aeron_buffer_claim_t,
    position: i64,
    _publication: std::marker::PhantomData<&'a ()>,
}

impl AeronClaim<'_> {
    /// The writable claimed slice (zero-copy into the publication term buffer).
    #[inline]
    pub fn data(&mut self) -> &mut [u8] {
        // SAFETY: only a successful native try_claim constructs a guard. Its
        // data pointer is non-null even for an empty payload, and finalisation
        // consumes the guard. The mutable borrow prevents overlapping slices
        unsafe { std::slice::from_raw_parts_mut(self.native.data, self.native.length) }
    }

    /// Length of the claimed slice in bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.native.length
    }

    /// Whether the claimed slice is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.native.length == 0
    }

    /// Stream position Aeron assigned to this claim.
    #[inline]
    pub const fn position(&self) -> i64 {
        self.position
    }

    /// Stamp the frame's reserved value, e.g. a send timestamp, which subscribers
    /// read with [`AeronHeader::reserved_value`]. Call before [`Self::commit`].
    #[inline]
    pub fn set_reserved_value(&mut self, value: i64) {
        // SAFETY: a successful claim provides a valid frame header until
        // commit/abort. This field uses Aeron's packed header layout
        unsafe {
            (*self.native.frame_header.cast::<aeron_header_values_frame_t>()).reserved_value = value;
        }
    }

    /// Commit the claimed bytes, publishing them to subscribers. Consumes `self`.
    #[inline]
    pub fn commit(mut self) -> Result<i64, AeronCError> {
        #[cfg(feature = "log-c-bindings")]
        log::info!("aeron_buffer_claim_commit(buffer_claim: *mut aeron_buffer_claim_t)");
        // SAFETY: this guard owns an unfinished native claim.
        let code = unsafe { aeron_buffer_claim_commit(&raw mut self.native) };
        let position = self.position;
        // The frame is finished. Disable Drop before logging, which can panic.
        std::mem::forget(self);
        #[cfg(feature = "log-c-bindings")]
        log::info!("  -> {code}");
        if code < 0 { Err(AeronCError::from_code(code)) } else { Ok(position) }
    }

    /// Abort the claim, discarding the slot as padding for subscribers.
    /// Consumes `self`.
    #[inline]
    pub fn abort(mut self) -> Result<(), AeronCError> {
        #[cfg(feature = "log-c-bindings")]
        log::info!("aeron_buffer_claim_abort(buffer_claim: *mut aeron_buffer_claim_t)");
        // SAFETY: this guard owns an unfinished native claim.
        let code = unsafe { aeron_buffer_claim_abort(&raw mut self.native) };
        // The frame is finished. Disable Drop before logging, which can panic.
        std::mem::forget(self);
        #[cfg(feature = "log-c-bindings")]
        log::info!("  -> {code}");
        if code < 0 { Err(AeronCError::from_code(code)) } else { Ok(()) }
    }
}

impl Drop for AeronClaim<'_> {
    #[inline]
    fn drop(&mut self) {
        // An unfinished guard releases its slot before the unblock timeout.
        #[cfg(feature = "log-c-bindings")]
        log::info!("aeron_buffer_claim_abort(buffer_claim: *mut aeron_buffer_claim_t)");
        // SAFETY: only an unfinished claim reaches Drop. Its publication is borrowed.
        let _code = unsafe { aeron_buffer_claim_abort(&raw mut self.native) };
        #[cfg(feature = "log-c-bindings")]
        log::info!("  -> {_code}");
    }
}

struct BorrowedClaim<'a>(&'a mut aeron_buffer_claim_t);

impl Drop for BorrowedClaim<'_> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: this guard borrows an unfinished native claim.
        unsafe { aeron_buffer_claim_abort(self.0) };
    }
}

#[inline(always)]
fn reserved_callback<H: AeronReservedValueSupplierCallback, P: CallbackPolicy>(
    _: &Handler<H, P>,
) -> aeron_reserved_value_supplier_t {
    Some(aeron_reserved_value_supplier_t_callback_catch::<H, P>)
}

type LocalReservedValueCallback = std::cell::RefCell<dyn FnMut(&mut [u8]) -> i64>;

/// A replaceable reserved-value callback for one thread.
///
/// Clones share the callback. A callback can replace or clear itself. A call
/// keeps the old callback alive until it returns. Recursive calls panic.
/// Pass `Handler::new(slot.clone())` to `offer_with_reserved_value`.
/// Use [`AeronReservedValueSupplierSlot`] when the slot must cross threads.
#[derive(Clone)]
pub struct AeronReservedValueSupplierLocalSlot {
    callback: std::rc::Rc<std::cell::RefCell<Option<std::rc::Rc<LocalReservedValueCallback>>>>,
    on_empty: fn() -> i64,
}

impl AeronReservedValueSupplierLocalSlot {
    /// Creates an empty slot. Calls return `on_empty()` until `set` replaces it.
    pub fn new(on_empty: fn() -> i64) -> Self {
        Self { callback: std::rc::Rc::new(std::cell::RefCell::new(None)), on_empty }
    }

    /// Replaces the callback. An active call keeps its previous callback.
    pub fn set(&self, callback: impl FnMut(&mut [u8]) -> i64 + 'static) {
        let previous = self.callback.borrow_mut().replace(std::rc::Rc::new(std::cell::RefCell::new(callback)));
        drop(previous);
    }

    /// Removes the callback. An active call can finish.
    pub fn clear(&self) {
        let previous = self.callback.borrow_mut().take();
        drop(previous);
    }
}

impl AeronReservedValueSupplierCallback for AeronReservedValueSupplierLocalSlot {
    #[inline]
    fn handle_aeron_reserved_value_supplier(&mut self, buffer: &mut [u8]) -> i64 {
        let callback = self.callback.borrow().clone();
        callback.map_or_else(self.on_empty, |callback| callback.borrow_mut()(buffer))
    }
}

macro_rules! impl_publication_methods {
    ($ty:ident, $native:ty, $offer:ident, $offerv:ident, $try_claim:ident) => {
        impl<S: ResourceStorage<$native>> $ty<S> {
            /// Raw, branch-free variant of [`Self::offer`]: returns the new stream position, or a
            /// negative Aeron sentinel (see [`AeronOfferError::from_position`]).
            ///
            /// Distinct name from the generated `offer` method (different signatures)
            /// to avoid macro-hygiene name conflicts.
            #[inline]
            pub fn offer_raw<H: AeronReservedValueSupplierCallback>(
                &self,
                buffer: &[u8],
                reserved_value_supplier: Option<&Handler<H, impl CallbackPolicy>>,
            ) -> i64 {
                let position = unsafe {
                    $offer(
                        self.get_inner(),
                        buffer.as_ptr() as *mut _,
                        buffer.len(),
                        {
                            let callback: aeron_reserved_value_supplier_t = if reserved_value_supplier.is_none() {
                                None
                            } else {
                                reserved_callback(reserved_value_supplier.unwrap())
                            };
                            callback
                        },
                        reserved_value_supplier
                            .map(|m| m.as_raw())
                            .unwrap_or_else(|| std::ptr::null_mut()),
                    )
                };
                if reserved_value_supplier.is_some() {
                    resume_caught_panic();
                }
                position
            }

            /// Raw, branch-free variant of [`Self::try_claim`]: position or negative sentinel.
            #[inline]
            pub fn try_claim_raw(
                &self,
                length: usize,
                buffer_claim: &AeronBufferClaim<impl ResourceStorage<aeron_buffer_claim_t>>,
            ) -> i64 {
                unsafe { $try_claim(self.get_inner(), length, buffer_claim.get_inner()) }
            }

            /// [`Self::offer`] with a reserved-value supplier.
            #[inline]
            pub fn offer_with_reserved_value<H: AeronReservedValueSupplierCallback>(
                &self,
                buffer: &[u8],
                reserved_value_supplier: Option<&Handler<H, impl CallbackPolicy>>,
            ) -> Result<i64, AeronOfferError> {
                AeronOfferError::from_position(self.offer_raw(buffer, reserved_value_supplier))
            }

            /// Offer with a closure borrowed for the synchronous C call.
            /// The closure can borrow local state and needs no `Handler` allocation,
            /// runtime borrow check or mutex. C calls it once per offered fragment.
            ///
            /// A closure panic is caught until C finishes the offer, then resumed.
            #[inline]
            pub fn offer_with_reserved_value_fn<F: FnMut(&mut [u8]) -> i64>(
                &self, buffer: &[u8], mut supplier: F,
            ) -> Result<i64, AeronOfferError> {
                // SAFETY: C borrows the supplier and buffer until this call returns.
                // The callback catches panics before returning through C.
                let position = unsafe {
                    $offer(
                        self.get_inner(), buffer.as_ptr(), buffer.len(),
                        Some(aeron_reserved_value_supplier_t_callback_for_once_closure_catch::<F>),
                        (&raw mut supplier).cast(),
                    )
                };
                resume_caught_panic();
                AeronOfferError::from_position(position)
            }

            /// Zero-copy claim returning a RAII [`AeronClaim`] that is auto-aborted on
            /// drop unless explicitly committed or aborted.
            #[inline]
            pub fn try_claim_owned(&self, length: usize) -> Result<AeronClaim<'_>, AeronOfferError> {
                let mut claim = std::mem::MaybeUninit::<aeron_buffer_claim_t>::uninit();
                // SAFETY: the publication is live and the output pointer is writable
                let position = unsafe { $try_claim(self.get_inner(), length, claim.as_mut_ptr()) };
                let position = AeronOfferError::from_position(position)?;
                // SAFETY: both native publication implementations initialise
                // frame_header, data and length on success. Failed claims return
                // above without reading the output or aborting an unclaimed slot
                let claim = unsafe { claim.assume_init() };
                Ok(AeronClaim {
                    native: claim,
                    position,
                    _publication: std::marker::PhantomData,
                })
            }

            /// Fill and commit a native claim without moving its output structure.
            /// Aborts the claim if `fill` panics. The closure runs only after a
            /// successful claim. A retryable error leaves it uncalled.
            /// The writable slice has `length` bytes.
            ///
            /// Other publication aliases must not close the resource during `fill`.
            #[inline]
            pub fn try_claim_with<F: FnOnce(&mut [u8])>(
                &self, length: usize, fill: F,
            ) -> Result<i64, AeronOfferError> {
                let mut native = std::mem::MaybeUninit::<aeron_buffer_claim_t>::uninit();
                // SAFETY: the publication is live and native is writable output storage.
                let position = unsafe { $try_claim(self.get_inner(), length, native.as_mut_ptr()) };
                let position = AeronOfferError::from_position(position)?;
                // SAFETY: a successful native claim initializes all three fields.
                let guard = BorrowedClaim(unsafe { native.assume_init_mut() });
                // SAFETY: the native claim owns this writable payload until finalization.
                fill(unsafe { std::slice::from_raw_parts_mut(guard.0.data, guard.0.length) });
                // SAFETY: the guard owns the unfinished claim and fill has returned.
                let code = unsafe { aeron_buffer_claim_commit(guard.0) };
                std::mem::forget(guard);
                if code < 0 {
                    Err(AeronOfferError::Error(AeronCError::from_code(code)))
                } else {
                    Ok(position)
                }
            }

            /// Gathering (vectored) publish: offer up to [`MAX_OFFER_PARTS`] buffers as ONE
            /// message without concatenating them first: no allocation, and the parts are
            /// copied straight into the term buffer, as `offer` copies its one buffer.
            ///
            /// This is the header+payload send: instead of building a `Vec` per message
            /// (`vec.extend(header); vec.extend(payload); offer(&vec)`), pass the parts:
            ///
            /// ```ignore
            /// publication.offer_parts(&[&header_bytes, payload])?;
            /// ```
            ///
            /// The `aeron_iovec_t` array is built on the stack. Same typed-error semantics
            /// as [`Self::offer`]. Returns [`AeronOfferError::TooManyParts`] if more than
            /// [`MAX_OFFER_PARTS`] parts are passed (use [`Self::offerv`] with your own
            /// iovec array for larger gathers).
            #[inline]
            pub fn offer_parts(&self, parts: &[&[u8]]) -> Result<i64, AeronOfferError> {
                if parts.len() > MAX_OFFER_PARTS {
                    return Err(AeronOfferError::TooManyParts);
                }
                let mut iov = [aeron_iovec_t {
                    iov_base: std::ptr::null_mut(),
                    iov_len: 0,
                }; MAX_OFFER_PARTS];
                for (slot, part) in iov.iter_mut().zip(parts) {
                    slot.iov_base = part.as_ptr() as *mut u8;
                    slot.iov_len = part.len();
                }
                let position = unsafe {
                    $offerv(
                        self.get_inner(),
                        iov.as_mut_ptr(),
                        parts.len(),
                        None,
                        std::ptr::null_mut(),
                    )
                };
                AeronOfferError::from_position(position)
            }

            /// Publish borrowed native vectors without rebuilding their array.
            /// Accepts up to [`MAX_OFFER_PARTS`] buffers with the same errors as
            /// [`Self::offer_parts`]. Aeron C validates and copies the message.
            ///
            /// ```ignore
            /// let vectors = [AeronIoSlice::new(header), AeronIoSlice::new(payload)];
            /// publication.offer_vectored(&vectors)?;
            /// ```
            #[inline]
            pub fn offer_vectored(&self, buffers: &[AeronIoSlice<'_>]) -> Result<i64, AeronOfferError> {
                if buffers.len() > MAX_OFFER_PARTS {
                    return Err(AeronOfferError::TooManyParts);
                }
                // SAFETY: repr(transparent) gives each vector the native layout.
                // C only reads the vectors and borrowed buffers during this call.
                let position = unsafe {
                    $offerv(
                        self.get_inner(),
                        buffers.as_ptr().cast::<aeron_iovec_t>().cast_mut(),
                        buffers.len(),
                        None,
                        std::ptr::null_mut(),
                    )
                };
                AeronOfferError::from_position(position)
            }

            /// High-level connection state derived from the publication handle.
            #[inline]
            pub fn status(&self) -> AeronStatus {
                if self.is_closed() {
                    AeronStatus::Closed
                } else if self.is_connected() {
                    AeronStatus::Connected
                } else {
                    AeronStatus::Disconnected
                }
            }
        }
    };
}

impl_publication_methods!(
    AeronPublication,
    aeron_publication_t,
    aeron_publication_offer,
    aeron_publication_offerv,
    aeron_publication_try_claim
);
impl_publication_methods!(
    AeronExclusivePublication,
    aeron_exclusive_publication_t,
    aeron_exclusive_publication_offer,
    aeron_exclusive_publication_offerv,
    aeron_exclusive_publication_try_claim
);

impl<S: ResourceStorage<aeron_publication_t>> AeronPublication<S> {
    /// Non-blocking publish of `buffer`, returning the new stream position.
    ///
    /// Typed-error wrapper over [`Self::offer_raw`]; see
    /// [`AeronOfferError::is_retryable`] for retry-loop guidance.
    #[inline]
    pub fn offer(&self, buffer: &[u8]) -> Result<i64, AeronOfferError> {
        AeronOfferError::from_position(
            self.offer_raw::<AeronReservedValueSupplierLogger>(
                buffer,
                None::<&Handler<AeronReservedValueSupplierLogger>>,
            ),
        )
    }

    /// Zero-copy claim with typed errors. See [`Self::try_claim_owned`] for RAII.
    #[inline]
    pub fn try_claim(
        &self,
        length: usize,
        buffer_claim: &AeronBufferClaim<impl ResourceStorage<aeron_buffer_claim_t>>,
    ) -> Result<i64, AeronOfferError> {
        AeronOfferError::from_position(self.try_claim_raw(length, buffer_claim))
    }
}

impl AeronExclusivePublication {
    /// Safe version of [`Self::revoke`]: revokes and closes the publication, then notifies
    /// `on_close_complete` like [`Self::close_with_handler`]. Errors without revoking when
    /// another owning clone is alive. Runs once at shutdown, so the `SharedHandler` mutex is
    /// off the hot path
    pub fn revoke_with_handler<AeronNotificationHandlerImpl: AeronNotificationCallback + Send + 'static>(
        self,
        on_close_complete: Option<&SharedHandler<AeronNotificationHandlerImpl>>,
    ) -> Result<(), AeronCError> {
        // Check before setting the flag, or a refused close would still revoke on the last close
        if self.inner.as_owned().is_some_and(|owner| ResourceRef::strong_count(owner) > 1) {
            return Err(AeronCError::with_message(-1, "revoke_with_handler requires the last owning handle"));
        }
        self.revoke_on_close();
        self.close_with_handler(on_close_complete)
    }
}

impl<S: ResourceStorage<aeron_exclusive_publication_t>> AeronExclusivePublication<S> {
    /// Without a supplier there is no callback to re-enter, so this keeps `&self`
    #[inline]
    pub fn offer(&self, buffer: &[u8]) -> Result<i64, AeronOfferError> {
        // SAFETY: the publication is live and C only reads `buffer` during the call
        let position = unsafe {
            aeron_exclusive_publication_offer(
                self.get_inner(),
                buffer.as_ptr() as *mut _,
                buffer.len(),
                None,
                std::ptr::null_mut(),
            )
        };
        AeronOfferError::from_position(position)
    }

    #[inline]
    pub fn try_claim(
        &self,
        length: usize,
        buffer_claim: &AeronBufferClaim<impl ResourceStorage<aeron_buffer_claim_t>>,
    ) -> Result<i64, AeronOfferError> {
        AeronOfferError::from_position(self.try_claim_raw(length, buffer_claim))
    }
}

impl<S: ResourceStorage<aeron_subscription_t>> AeronSubscription<S> {
    /// High-level connection state derived from the subscription handle.
    #[inline]
    pub fn status(&self) -> AeronStatus {
        if self.is_closed() {
            AeronStatus::Closed
        } else if self.is_connected() {
            AeronStatus::Connected
        } else {
            AeronStatus::Disconnected
        }
    }

    /// Accessor for the stream id (no direct C accessor exists for
    /// subscriptions; backed by [`Self::get_constants`]). For a hot loop, call
    /// [`Self::get_constants`] once and reuse the returned
    /// [`AeronSubscriptionConstants`].
    #[inline]
    pub fn stream_id(&self) -> Result<i32, AeronCError> {
        self.get_constants().map(|c| c.stream_id())
    }

    /// Accessor for the channel (see [`Self::stream_id`]).
    #[inline]
    pub fn channel(&self) -> Result<String, AeronCError> {
        self.get_constants().map(|c| c.channel().to_string())
    }

    /// Accessor for the registration id (see [`Self::stream_id`]).
    #[inline]
    pub fn registration_id(&self) -> Result<i64, AeronCError> {
        self.get_constants().map(|c| c.registration_id())
    }
}

/// Production error handler that routes Aeron async errors through the Rust `log`
/// facade at **error** level with a concise format. This is the recommended default for
/// `AeronContext::set_error_handler`.
///
/// Not to be confused with the generated [`AeronErrorHandlerLogger`], which is the
/// codegen's generic callback tracer (info level, verbose per-call format, useful
/// only behind `--features log-c-bindings`-style debugging).
pub struct AeronErrorLogger;
impl AeronErrorHandlerCallback for AeronErrorLogger {
    #[cold]
    fn handle_aeron_error_handler(&mut self, error_code: std::ffi::c_int, msg: &str) -> () {
        log::error!("aeron error {}: {}", error_code, msg);
    }
}

/// Status transition tracker that emits only when the observed [`AeronStatus`]
/// differs from the previously recorded state.
///
/// Use it to drive reconnect logic or UI indicators from connection changes.
///
/// # Example
/// ```ignore
/// // (illustrative, as `publication.status()` needs a live handle; see the
/// //  `aeron_custom_tests` unit tests for runnable pure-Rust assertions)
/// let mut tracker = AeronStatusTracker::new();
/// tracker.observe(publication.status()); // emits `Some(Disconnected)`
/// // ... connection establishes ...
/// tracker.observe(publication.status()); // emits `Some(Connected)`
/// tracker.observe(publication.status()); // emits `None` (no change)
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AeronStatusTracker {
    last_status: Option<AeronStatus>,
}

impl AeronStatusTracker {
    /// Create a new tracker with no initial state.
    #[must_use]
    pub const fn new() -> Self {
        Self { last_status: None }
    }

    /// Observe a status, returning `Some(status)` if this is a transition from
    /// the previous state (or the first observation), `None` if the status is
    /// unchanged.
    pub fn observe(&mut self, status: AeronStatus) -> Option<AeronStatus> {
        if self.last_status != Some(status) {
            self.last_status = Some(status);
            Some(status)
        } else {
            None
        }
    }

    /// Reset the tracker, causing the next call to [`observe`](Self::observe)
    /// to emit even if the status matches the previously-observed value.
    pub const fn reset(&mut self) {
        self.last_status = None;
    }

    /// The most recent status observed, if any.
    #[must_use]
    pub const fn last_status(&self) -> Option<AeronStatus> {
        self.last_status
    }
}

impl Default for AeronStatusTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Validate a UDP channel URI endpoint (host:port) for use with Aeron.
///
/// This validates the shape and character set of endpoint strings passed to
/// [`AeronUriStringBuilder::endpoint`] or used directly in channel URIs like
/// `aeron:udp?endpoint=localhost:40123`. Aeron does not validate input upfront;
/// this function rejects malformed endpoints before they reach the C layer, with
/// clearer errors than the C parse failures.
///
/// # Accepted forms
/// - `hostname:port` with host alphanumeric plus `-` and `.`, port 0-65535
/// - `IPv4:port` with dotted decimal host, port 0-65535
/// - `[IPv6]:port` with bracketed IPv6 literal host, port required
///
/// # Errors
/// Returns `Err(AeronCError)` with code `-1` for any validation failure:
/// - empty string or missing port separator
/// - port not `0..=65535` or not a decimal integer
/// - host contains characters outside the safe allowlist (alphanumeric,
///   `-`, `.`, `:` for IPv4, `[]` for IPv6 bracketing)
/// - URI separator characters (`?`, `=`, `/`) appear in the endpoint
///
/// # Example
/// ```ignore
/// // (illustrative, as `aeron_custom.rs` is `include!`'d into multiple crates, so
/// //  no single `use` path compiles across all of them; see the
/// //  `aeron_custom_tests` module for runnable pure-Rust assertions)
/// assert!(validate_endpoint_for_aeron_udp("localhost:40123").is_ok());
/// assert!(validate_endpoint_for_aeron_udp("[::1]:40123").is_ok());
/// assert!(validate_endpoint_for_aeron_udp("localhost:99999").is_err());
/// assert!(validate_endpoint_for_aeron_udp("localhost?foo:8080").is_err());
/// ```
pub fn validate_endpoint_for_aeron_udp(endpoint: &str) -> Result<(), AeronCError> {
    let invalid = || AeronCError::with_message(-1, "invalid UDP endpoint, expected host:port or [IPv6]:port");
    // The last colon separates the port, so an IPv6 host must be bracketed
    let (host, port) = endpoint.rsplit_once(':').ok_or_else(invalid)?;
    // `u16::from_str` alone would accept a leading `+`
    if !port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().is_err() {
        return Err(invalid());
    }
    let valid_host = match host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        Some(ipv6) => ipv6.parse::<std::net::Ipv6Addr>().is_ok(),
        // Hostname or IPv4. Anything else, such as `?`, `=` or `/`, would break channel parsing
        None => !host.is_empty() && host.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.')),
    };
    if valid_host { Ok(()) } else { Err(invalid()) }
}

#[cfg(test)]
mod aeron_custom_tests {
    use super::*;

    #[test]
    fn context_duration_helpers_preserve_units_and_reject_overflow() -> Result<(), AeronCError> {
        use std::time::Duration;
        let context = AeronContext::new()?;
        let interval = Duration::from_nanos(1_234_567);
        context.set_keepalive_interval(interval)?;
        context.set_resource_linger_duration(interval)?;
        context.set_idle_sleep_duration(interval)?;
        assert_eq!(context.get_keepalive_interval_ns(), 1_234_567);
        assert_eq!(context.get_keepalive_interval(), interval);
        assert_eq!(context.get_resource_linger_duration(), interval);
        assert_eq!(context.get_idle_sleep_duration(), interval);

        for (timeout, expected_ms) in [
            (Duration::ZERO, 0),
            (Duration::from_nanos(1), 1),
            (interval, 2),
            (Duration::from_millis(2), 2),
        ] {
            context.set_driver_timeout(timeout)?;
            assert_eq!(context.get_driver_timeout_ms(), expected_ms);
            assert_eq!(context.get_driver_timeout(), Duration::from_millis(expected_ms));
        }
        assert!(context.set_driver_timeout(Duration::MAX).is_err());
        assert!(context.set_keepalive_interval(Duration::MAX).is_err());
        assert!(context.set_resource_linger_duration(Duration::MAX).is_err());
        assert!(context.set_idle_sleep_duration(Duration::MAX).is_err());
        assert_eq!(context.get_driver_timeout_ms(), 2);
        assert_eq!(context.get_keepalive_interval(), interval);
        assert_eq!(context.get_resource_linger_duration(), interval);
        assert_eq!(context.get_idle_sleep_duration(), interval);
        Ok(())
    }

    #[test]
    fn duration_conversion_checks_signed_clock_limits_and_rounding() {
        use std::time::Duration;
        let nanos_limit = i64::MAX as u64;
        assert_eq!(duration_to_nanos(Duration::from_nanos(nanos_limit)).unwrap(), i64::MAX);
        assert!(duration_to_nanos(Duration::from_nanos(nanos_limit + 1)).is_err());
        let millis_limit = nanos_limit / 1_000_000;
        let max_timeout = Duration::from_millis(millis_limit);
        assert_eq!(duration_to_millis(max_timeout).unwrap(), millis_limit);
        assert!(duration_to_millis(max_timeout + Duration::from_nanos(1)).is_err());
    }

    #[test]
    fn uri_duration_helpers_write_nanoseconds_and_reject_overflow() -> Result<(), AeronCError> {
        use std::time::Duration;
        let builder = AeronUriStringBuilder::udp("127.0.0.1:40123")?;
        builder.linger_timeout_duration(Duration::from_millis(2))?;
        builder.nak_delay_duration(Duration::from_micros(3))?;
        builder.untethered_window_limit_timeout_duration(Duration::from_secs(4))?;
        builder.untethered_resting_timeout_duration(Duration::from_nanos(5))?;
        builder.untethered_linger_timeout_duration(Duration::ZERO)?;
        let channel = builder.build(1024)?;
        for parameter in [
            "linger=2000000",
            "nak-delay=3000",
            "untethered-window-limit-timeout=4000000000",
            "untethered-resting-timeout=5",
            "untethered-linger-timeout=0",
        ] {
            assert!(channel.split(['?', '|']).any(|part| part == parameter), "{channel}");
        }
        assert!(builder.linger_timeout_duration(Duration::MAX).is_err());
        assert!(builder.nak_delay_duration(Duration::MAX).is_err());
        assert!(builder.untethered_window_limit_timeout_duration(Duration::MAX).is_err());
        assert!(builder.untethered_resting_timeout_duration(Duration::MAX).is_err());
        assert!(builder.untethered_linger_timeout_duration(Duration::MAX).is_err());
        assert_eq!(builder.build(1024)?, channel);
        Ok(())
    }

    #[test]
    fn from_position_positive_is_ok_position() {
        assert_eq!(AeronOfferError::from_position(0), Ok(0));
        assert_eq!(AeronOfferError::from_position(12_345), Ok(12_345));
    }

    #[test]
    fn from_position_maps_every_sentinel_distinctly() {
        assert_eq!(AeronOfferError::from_position(-1), Err(AeronOfferError::NotConnected));
        assert_eq!(AeronOfferError::from_position(-2), Err(AeronOfferError::BackPressured));
        assert_eq!(AeronOfferError::from_position(-3), Err(AeronOfferError::AdminAction));
        assert_eq!(AeronOfferError::from_position(-4), Err(AeronOfferError::Closed));
        assert_eq!(
            AeronOfferError::from_position(-5),
            Err(AeronOfferError::MaxPositionExceeded)
        );
    }

    #[test]
    fn retryable_vs_fatal_classification() {
        assert!(AeronOfferError::NotConnected.is_retryable());
        assert!(AeronOfferError::BackPressured.is_retryable());
        assert!(AeronOfferError::AdminAction.is_retryable());
        assert!(AeronOfferError::Closed.is_fatal());
        assert!(AeronOfferError::MaxPositionExceeded.is_fatal());
        assert!(AeronOfferError::Error(AeronCError::from_code(-99)).is_fatal());
    }

    #[test]
    fn from_position_unknown_negative_preserves_code() {
        match AeronOfferError::from_position(-99) {
            Err(AeronOfferError::Error(e)) => assert_eq!(e.code, -99),
            other => panic!("expected Error variant, got {other:?}"),
        }
    }

    #[test]
    fn status_from_error_maps_back_pressure_and_closed() {
        assert_eq!(
            AeronStatus::from_error(&AeronOfferError::BackPressured),
            Some(AeronStatus::BackPressured)
        );
        assert_eq!(
            AeronStatus::from_error(&AeronOfferError::Closed),
            Some(AeronStatus::Closed)
        );
    }

    #[test]
    fn status_from_error_returns_none_for_non_status_errors() {
        // PublicationMaxPositionExceeded (-5) is not a status-like transition.
        assert_eq!(AeronStatus::from_error(&AeronOfferError::MaxPositionExceeded), None);
    }

    // A local frame exercises the native commit/abort writes without a driver.
    // The returned guard borrows both allocations until it is finalised
    fn local_claim<'a>(frame: &'a mut aeron_header_values_frame_t, payload: &'a mut [u8]) -> AeronClaim<'a> {
        frame.type_ = AERON_HDR_TYPE_DATA as i16;
        frame.frame_length = -(payload.len() as i32 + 32);
        let claim = aeron_buffer_claim_t {
            frame_header: (frame as *mut aeron_header_values_frame_t).cast(),
            data: payload.as_mut_ptr(),
            length: payload.len(),
        };
        AeronClaim {
            native: claim,
            position: 64,
            _publication: std::marker::PhantomData,
        }
    }

    #[test]
    fn owned_claim_commit_preserves_data_and_does_not_abort() {
        for length in [0, 7] {
            let mut frame = aeron_header_values_frame_t::default();
            let mut payload = vec![0; length];
            let mut claim = local_claim(&mut frame, &mut payload);
            assert_eq!(claim.len(), length);
            assert_eq!(claim.is_empty(), length == 0);
            claim.data().fill(19);
            claim.set_reserved_value(123);
            assert_eq!(claim.commit().unwrap(), 64);
            let (frame_length, frame_type, reserved) = (frame.frame_length, frame.type_, frame.reserved_value);
            assert_eq!(frame_length, length as i32 + 32);
            assert_eq!(frame_type, AERON_HDR_TYPE_DATA as i16);
            assert_eq!(reserved, 123);
            assert_eq!(payload, vec![19; length]);
        }
    }

    #[test]
    fn owned_claim_explicit_abort_marks_padding() {
        let mut frame = aeron_header_values_frame_t::default();
        let mut payload = [0; 7];
        local_claim(&mut frame, &mut payload).abort().unwrap();
        let (length, frame_type) = (frame.frame_length, frame.type_);
        assert_eq!(length, 39);
        assert_eq!(frame_type, AERON_HDR_TYPE_PAD as i16);
    }

    #[test]
    fn owned_claim_aborts_during_unwind() {
        let mut frame = aeron_header_values_frame_t::default();
        let mut payload = [0; 7];
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut claim = local_claim(&mut frame, &mut payload);
            claim.data().fill(19);
            panic!("abandon active claim");
        }));
        assert!(outcome.is_err());
        let (length, frame_type) = (frame.frame_length, frame.type_);
        assert_eq!(length, 39);
        assert_eq!(frame_type, AERON_HDR_TYPE_PAD as i16);
    }

    // --- AeronStatusTracker tests ---

    #[test]
    fn status_tracker_emits_on_first_observation() {
        let mut tracker = AeronStatusTracker::new();
        assert_eq!(
            tracker.observe(AeronStatus::Disconnected),
            Some(AeronStatus::Disconnected)
        );
    }

    #[test]
    fn status_tracker_emits_on_transition() {
        let mut tracker = AeronStatusTracker::new();
        tracker.observe(AeronStatus::Disconnected);
        assert_eq!(tracker.observe(AeronStatus::Connected), Some(AeronStatus::Connected));
    }

    #[test]
    fn status_tracker_does_not_emit_on_same_status() {
        let mut tracker = AeronStatusTracker::new();
        tracker.observe(AeronStatus::Connected);
        assert_eq!(tracker.observe(AeronStatus::Connected), None);
        assert_eq!(tracker.observe(AeronStatus::Connected), None);
    }

    #[test]
    fn status_tracker_emits_again_after_reset() {
        let mut tracker = AeronStatusTracker::new();
        tracker.observe(AeronStatus::Connected);
        assert_eq!(tracker.observe(AeronStatus::Connected), None);

        tracker.reset();
        assert_eq!(tracker.observe(AeronStatus::Connected), Some(AeronStatus::Connected));
    }

    #[test]
    fn status_tracker_records_closed_transition() {
        let mut tracker = AeronStatusTracker::new();
        tracker.observe(AeronStatus::Connected);
        assert_eq!(tracker.observe(AeronStatus::Closed), Some(AeronStatus::Closed));
        // No further transitions from Closed.
        assert_eq!(tracker.observe(AeronStatus::Closed), None);
    }

    #[test]
    fn status_tracker_tracks_all_states() {
        let mut tracker = AeronStatusTracker::new();

        // Full lifecycle: Disconnected -> Connected -> BackPressured -> Connected -> Closed
        assert_eq!(
            tracker.observe(AeronStatus::Disconnected),
            Some(AeronStatus::Disconnected)
        );
        assert_eq!(tracker.observe(AeronStatus::Connected), Some(AeronStatus::Connected));
        assert_eq!(
            tracker.observe(AeronStatus::BackPressured),
            Some(AeronStatus::BackPressured)
        );
        assert_eq!(tracker.observe(AeronStatus::Connected), Some(AeronStatus::Connected));
        assert_eq!(tracker.observe(AeronStatus::Closed), Some(AeronStatus::Closed));
    }

    // --- validate_endpoint_for_aeron_udp tests ---

    #[test]
    fn validate_endpoint_accepts_hostname_with_port() {
        assert!(validate_endpoint_for_aeron_udp("localhost:40123").is_ok());
        assert!(validate_endpoint_for_aeron_udp("localhost:0").is_ok());
        assert!(validate_endpoint_for_aeron_udp("my-host.example.com:65535").is_ok());
    }

    #[test]
    fn validate_endpoint_accepts_ipv4_with_port() {
        assert!(validate_endpoint_for_aeron_udp("127.0.0.1:8080").is_ok());
        assert!(validate_endpoint_for_aeron_udp("192.168.1.1:0").is_ok());
        assert!(validate_endpoint_for_aeron_udp("10.0.0.1:65535").is_ok());
    }

    #[test]
    fn validate_endpoint_accepts_ipv6_bracketed_with_port() {
        assert!(validate_endpoint_for_aeron_udp("[::1]:8080").is_ok());
        assert!(validate_endpoint_for_aeron_udp("[fe80::1]:9000").is_ok());
        assert!(validate_endpoint_for_aeron_udp("[2001:db8::1]:0").is_ok());
        assert!(validate_endpoint_for_aeron_udp("[2001:db8::1]:65535").is_ok());
    }

    #[test]
    fn validate_endpoint_rejects_empty() {
        assert!(validate_endpoint_for_aeron_udp("").is_err());
    }

    #[test]
    fn validate_endpoint_rejects_missing_port() {
        assert!(validate_endpoint_for_aeron_udp("localhost").is_err());
        assert!(validate_endpoint_for_aeron_udp("127.0.0.1").is_err());
        assert!(validate_endpoint_for_aeron_udp("[::1]").is_err());
        assert!(validate_endpoint_for_aeron_udp("[::1]:").is_err());
        assert!(validate_endpoint_for_aeron_udp(":8080").is_err()); // empty host
    }

    #[test]
    fn validate_endpoint_rejects_port_out_of_range() {
        assert!(validate_endpoint_for_aeron_udp("localhost:65536").is_err());
        assert!(validate_endpoint_for_aeron_udp("localhost:99999").is_err());
        assert!(validate_endpoint_for_aeron_udp("[::1]:65536").is_err());
    }

    #[test]
    fn validate_endpoint_rejects_non_digit_port() {
        assert!(validate_endpoint_for_aeron_udp("localhost:abc").is_err());
        assert!(validate_endpoint_for_aeron_udp("localhost:80a0").is_err());
        assert!(validate_endpoint_for_aeron_udp("localhost:-1").is_err());
        assert!(validate_endpoint_for_aeron_udp("localhost:+8080").is_err());
    }

    #[test]
    fn validate_endpoint_rejects_unsafe_characters() {
        // URI separator characters.
        assert!(validate_endpoint_for_aeron_udp("localhost?foo:8080").is_err());
        assert!(validate_endpoint_for_aeron_udp("localhost=bar:8080").is_err());
        assert!(validate_endpoint_for_aeron_udp("localhost/path:8080").is_err());

        // Characters outside the safe allowlist.
        assert!(validate_endpoint_for_aeron_udp("local_host:8080").is_err()); // underscore
        assert!(validate_endpoint_for_aeron_udp("local host:8080").is_err()); // space
        assert!(validate_endpoint_for_aeron_udp("local$host:8080").is_err()); // $
    }

    #[test]
    fn validate_endpoint_rejects_malformed_ipv6() {
        // Missing closing bracket.
        assert!(validate_endpoint_for_aeron_udp("[::1:8080").is_err());

        // Empty brackets.
        assert!(validate_endpoint_for_aeron_udp("[]:8080").is_err());

        // Port missing after bracket.
        assert!(validate_endpoint_for_aeron_udp("[::1]").is_err());

        // Host after bracket (port must immediately follow `]`).
        assert!(validate_endpoint_for_aeron_udp("[::1]x:8080").is_err());

        // Bracket without colon in the right place.
        assert!(validate_endpoint_for_aeron_udp("[::1]8080").is_err());
    }

    #[test]
    fn validate_endpoint_rejects_invalid_hosts_that_pass_the_character_check() {
        // An unbracketed host keeps every colon but the last, so these are not host:port
        assert!(validate_endpoint_for_aeron_udp("a:b:8080").is_err());
        assert!(validate_endpoint_for_aeron_udp("127.0.0.1:1:8080").is_err());
        // Hex digits and colons alone do not make an IPv6 address
        assert!(validate_endpoint_for_aeron_udp("[:::::]:8080").is_err());
        assert!(validate_endpoint_for_aeron_udp("[1:2:3:4:5:6:7:8:9]:8080").is_err());
        assert!(validate_endpoint_for_aeron_udp("[12345::1]:8080").is_err());
    }

    #[test]
    fn validate_endpoint_rejects_colon_in_wrong_position() {
        // Unbracketed with multiple colons is invalid (IPv4 has at most 3 colons,
        // but we require host:port, so only the last colon is the separator).
        assert!(validate_endpoint_for_aeron_udp("::1:8080").is_err());

        // Colon at start is invalid (empty host).
        assert!(validate_endpoint_for_aeron_udp(":8080").is_err());
    }

    #[test]
    fn validate_endpoint_accepts_hyphenated_hostname() {
        assert!(validate_endpoint_for_aeron_udp("my-host-name:8080").is_ok());
        assert!(validate_endpoint_for_aeron_udp("host-1:40123").is_ok());
    }

    #[test]
    fn validate_endpoint_accepts_dotted_hostname() {
        assert!(validate_endpoint_for_aeron_udp("host.sub.example.com:8080").is_ok());
        assert!(validate_endpoint_for_aeron_udp("a.b.c.d:40123").is_ok());
    }
}

// Retryable / unrecoverable classification for Aeron errors. Lives in hand-written code rather
// than the codegen `common.rs` because the generator drops methods that carry multi-line doc
// comments. GenericError(-1) and Unknown(_) are intentionally neither. `-1` is Aeron's catch-all
// and could mean anything, so the caller must decide (treat as fatal if unsure).
impl AeronErrorType {
    /// Transient. Retry the operation (back off first): back-pressure, admin action, a full
    /// client buffer, or a polling timeout.
    pub fn is_retryable(&self) -> bool {
        self == &AeronErrorType::PublicationBackPressured
            || self == &AeronErrorType::PublicationAdminAction
            || self == &AeronErrorType::ClientErrorBufferFull
            || self == &AeronErrorType::ClientErrorDriverBufferFull
            || self == &AeronErrorType::TimedOut
    }

    /// Definitively terminal, so retrying will not help. The publication is closed / exhausted /
    /// errored, or the driver or client has timed out (effectively dead). Not exhaustive: an
    /// ambiguous code (`GenericError` / `Unknown`) is neither retryable nor unrecoverable.
    pub fn is_unrecoverable(&self) -> bool {
        self == &AeronErrorType::PublicationClosed
            || self == &AeronErrorType::PublicationMaxPositionExceeded
            || self == &AeronErrorType::PublicationError
            || self == &AeronErrorType::ClientErrorDriverTimeout
            || self == &AeronErrorType::ClientErrorClientTimeout
            || self == &AeronErrorType::ClientErrorConductorServiceTimeout
            || self == &AeronErrorType::ClientErrorClientIllegalState
            || self == &AeronErrorType::ClientErrorBroadcastReceiverIllegalState
    }
}

impl AeronCError {
    /// Transient failure. Retry the operation (back off first). See [`AeronErrorType::is_retryable`].
    pub fn is_retryable(&self) -> bool {
        self.kind().is_retryable()
    }

    /// Definitively terminal. Abort the operation. See [`AeronErrorType::is_unrecoverable`].
    /// Not exhaustive: ambiguous codes are neither retryable nor unrecoverable.
    pub fn is_unrecoverable(&self) -> bool {
        self.kind().is_unrecoverable()
    }
}

// Owned assemblers
//
// C keeps a pointer to the callback. The owned constructor boxes it, and the borrowed
// constructor keeps an exclusive borrow. The assembler itself is passed to `poll`.
// The multi-session ones keep a buffer per
// session in a hash map. The image ones keep one buffer for a single image, allocated at create,
// so reassembly never looks up or allocates a session buffer while polling
macro_rules! owned_assembler {
    (
        $(#[$doc:meta])*
        $name:ident, $native:ty, $callback:ident, $handle:ident -> $action:ty,
        $create:ident, $delete:ident, $assemble:ident, $catch:ident,
        $native_handler:ty, poll $target:ident<$target_native:ty>.$poll:ident
    ) => {
        $(#[$doc])*
        pub struct $name<T, H = Box<T>> {
            native: std::ptr::NonNull<$native>,
            handler: H,
            _handler: std::marker::PhantomData<T>,
            _local: std::marker::PhantomData<std::rc::Rc<()>>,
        }

        impl<T: $callback> $name<T> {
            pub fn new(handler: T) -> Result<Self, AeronCError> {
                let mut handler = Box::new(handler);
                let mut native = std::ptr::null_mut();
                // SAFETY: the callback stays at a stable address until after native
                // cleanup. The delegate catches panics before returning through C.
                let result = unsafe { $create(&mut native, Some($catch::<T>), (&mut *handler as *mut T).cast()) };
                if result < 0 {
                    return Err(AeronCError::from_code(result));
                }
                let native = std::ptr::NonNull::new(native).ok_or_else(|| AeronCError::from_code(-1))?;
                Ok(Self { native, handler, _handler: std::marker::PhantomData, _local: std::marker::PhantomData })
            }

            /// Borrow a handler without allocating Rust callback storage.
            /// The handler stays borrowed until this assembler drops. Aeron C
            /// still allocates and frees its native assembler and message buffers.
            pub fn new_borrowed(handler: &mut T) -> Result<$name<T, &mut T>, AeronCError> {
                let mut native = std::ptr::null_mut();
                // SAFETY: the exclusive borrow keeps the delegate at a stable
                // address until native cleanup. The callback catches panics.
                let result = unsafe { $create(&mut native, Some($catch::<T>), (handler as *mut T).cast()) };
                if result < 0 { return Err(AeronCError::from_code(result)); }
                let native = std::ptr::NonNull::new(native).ok_or_else(|| AeronCError::from_code(-1))?;
                Ok($name { native, handler, _handler: std::marker::PhantomData, _local: std::marker::PhantomData })
            }
        }

        impl<T: $callback, H: std::ops::DerefMut<Target = T>> $name<T, H> {
            /// Read callback state between polls.
            pub fn handler(&self) -> &T {
                &self.handler
            }

            /// Change callback state between polls.
            pub fn handler_mut(&mut self) -> &mut T {
                &mut self.handler
            }

            /// Poll and call the handler with complete messages.
            #[inline]
            pub fn poll<S: ResourceStorage<$target_native>>(
                &mut self,
                source: &$target<S>,
                fragment_limit: usize,
            ) -> Result<i32, AeronCError> {
                source.$poll(self, fragment_limit)
            }
        }

        impl<T, H> Drop for $name<T, H> {
            fn drop(&mut self) {
                // SAFETY: this is the only owner. The callback is still alive here.
                unsafe {
                    $delete(self.native.as_ptr());
                }
            }
        }

        impl<T: $callback, H: std::ops::DerefMut<Target = T>> $callback for $name<T, H> {
            const RESUMES_CAUGHT_PANIC: bool = true;

            #[inline]
            fn native_poll_callback(&mut self) -> Option<NativePollCallback<'_, $native_handler>> {
                // SAFETY: C and C-unwind have the same calling convention. The delegate
                // catches panics before returning through the native assembler.
                let callback = unsafe {
                    std::mem::transmute::<_, $native_handler>(Some(
                        $assemble as unsafe extern "C" fn(_, _, _, _) -> _,
                    ))
                };
                Some(NativePollCallback { callback, clientd: self.native.as_ptr().cast(), borrow: std::marker::PhantomData })
            }

            fn $handle(&mut self, buffer: &[u8], header: &AeronHeader) -> $action {
                // SAFETY: exclusive access keeps the native assembler and its delegate
                // valid for this call. The buffer and header are borrowed until it returns.
                unsafe { $assemble(self.native.as_ptr().cast(), buffer.as_ptr(), buffer.len(), header.get_inner()) }
            }
        }
    };
}

owned_assembler!(
    /// A fragment assembler with an owned or borrowed callback.
    ///
    /// Polling and changing callback state require an exclusive borrow. No reference
    /// count, mutex or runtime callback borrow check is needed while polling.
    /// The callback may borrow local state. This assembler stays on its thread and
    /// cannot be cloned. It allocates a buffer per fragmented session and grows it
    /// for larger messages
    ///
    /// Use [`Self::handler`] and [`Self::handler_mut`] to access callback state
    /// between calls to [`Self::poll`]. Use [`AeronImageFragmentAssembler`] when polling one image
    FragmentAssembler, aeron_fragment_assembler_t, AeronFragmentHandlerCallback,
    handle_aeron_fragment_handler -> (),
    aeron_fragment_assembler_create, aeron_fragment_assembler_delete, aeron_fragment_assembler_handler,
    aeron_fragment_handler_t_callback_for_borrowed_handler_catch,
    aeron_fragment_handler_t, poll AeronSubscription<aeron_subscription_t>.poll
);

owned_assembler!(
    /// A controlled fragment assembler with an owned or borrowed callback.
    ///
    /// Use this when the callback needs to return `CONTINUE`, `ABORT`, `BREAK`, or
    /// `COMMIT`. Like [`FragmentAssembler`], it can borrow local state, requires an
    /// exclusive borrow while polling, and has no lock or reference count on the
    /// polling path. Its reassembly buffers grow for larger messages. Use
    /// [`Self::handler_mut`] to change callback state between polls
    ControlledFragmentAssembler, aeron_controlled_fragment_assembler_t, AeronControlledFragmentHandlerCallback,
    handle_aeron_controlled_fragment_handler -> aeron_controlled_fragment_handler_action_t,
    aeron_controlled_fragment_assembler_create, aeron_controlled_fragment_assembler_delete,
    aeron_controlled_fragment_assembler_handler,
    aeron_controlled_fragment_handler_t_callback_for_borrowed_handler_catch,
    aeron_controlled_fragment_handler_t, poll AeronSubscription<aeron_subscription_t>.controlled_poll
);

owned_assembler!(
    /// A fragment assembler for a single image, such as one from
    /// [`AeronSubscription::image_at_index`], with an owned or borrowed callback.
    ///
    /// Unlike [`FragmentAssembler`], it keeps one buffer, allocated in [`Self::new`],
    /// and needs no session lookup. The buffer grows for larger messages. Feed it
    /// fragments from one session only
    AeronImageFragmentAssembler, aeron_image_fragment_assembler_t, AeronFragmentHandlerCallback,
    handle_aeron_fragment_handler -> (),
    aeron_image_fragment_assembler_create, aeron_image_fragment_assembler_delete,
    aeron_image_fragment_assembler_handler,
    aeron_fragment_handler_t_callback_for_borrowed_handler_catch,
    aeron_fragment_handler_t, poll AeronImage<aeron_image_t>.poll
);

owned_assembler!(
    /// The controlled counterpart of [`AeronImageFragmentAssembler`], for a single image
    AeronImageControlledFragmentAssembler, aeron_image_controlled_fragment_assembler_t,
    AeronControlledFragmentHandlerCallback,
    handle_aeron_controlled_fragment_handler -> aeron_controlled_fragment_handler_action_t,
    aeron_image_controlled_fragment_assembler_create, aeron_image_controlled_fragment_assembler_delete,
    aeron_image_controlled_fragment_assembler_handler,
    aeron_controlled_fragment_handler_t_callback_for_borrowed_handler_catch,
    aeron_controlled_fragment_handler_t, poll AeronImage<aeron_image_t>.controlled_poll
);

impl<T, H> FragmentAssembler<T, H> {
    /// Release the partial message buffer for a session, if one exists.
    pub fn delete_session_buffer(&mut self, session_id: i32) -> bool {
        // SAFETY: the native assembler is live and exclusively borrowed.
        unsafe { aeron_fragment_assembler_delete_session_buffer(self.native.as_ptr(), session_id) }
    }
}

impl<T, H> ControlledFragmentAssembler<T, H> {
    /// Release the partial message buffer for a session, if one exists.
    pub fn delete_session_buffer(&mut self, session_id: i32) -> bool {
        // SAFETY: the native assembler is live and exclusively borrowed.
        unsafe { aeron_controlled_fragment_assembler_delete_session_buffer(self.native.as_ptr(), session_id) }
    }
}

// The native assembler struct is opaque, so its delegate cannot change per poll. The closure
// assemblers give C one fixed delegate that reads this slot, and every entry point writes the
// closure into the slot before C can call it. A stale pointer from an earlier call is never read
struct ClosureSlot<A> {
    call: unsafe fn(*mut (), &[u8], &AeronHeader<Borrowed<aeron_header_t>>) -> A,
    ctx: *mut (),
}

impl<A> ClosureSlot<A> {
    #[inline(always)]
    fn set<F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>) -> A>(&mut self, f: &mut F) {
        unsafe fn shim<A, F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>) -> A>(
            ctx: *mut (), buffer: &[u8], header: &AeronHeader<Borrowed<aeron_header_t>>,
        ) -> A {
            // SAFETY: `set` stored a live `&mut F` that stays borrowed for the whole poll
            unsafe { (*ctx.cast::<F>())(buffer, header) }
        }
        self.call = shim::<A, F>;
        self.ctx = (f as *mut F).cast();
    }
}

impl AeronFragmentHandlerCallback for ClosureSlot<()> {
    #[inline(always)]
    fn handle_aeron_fragment_handler(&mut self, buffer: &[u8], header: &AeronHeader<Borrowed<aeron_header_t>>) {
        // SAFETY: only reached from a poll that called `set` first
        unsafe { (self.call)(self.ctx, buffer, header) }
    }
}

impl AeronControlledFragmentHandlerCallback for ClosureSlot<aeron_controlled_fragment_handler_action_t> {
    #[inline(always)]
    fn handle_aeron_controlled_fragment_handler(
        &mut self, buffer: &[u8], header: &AeronHeader<Borrowed<aeron_header_t>>,
    ) -> aeron_controlled_fragment_handler_action_t {
        // SAFETY: only reached from a poll that called `set` first
        unsafe { (self.call)(self.ctx, buffer, header) }
    }
}

/// A fragment assembler that takes a new closure on every poll.
///
/// Use [`FragmentAssembler`] when the callback is a fixed struct. This one costs one extra
/// indirect call per complete message and has no lock, reference count or allocation per poll.
/// A persistent subscription already reassembles, so poll it with `poll_fn` instead
///
/// ```ignore
/// let mut assembler = AeronFragmentClosureAssembler::new()?;
/// assembler.poll(&subscription, |msg, header| println!("{} bytes", msg.len()), 10)?;
/// // Or with any poll that takes a handler
/// subscription.poll(&mut assembler.with(|msg, _header| total += msg.len()), 10)?;
/// ```
pub struct AeronFragmentClosureAssembler {
    inner: FragmentAssembler<ClosureSlot<()>>,
}

impl AeronFragmentClosureAssembler {
    pub fn new() -> Result<Self, AeronCError> {
        fn noop(_: *mut (), _: &[u8], _: &AeronHeader<Borrowed<aeron_header_t>>) {}
        Ok(Self { inner: FragmentAssembler::new(ClosureSlot { call: noop, ctx: std::ptr::null_mut() })? })
    }

    /// Wrap `handler` so this assembler can be passed to any poll that takes a fragment handler
    #[inline]
    pub fn with<F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>)>(&mut self, handler: F) -> FragmentClosureHandler<'_, F> {
        FragmentClosureHandler { assembler: &mut self.inner, handler }
    }

    /// Poll a subscription and call `handler` with complete messages
    #[inline]
    pub fn poll<S: ResourceStorage<aeron_subscription_t>, F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>)>(
        &mut self, subscription: &AeronSubscription<S>, handler: F, fragment_limit: usize,
    ) -> Result<i32, AeronCError> {
        subscription.poll(&mut self.with(handler), fragment_limit)
    }

    /// Release the partial message buffer for a session, if one exists.
    pub fn delete_session_buffer(&mut self, session_id: i32) -> bool {
        self.inner.delete_session_buffer(session_id)
    }
}

/// A closure bound to a [`AeronFragmentClosureAssembler`] for one poll call
pub struct FragmentClosureHandler<'a, F> {
    assembler: &'a mut FragmentAssembler<ClosureSlot<()>>,
    handler: F,
}

impl<F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>)> AeronFragmentHandlerCallback for FragmentClosureHandler<'_, F> {
    const RESUMES_CAUGHT_PANIC: bool = true;

    #[inline]
    fn native_poll_callback(&mut self) -> Option<NativePollCallback<'_, aeron_fragment_handler_t>> {
        // The poll borrows `self` until it returns, so the closure cannot move while C uses it
        self.assembler.handler_mut().set(&mut self.handler);
        self.assembler.native_poll_callback()
    }

    #[inline]
    fn handle_aeron_fragment_handler(&mut self, buffer: &[u8], header: &AeronHeader<Borrowed<aeron_header_t>>) {
        self.assembler.handler_mut().set(&mut self.handler);
        self.assembler.handle_aeron_fragment_handler(buffer, header)
    }
}

/// A controlled fragment assembler that takes a new closure on every poll.
///
/// Use [`ControlledFragmentAssembler`] when the callback is a fixed struct. Costs and usage
/// match [`AeronFragmentClosureAssembler`], but the closure returns the poll action.
/// A persistent subscription already reassembles, so poll it with `controlled_poll_fn` instead
pub struct AeronControlledFragmentClosureAssembler {
    inner: ControlledFragmentAssembler<ClosureSlot<aeron_controlled_fragment_handler_action_t>>,
}

impl AeronControlledFragmentClosureAssembler {
    pub fn new() -> Result<Self, AeronCError> {
        fn abort(_: *mut (), _: &[u8], _: &AeronHeader<Borrowed<aeron_header_t>>) -> aeron_controlled_fragment_handler_action_t {
            aeron_controlled_fragment_handler_action_t::AERON_ACTION_ABORT
        }
        Ok(Self { inner: ControlledFragmentAssembler::new(ClosureSlot { call: abort, ctx: std::ptr::null_mut() })? })
    }

    /// Wrap `handler` so this assembler can be passed to any controlled poll
    #[inline]
    pub fn with<F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>) -> aeron_controlled_fragment_handler_action_t>(
        &mut self, handler: F,
    ) -> ControlledFragmentClosureHandler<'_, F> {
        ControlledFragmentClosureHandler { assembler: &mut self.inner, handler }
    }

    /// Poll a subscription and call `handler` with complete messages
    #[inline]
    pub fn poll<
        S: ResourceStorage<aeron_subscription_t>,
        F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>) -> aeron_controlled_fragment_handler_action_t,
    >(
        &mut self, subscription: &AeronSubscription<S>, handler: F, fragment_limit: usize,
    ) -> Result<i32, AeronCError> {
        subscription.controlled_poll(&mut self.with(handler), fragment_limit)
    }

    /// Release the partial message buffer for a session, if one exists.
    pub fn delete_session_buffer(&mut self, session_id: i32) -> bool {
        self.inner.delete_session_buffer(session_id)
    }
}

/// A closure bound to a [`AeronControlledFragmentClosureAssembler`] for one poll call
pub struct ControlledFragmentClosureHandler<'a, F> {
    assembler: &'a mut ControlledFragmentAssembler<ClosureSlot<aeron_controlled_fragment_handler_action_t>>,
    handler: F,
}

impl<F: FnMut(&[u8], &AeronHeader<Borrowed<aeron_header_t>>) -> aeron_controlled_fragment_handler_action_t>
    AeronControlledFragmentHandlerCallback for ControlledFragmentClosureHandler<'_, F>
{
    const RESUMES_CAUGHT_PANIC: bool = true;

    #[inline]
    fn native_poll_callback(&mut self) -> Option<NativePollCallback<'_, aeron_controlled_fragment_handler_t>> {
        // The poll borrows `self` until it returns, so the closure cannot move while C uses it
        self.assembler.handler_mut().set(&mut self.handler);
        self.assembler.native_poll_callback()
    }

    #[inline]
    fn handle_aeron_controlled_fragment_handler(
        &mut self, buffer: &[u8], header: &AeronHeader<Borrowed<aeron_header_t>>,
    ) -> aeron_controlled_fragment_handler_action_t {
        self.assembler.handler_mut().set(&mut self.handler);
        self.assembler.handle_aeron_controlled_fragment_handler(buffer, header)
    }
}


// Archive-only hand-written wrapper code, appended after `aeron_custom.rs` into the
// generated `aeron_custom.rs` of rusteron-archive ONLY. Unlike the common custom file,
// this one may reference archive-only types (AeronArchive, AeronArchiveContext, ...).

// SAFETY: native proxy deletion runs before its parent dependencies drop.
unsafe impl NativeResource for aeron_archive_proxy_t {
    type Policy = LocalResource;
    type Pointer = ReloadPointer;
}

// SAFETY: native init writes into the owner's stable value and does not own its storage.
unsafe impl NativeResource for aeron_archive_replay_params_t {
    type Policy = LocalResource;
    type Pointer = ReloadPointer<InlineResourceValue<Self>>;
}

// SAFETY: native init writes into the owner's stable value. Builder inputs use dependencies.
unsafe impl NativeResource for aeron_archive_replication_params_t {
    type Policy = LocalResource;
    type Pointer = ReloadPointer<InlineResourceValue<Self>>;
}

impl AeronArchiveProxy {
    /// Creates a native proxy and retains its context and publication through cleanup.
    pub fn new(
        ctx: &AeronArchiveContext,
        exclusive_publication: &AeronExclusivePublication,
        retry_attempts: i32,
    ) -> Result<Self, AeronCError> {
        let pointer = ManagedCResource::<aeron_archive_proxy_t>::initialise(|output| {
            // SAFETY: both parents own live native objects. C initializes output on success.
            let result = unsafe {
                aeron_archive_proxy_create(
                    output,
                    ctx.get_inner(),
                    exclusive_publication.get_inner(),
                    retry_attempts,
                )
            };
            #[cfg(feature = "log-c-bindings")]
            log::info!(
                "aeron_archive_proxy_create({:p}, {:p}, {retry_attempts}) -> {result}",
                ctx.get_inner(),
                exclusive_publication.get_inner()
            );
            result
        })?;
        let resource = CResource::new(ResourceRef::new(ManagedCResource::with_pointer(
            pointer,
            Some(Box::new(|pointer| {
                // SAFETY: this owner deletes the proxy once. Rust owns the publication
                // separately, so detach it before C's delete would close it again.
                unsafe {
                    (**pointer).exclusive_publication = std::ptr::null_mut();
                    let result = aeron_archive_proxy_delete(*pointer);
                    #[cfg(feature = "log-c-bindings")]
                    log::info!("aeron_archive_proxy_delete({:p}) -> {result}", *pointer);
                    result
                }
            })),
            false,
        )));
        resource.add_handle_dependency(ctx);
        resource.add_handle_dependency(exclusive_publication);
        Ok(Self { inner: resource.into() })
    }
}

/// Supplies binary credentials for archive connections and challenge responses.
///
/// Aeron can request initial credentials again when it retries a connection.
/// Each connection retains its supplier until native cleanup finishes. Rusteron
/// owns returned vectors, with their capacity, until Aeron frees them or the supplier drops.
/// A callback panic returns no credentials to C.
pub trait AeronArchiveCredentials: 'static {
    fn encoded_credentials(&mut self) -> Vec<u8>;

    /// Respond to a binary challenge. The default supplies an empty response.
    fn on_challenge(&mut self, _challenge: &[u8]) -> Vec<u8> {
        Vec::new()
    }
}

struct StaticArchiveCredentials(Vec<u8>);

impl AeronArchiveCredentials for StaticArchiveCredentials {
    fn encoded_credentials(&mut self) -> Vec<u8> {
        self.0.clone()
    }
}

struct ArchiveCredentialsBuffer {
    native: aeron_archive_encoded_credentials_t,
    _data: Vec<u8>,
}

struct ArchiveCredentialsState<T> {
    supplier: T,
    // C keeps pointers into these boxes. Their addresses must stay fixed as the Vec grows.
    // The read-only supplier getters do not call on_free. The supplier owns those
    // buffers until it drops.
    allocations: Vec<Box<ArchiveCredentialsBuffer>>,
}

impl<T> ArchiveCredentialsState<T> {
    fn allocate(&mut self, bytes: Vec<u8>) -> *mut aeron_archive_encoded_credentials_t {
        let Ok(length) = u32::try_from(bytes.len()) else {
            return std::ptr::null_mut();
        };
        let mut buffer = Box::new(ArchiveCredentialsBuffer {
            native: aeron_archive_encoded_credentials_t { data: bytes.as_ptr().cast(), length },
            _data: bytes,
        });
        let pointer = &mut buffer.native as *mut _;
        self.allocations.push(buffer);
        pointer
    }
}

unsafe extern "C" fn archive_credentials_encoded<T: AeronArchiveCredentials>(
    clientd: *mut std::os::raw::c_void,
) -> *mut aeron_archive_encoded_credentials_t {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: the context and its connections retain the registered Handler.
        let mut state = unsafe { Handler::<ArchiveCredentialsState<T>>::lock_raw(clientd) };
        let bytes = state.supplier.encoded_credentials();
        state.allocate(bytes)
    }))
    .unwrap_or(std::ptr::null_mut())
}

unsafe extern "C" fn archive_credentials_challenge<T: AeronArchiveCredentials>(
    challenge: *mut aeron_archive_encoded_credentials_t,
    clientd: *mut std::os::raw::c_void,
) -> *mut aeron_archive_encoded_credentials_t {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: Aeron supplies a live challenge valid throughout this callback.
        let Some(challenge) = (unsafe { challenge.as_ref() }) else {
            return std::ptr::null_mut();
        };
        let bytes = if challenge.length == 0 {
            &[]
        } else {
            if challenge.data.is_null() || challenge.length as usize > isize::MAX as usize {
                return std::ptr::null_mut();
            }
            // SAFETY: Aeron supplies length readable bytes for this callback.
            // The supplier's signature prevents it from retaining the slice.
            unsafe { std::slice::from_raw_parts(challenge.data.cast::<u8>(), challenge.length as usize) }
        };
        // SAFETY: the context and its connections retain the registered Handler.
        let mut state = unsafe { Handler::<ArchiveCredentialsState<T>>::lock_raw(clientd) };
        let response = state.supplier.on_challenge(bytes);
        state.allocate(response)
    }))
    .unwrap_or(std::ptr::null_mut())
}

unsafe extern "C" fn archive_credentials_free<T: AeronArchiveCredentials>(
    credentials: *mut aeron_archive_encoded_credentials_t,
    clientd: *mut std::os::raw::c_void,
) {
    if credentials.is_null() {
        return;
    }
    // SAFETY: the context retains the Handler through this cleanup callback.
    let mut state = unsafe { Handler::<ArchiveCredentialsState<T>>::lock_raw(clientd) };
    if let Some(index) = state
        .allocations
        .iter()
        .position(|buffer| std::ptr::eq(&buffer.native, credentials))
    {
        state.allocations.swap_remove(index);
    }
}

impl AeronArchiveContext {
    /// Copy binary credentials for subsequent archive connections.
    ///
    /// ```
    /// #![forbid(unsafe_code)]
    /// use rusteron_archive::{AeronArchiveContext, AeronCError};
    /// fn archive_context(credentials: &[u8]) -> Result<AeronArchiveContext, AeronCError> {
    ///     let mut context = AeronArchiveContext::new()?;
    ///     context.set_credentials(credentials)?;
    ///     Ok(context)
    /// }
    /// ```
    ///
    /// Changing this context does not change credentials already copied into a connection.
    pub fn set_credentials(&mut self, credentials: &[u8]) -> Result<(), AeronCError> {
        self.inner.check_configurable()?;
        u32::try_from(credentials.len())
            .map_err(|_| AeronCError::with_message(-1, "credentials exceed the native u32 length limit"))?;
        self.set_credentials_supplier_handler(StaticArchiveCredentials(credentials.to_vec()))
    }

    /// Set a credentials supplier for initial authentication and challenge responses.
    ///
    /// Rusteron releases the supplier after its last context or connection drops.
    /// Existing connections keep their supplier when this context replaces it.
    pub fn set_credentials_supplier_handler<T: AeronArchiveCredentials>(
        &mut self,
        supplier: T,
    ) -> Result<(), AeronCError> {
        self.inner.check_configurable()?;
        let handler = Handler::new(ArchiveCredentialsState {
            supplier,
            allocations: Vec::new(),
        });
        // SAFETY: these callbacks use the registered Handler's type. The native
        // setter stores its pointer. The context retains the Handler through cleanup
        // and copies that ownership into each connection.
        let result = unsafe {
            aeron_archive_context_set_credentials_supplier(
                self.get_inner(),
                Some(archive_credentials_encoded::<T>),
                Some(archive_credentials_challenge::<T>),
                Some(archive_credentials_free::<T>),
                handler.as_raw(),
            )
        };
        if result < 0 {
            return Err(AeronCError::from_code(result));
        }
        self.inner
            .as_owned()
            .ok_or_else(|| AeronCError::with_message(-1, format!("set_credentials_supplier_handler error")))?
            .replace_callback_dependency("archive_credentials", Some(handler));
        Ok(())
    }
}

impl<S: ResourceStorage<aeron_archive_credentials_supplier_t>> AeronArchiveCredentialsSupplier<S> {
    /// Return the supplied credentials, or `None` if the supplier has none.
    #[inline]
    pub fn encoded_credentials(&self) -> Option<Ref<'_, AeronArchiveEncodedCredentials>> {
        let result = unsafe { aeron_archive_credentials_supplier_encoded_credentials(self.get_inner()) };
        #[cfg(feature = "log-c-bindings")]
        log::info!("archive credentials supplied: {}", !result.is_null());
        std::ptr::NonNull::new(result)
            .map(|ptr| unsafe { Ref::new(AeronArchiveEncodedCredentials::from_ptr(ptr.as_ptr())) })
    }

    /// Return credentials for the challenge, or `None` if the supplier has none.
    #[inline]
    pub fn on_challenge(
        &self,
        encoded_challenge: &AeronArchiveEncodedCredentials,
    ) -> Option<Ref<'_, AeronArchiveEncodedCredentials>> {
        let result =
            unsafe { aeron_archive_credentials_supplier_on_challenge(self.get_inner(), encoded_challenge.get_inner()) };
        #[cfg(feature = "log-c-bindings")]
        log::info!("archive challenge response supplied: {}", !result.is_null());
        std::ptr::NonNull::new(result)
            .map(|ptr| unsafe { Ref::new(AeronArchiveEncodedCredentials::from_ptr(ptr.as_ptr())) })
    }
}

impl<'a, S: ResourceStorage<aeron_archive_credentials_supplier_t>> Ref<'a, AeronArchiveCredentialsSupplier<S>> {
    /// Return the supplied credentials, or `None` if the supplier has none.
    #[inline]
    pub fn encoded_credentials(&self) -> Option<Ref<'a, AeronArchiveEncodedCredentials>> {
        self.value.encoded_credentials().map(|view| Ref::new(view.value))
    }
}

impl<S: ResourceStorage<aeron_archive_context_t>> AeronArchiveContext<S> {
    /// Attach a client that Rust continues to own. Aeron Archive must not close it.
    pub fn set_aeron(&self, aeron: &Aeron) -> Result<i32, AeronCError> {
        self.inner.check_configurable()?;
        if self.get_owns_aeron_client() {
            return Err(AeronCError::with_message(
                -1,
                "archive context already owns a native client",
            ));
        }
        let Some(owner) = self.inner.as_owned() else {
            return Err(AeronCError::with_message(
                -1,
                "archive context requires owning heap storage",
            ));
        };
        if aeron.inner.as_owned().is_none() {
            return Err(AeronCError::with_message(-1, "client requires owning heap storage"));
        }
        let result = unsafe { aeron_archive_context_set_aeron(self.get_inner(), aeron.get_inner()) };
        if result < 0 {
            return Err(AeronCError::from_code(result));
        }
        owner.add_handle_dependency(aeron);
        Ok(result)
    }

    /// Rust owns clients passed to `set_aeron`; transferring their ownership to C
    /// would leave every Rust handle pointing at freed memory.
    pub fn set_owns_aeron_client(&self, owns_aeron_client: bool) -> Result<i32, AeronCError> {
        self.inner.check_configurable()?;
        if owns_aeron_client || self.get_owns_aeron_client() {
            return Err(AeronCError::with_message(
                -1,
                "native ownership of the client cannot be changed",
            ));
        }
        let result = unsafe { aeron_archive_context_set_owns_aeron_client(self.get_inner(), false) };
        if result < 0 {
            Err(AeronCError::from_code(result))
        } else {
            Ok(result)
        }
    }
}

impl<S: ResourceStorage<aeron_archive_persistent_subscription_context_t>> AeronArchivePersistentSubscriptionContext<S> {
    /// Retain the client for as long as native code can use this context.
    pub fn set_aeron(&self, aeron: &Aeron) -> Result<i32, AeronCError> {
        self.inner.check_configurable()?;
        let Some(owner) = self.inner.as_owned() else {
            return Err(AeronCError::with_message(
                -1,
                "persistent subscription context requires owning storage",
            ));
        };
        let client_owner = aeron
            .inner
            .as_owned()
            .ok_or_else(|| AeronCError::with_message(-1, "client requires owning storage"))?;
        let result =
            unsafe { aeron_archive_persistent_subscription_context_set_aeron(self.get_inner(), aeron.get_inner()) };
        if result < 0 {
            return Err(AeronCError::from_code(result));
        }
        owner.replace_resource_dependency("persistent_subscription_client", client_owner.clone());
        Ok(result)
    }

    /// Copy the Archive configuration for this subscription. The copy keeps the
    /// source context and the callbacks installed at the time of the copy alive.
    pub fn set_archive_context(&self, context: &AeronArchiveContext) -> Result<i32, AeronCError> {
        self.inner.check_configurable()?;
        let Some(owner) = self.inner.as_owned() else {
            return Err(AeronCError::with_message(
                -1,
                "persistent subscription context requires owning storage",
            ));
        };
        let context_owner = context
            .inner
            .as_owned()
            .ok_or_else(|| AeronCError::with_message(-1, "archive context requires owning storage"))?;
        let mut copy = ManagedCResource::<aeron_archive_context_t>::new(
            |copy| unsafe {
                let source = context.get_inner();
                let result = aeron_archive_context_duplicate(copy, source);
                if result >= 0 {
                    // The duplicate must not close the source's native client.
                    if (*source).owns_aeron_client {
                        (**copy).owns_aeron_client = false;
                        (**copy).aeron = std::ptr::null_mut();
                    }
                    // Aeron will allocate fresh state when it concludes the copy.
                    if (*source).owns_idle_strategy {
                        (**copy).idle_strategy_func = None;
                        (**copy).idle_strategy_state = std::ptr::null_mut();
                    }
                }
                result
            },
            Some(Box::new(|copy| unsafe { aeron_archive_context_close(*copy) })),
            false,
        )?;
        copy.retain_parent_with_dependencies(context_owner);
        let copy = ResourceRef::new(copy);
        let result =
            unsafe { aeron_archive_persistent_subscription_context_set_archive_context(self.get_inner(), copy.get()) };
        if result < 0 {
            return Err(AeronCError::from_code(result));
        }
        owner.replace_resource_dependency("persistent_subscription_archive_context", copy);
        Ok(result)
    }
}

impl AeronArchiveProxy {
    /// Release this proxy. Other owning clones keep its native allocation alive.
    pub fn delete(self) -> Result<(), AeronCError> {
        let result = self.inner.close_resource_deferred_if_shared();
        drop(self);
        result
    }
}

impl AeronArchiveErrorCode {
    /// Maps a wire error code or a native Archive error code to its variant.
    ///
    /// Wire codes 0 through 16 map to native codes 200 through 216. Other values
    /// use [`Self::from_native_code`]. For `aeron_errcode()` and error handlers,
    /// use `from_native_code` to avoid confusing system errors with wire codes.
    pub const fn from_code(code: i32) -> Self {
        let last_wire_code = (AERON_ARCHIVE_ERROR_CODE_INVALID_POSITION - AERON_ARCHIVE_ERROR_CODE_GENERIC) as i32;
        if code >= 0 && code <= last_wire_code {
            Self::from_native_code(code + AERON_ARCHIVE_ERROR_CODE_GENERIC as i32)
        } else {
            Self::from_native_code(code)
        }
    }

    /// Resource-exhaustion codes. The operation can succeed later once capacity frees up
    /// (a replay/recording slot or storage). Everything else is a state/identity error:
    /// fix the request, don't retry it blindly.
    pub const fn is_resource_exhausted(&self) -> bool {
        matches!(self, Self::MaxReplays | Self::MaxRecordings | Self::StorageSpace)
    }
}

/// A typed archive control-session error: the [`AeronArchiveErrorCode`] plus the full
/// message from the archive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AeronArchiveError {
    pub code: AeronArchiveErrorCode,
    /// Borrowed for messages from Rust checks, owned for text copied from native code
    pub message: std::borrow::Cow<'static, str>,
}

impl AeronArchiveError {
    /// Captures the current thread's native Archive error after a failed C call.
    ///
    /// Reads the error code before copying its message. `code` is the failed call's
    /// return value, used only when Aeron has not set a thread-local error code.
    /// Message contents never determine the error code.
    /// Allocates for the message so it survives later native calls and thread exit.
    #[cold]
    pub fn from_code(code: i32) -> Self {
        // SAFETY: Aeron returns the calling thread's integer error code.
        let native_code = unsafe { aeron_errcode() };
        Self {
            code: AeronArchiveErrorCode::from_native_code(if native_code == 0 { code } else { native_code }),
            message: Aeron::errmsg_owned().into(),
        }
    }

    /// A Rust check rejected the call before C ran, so there is no native error to read.
    /// Generated Archive methods reach this through their `AeronCError` token substitution
    #[cold]
    #[allow(dead_code)]
    pub(crate) fn with_message(code: i32, message: &'static str) -> Self {
        Self {
            code: AeronArchiveErrorCode::from_native_code(code),
            message: message.into(),
        }
    }
}

/// Preserves the native code and captured message when using `?` in code that
/// returns [`AeronCError`]. Use [`AeronArchiveErrorCode::from_native_code`] to
/// recover the Archive variant from its code.
impl From<AeronArchiveError> for AeronCError {
    fn from(err: AeronArchiveError) -> Self {
        AeronCError::with_message(err.code.as_native_code(), err.message)
    }
}

impl std::fmt::Display for AeronArchiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "archive error {:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for AeronArchiveError {}

impl<S: ResourceStorage<aeron_counters_reader_t>> AeronCountersReader<S> {
    /// Copies the source identity into `destination`, including a trailing NUL if nonempty.
    /// Returns the number of bytes copied, excluding that terminator.
    pub fn aeron_archive_recording_pos_get_source_identity(
        &self,
        counter_id: i32,
        destination: &mut [u8],
    ) -> Result<usize, AeronCError> {
        // len_p is an in/out capacity, not an output-only primitive.
        let mut length = destination.len();
        let result = unsafe {
            aeron_archive_recording_pos_get_source_identity(
                self.get_inner(),
                counter_id,
                destination.as_mut_ptr().cast(),
                &mut length,
            )
        };
        if result < 0 {
            return Err(AeronCError::from_code(result));
        }
        Ok(length)
    }
}

impl AeronArchivePersistentSubscription {
    /// Borrows the C context without transferring ownership.
    ///
    /// # Safety
    ///
    /// The subscription must be open. The returned pointer must not be closed or used
    /// after the subscription closes; it does not retain the subscription's dependencies.
    pub unsafe fn get_persistent_subscription_context(&self) -> *mut aeron_archive_persistent_subscription_context_t {
        unsafe { aeron_archive_persistent_subscription_get_persistent_subscription_context(self.get_inner()) }
    }

    // `get_and_own_persistent_subscription_context` is intentionally omitted: `build`
    // already moves the context into Rust ownership, so a second transfer would double free

    /// The error code of a failed subscription, or `None` while it has not failed. Copies the
    /// failure message into `message`, reusing its capacity
    pub fn failure_reason(&self, message: &mut String) -> Option<i32> {
        let mut code = 0;
        let mut text = std::ptr::null();
        if !unsafe { aeron_archive_persistent_subscription_failure_reason(self.get_inner(), &mut code, &mut text) } {
            return None;
        }
        message.clear();
        if !text.is_null() {
            // The message lives in the subscription and is copied before any other call
            message.push_str(&unsafe { std::ffi::CStr::from_ptr(text) }.to_string_lossy());
        }
        Some(code)
    }
}

impl AeronArchiveReplayMerge {
    /// Create a replay merge that moves `subscription` from a replay of `recording_id` onto
    /// the live stream. `subscription` must be a manual-control multi-destination subscription
    ///
    /// The merge takes the archive client because it reads the archive's control responses
    /// until it finishes. Any other request on that archive meanwhile can take a response the
    /// merge is waiting for and stall it until `merge_progress_timeout_ms`. Pass
    /// `archive.clone()` only if you need the archive afterwards, and leave it unused until
    /// the merge is dropped
    pub fn new(
        subscription: &AeronSubscription,
        archive: AeronArchive,
        replay_channel: &std::ffi::CStr,
        replay_destination: &std::ffi::CStr,
        live_destination: &std::ffi::CStr,
        recording_id: i64,
        start_position: i64,
        epoch_clock: i64,
        merge_progress_timeout_ms: i64,
    ) -> Result<Self, AeronCError> {
        // The merge keeps its own reference to the archive, so `archive` can drop here
        Self::new_native(
            subscription,
            &archive,
            replay_channel,
            replay_destination,
            live_destination,
            recording_id,
            start_position,
            epoch_clock,
            merge_progress_timeout_ms,
        )
    }
}

/// Fluent builder for [`AeronArchiveReplayParams`], starting from aeron's defaults
/// (every field `AERON_NULL_VALUE`: replay from the recording start to its end, with the
/// context-default file IO length and no bounding counter).
#[derive(Debug, Clone)]
pub struct AeronArchiveReplayParamsBuilder {
    bounding_limit_counter_id: i32,
    file_io_max_length: i32,
    position: i64,
    length: i64,
    replay_token: i64,
    subscription_registration_id: i64,
}

impl AeronArchiveReplayParams {
    pub const fn builder() -> AeronArchiveReplayParamsBuilder {
        AeronArchiveReplayParamsBuilder {
            bounding_limit_counter_id: AERON_NULL_VALUE,
            file_io_max_length: AERON_NULL_VALUE,
            position: AERON_NULL_VALUE as i64,
            length: AERON_NULL_VALUE as i64,
            replay_token: AERON_NULL_VALUE as i64,
            subscription_registration_id: AERON_NULL_VALUE as i64,
        }
    }
}

impl AeronArchiveReplayParamsBuilder {
    /// Start the replay from this position (default: the recording's start).
    pub const fn position(mut self, position: i64) -> Self {
        self.position = position;
        self
    }

    /// Replay this many bytes (default: to the recording's end).
    pub const fn length(mut self, length: i64) -> Self {
        self.length = length;
        self
    }

    /// Follow a live recording after the recorded portion (`length = i64::MAX`).
    pub const fn follow_live(mut self) -> Self {
        self.length = i64::MAX;
        self
    }

    /// Bound the replay by this counter (triggers a bounded replay request).
    pub const fn bounded_by(mut self, counter_id: i32) -> Self {
        self.bounding_limit_counter_id = counter_id;
        self
    }

    /// Maximum size of an archive file IO operation during the replay.
    pub const fn file_io_max_length(mut self, length: i32) -> Self {
        self.file_io_max_length = length;
        self
    }

    /// Token for replays where the initiating image did not create the archive session.
    pub const fn replay_token(mut self, token: i64) -> Self {
        self.replay_token = token;
        self
    }

    /// Subscription registration id for response-channel replays on an existing channel.
    pub const fn subscription_registration_id(mut self, registration_id: i64) -> Self {
        self.subscription_registration_id = registration_id;
        self
    }

    /// Build parameters in inline storage without a Rust heap owner.
    /// Native replay calls borrow them only until the call returns.
    #[inline]
    pub fn build_inline(self) -> AeronArchiveReplayParams<Inline<aeron_archive_replay_params_t>> {
        AeronArchiveReplayParams::from_native(aeron_archive_replay_params_t {
            bounding_limit_counter_id: self.bounding_limit_counter_id,
            file_io_max_length: self.file_io_max_length,
            position: self.position,
            length: self.length,
            replay_token: self.replay_token,
            subscription_registration_id: self.subscription_registration_id,
        })
    }

    pub fn build(self) -> Result<AeronArchiveReplayParams, AeronCError> {
        AeronArchiveReplayParams::new(
            self.bounding_limit_counter_id,
            self.file_io_max_length,
            self.position,
            self.length,
            self.replay_token,
            self.subscription_registration_id,
        )
    }
}

struct ReplicationInputs {
    // Native wrapper methods can access this descriptor through mutable pointers.
    credentials: std::cell::UnsafeCell<aeron_archive_encoded_credentials_t>,
    live_destination: std::borrow::Cow<'static, [u8]>,
    replication_channel: std::borrow::Cow<'static, [u8]>,
    src_response_channel: std::borrow::Cow<'static, [u8]>,
    _credentials: std::borrow::Cow<'static, [u8]>,
}

/// Replication params with owned strings and credentials.
/// Clones of the params retain those allocations too.
pub struct AeronArchiveReplicationParamsOwned {
    params: AeronArchiveReplicationParams,
}

impl std::ops::Deref for AeronArchiveReplicationParamsOwned {
    type Target = AeronArchiveReplicationParams;

    fn deref(&self) -> &Self::Target {
        &self.params
    }
}

/// Fluent builder for [`AeronArchiveReplicationParams`], starting from aeron's defaults:
/// replicate into a **new** recording at the destination, no live merge, the context's
/// default replication channel, and no credentials.
#[derive(Debug, Clone, Default)]
pub struct AeronArchiveReplicationParamsBuilder {
    stop_position: Option<i64>,
    dst_recording_id: Option<i64>,
    live_destination: Option<Result<Vec<u8>, std::ffi::NulError>>,
    replication_channel: Option<Result<Vec<u8>, std::ffi::NulError>>,
    src_response_channel: Option<Result<Vec<u8>, std::ffi::NulError>>,
    channel_tag_id: Option<i64>,
    subscription_tag_id: Option<i64>,
    file_io_max_length: Option<i32>,
    replication_session_id: Option<i32>,
    encoded_credentials: Option<Result<Vec<u8>, std::ffi::NulError>>,
}

impl AeronArchiveReplicationParams {
    pub fn builder() -> AeronArchiveReplicationParamsBuilder {
        AeronArchiveReplicationParamsBuilder::default()
    }
}

// Keep the terminator and spare capacity when a setter replaces its text.
fn replace_replication_text(
    slot: &mut Option<Result<Vec<u8>, std::ffi::NulError>>,
    value: &str,
) {
    if let Some(Ok(bytes)) = slot.as_mut() {
        if !value.as_bytes().contains(&0) {
            if bytes.len() == value.len() + 1 {
                bytes[..value.len()].copy_from_slice(value.as_bytes());
                return;
            }
            bytes.clear();
            bytes.reserve(value.len() + 1);
            bytes.extend_from_slice(value.as_bytes());
            bytes.push(0);
            return;
        }
    }
    *slot = Some(std::ffi::CString::new(value).map(std::ffi::CString::into_bytes_with_nul));
}

impl AeronArchiveReplicationParamsBuilder {
    /// Stop the replication at this position (default: continuous until synced).
    pub fn stop_position(mut self, position: i64) -> Self {
        self.stop_position = Some(position);
        self
    }

    /// Extend this existing recording at the destination (default: create a new one).
    pub fn extend_recording(mut self, dst_recording_id: i64) -> Self {
        self.dst_recording_id = Some(dst_recording_id);
        self
    }

    /// Merge to this live destination once caught up (default: no merge).
    pub fn live_destination(mut self, destination: &str) -> Self {
        replace_replication_text(&mut self.live_destination, destination);
        self
    }

    /// Channel to replicate over (default: the context's replication channel).
    pub fn replication_channel(mut self, channel: &str) -> Self {
        replace_replication_text(&mut self.replication_channel, channel);
        self
    }

    /// Source archive response channel when replicating over response channels.
    pub fn src_response_channel(mut self, channel: &str) -> Self {
        replace_replication_text(&mut self.src_response_channel, channel);
        self
    }

    /// Tag for the destination archive's replication subscription channel.
    pub fn channel_tag_id(mut self, tag: i64) -> Self {
        self.channel_tag_id = Some(tag);
        self
    }

    /// Subscription tag for the destination archive's replication subscription.
    pub fn subscription_tag_id(mut self, tag: i64) -> Self {
        self.subscription_tag_id = Some(tag);
        self
    }

    /// Maximum size of a file IO operation during the replay driving the replication.
    pub fn file_io_max_length(mut self, length: i32) -> Self {
        self.file_io_max_length = Some(length);
        self
    }

    /// Session id for the replicated recording (default: keep the source's session id).
    pub fn replication_session_id(mut self, session_id: i32) -> Self {
        self.replication_session_id = Some(session_id);
        self
    }

    /// Credentials passed to the source archive (simple authentication only).
    pub fn encoded_credentials(mut self, credentials: &str) -> Self {
        replace_replication_text(&mut self.encoded_credentials, credentials);
        self
    }

    /// Borrow parameters for one synchronous native call without an owning params allocation.
    /// The builder retains its strings and can be reused after the call.
    ///
    /// ```compile_fail
    /// use rusteron_archive::AeronArchiveReplicationParams;
    /// let builder = AeronArchiveReplicationParams::builder();
    /// let escaped = builder.with_params(|params| params.encoded_credentials()).unwrap();
    /// escaped.length();
    /// ```
    #[inline]
    pub fn with_params<R>(&self,
        call: impl for<'a> FnOnce(&AeronArchiveReplicationParams<ScopedInline<'a, aeron_archive_replication_params_t>>) -> R,
    ) -> Result<R, AeronCError> {
        fn text(value: &Option<Result<Vec<u8>, std::ffi::NulError>>) -> Result<&std::ffi::CStr, AeronCError> {
            match value {
                Some(Ok(value)) => {
                    // SAFETY: setters retain one trailing NUL and reject interior NULs.
                    Ok(unsafe { std::ffi::CStr::from_bytes_with_nul_unchecked(value) })
                },
                Some(Err(_)) => Err(AeronCError::from_code(PARSE_CSTR_ERROR_CODE)),
                None => Ok(c""),
            }
        }
        let live = text(&self.live_destination)?;
        let channel = text(&self.replication_channel)?;
        let response = text(&self.src_response_channel)?;
        let credentials = text(&self.encoded_credentials)?;
        let length = u32::try_from(credentials.to_bytes().len())
            .map_err(|_| AeronCError::with_message(-1, "credentials exceed the native u32 length limit"))?;
        let mut credentials = aeron_archive_encoded_credentials_t { data: credentials.as_ptr(), length };
        let mut native = std::mem::MaybeUninit::uninit();
        // SAFETY: C initializes every field before Rust reads the parameters.
        let code = unsafe { aeron_archive_replication_params_init(native.as_mut_ptr()) };
        if code < 0 { return Err(AeronCError::from_code(code)); }
        let mut native = unsafe { native.assume_init() };
        if let Some(value) = self.stop_position { native.stop_position = value; }
        if let Some(value) = self.dst_recording_id { native.dst_recording_id = value; }
        if let Some(value) = self.channel_tag_id { native.channel_tag_id = value; }
        if let Some(value) = self.subscription_tag_id { native.subscription_tag_id = value; }
        if let Some(value) = self.file_io_max_length { native.file_io_max_length = value; }
        if let Some(value) = self.replication_session_id { native.replication_session_id = value; }
        native.live_destination = live.as_ptr();
        native.replication_channel = channel.as_ptr();
        native.src_response_channel = response.as_ptr();
        native.encoded_credentials = &raw mut credentials;
        // The closure cannot return a view of these parameters or their stack descriptor.
        let params = AeronArchiveReplicationParams::from_resource(ScopedInline {
            value: Inline::new(native), _owner: std::marker::PhantomData,
        });
        Ok(call(&params))
    }

    pub fn build(self) -> Result<AeronArchiveReplicationParamsOwned, AeronCError> {
        let c_string = |value: Option<Result<Vec<u8>, std::ffi::NulError>>| {
            match value {
                Some(value) => value.map(std::borrow::Cow::Owned)
                    .map_err(|_| AeronCError::from_code(PARSE_CSTR_ERROR_CODE)),
                None => Ok(std::borrow::Cow::Borrowed(&b"\0"[..])),
            }
        };
        let live_destination = c_string(self.live_destination)?;
        let replication_channel = c_string(self.replication_channel)?;
        let src_response_channel = c_string(self.src_response_channel)?;
        let credentials_str = c_string(self.encoded_credentials)?;
        let credentials_len = u32::try_from(credentials_str.len() - 1)
            .map_err(|_| AeronCError::with_message(-1, "credentials exceed the native u32 length limit"))?;
        // A dependency keeps this descriptor and its text alive after a params clone.
        let inputs = std::rc::Rc::new(ReplicationInputs {
            credentials: std::cell::UnsafeCell::new(aeron_archive_encoded_credentials_t { data: credentials_str.as_ptr().cast(), length: credentials_len }),
            live_destination,
            replication_channel,
            src_response_channel,
            _credentials: credentials_str,
        });
        let native = aeron_archive_replication_params_t {
            stop_position: self.stop_position.unwrap_or(AERON_NULL_VALUE as i64),
            dst_recording_id: self.dst_recording_id.unwrap_or(AERON_NULL_VALUE as i64),
            live_destination: inputs.live_destination.as_ptr().cast(),
            replication_channel: inputs.replication_channel.as_ptr().cast(),
            src_response_channel: inputs.src_response_channel.as_ptr().cast(),
            channel_tag_id: self.channel_tag_id.unwrap_or(AERON_NULL_VALUE as i64),
            subscription_tag_id: self.subscription_tag_id.unwrap_or(AERON_NULL_VALUE as i64),
            file_io_max_length: self.file_io_max_length.unwrap_or(AERON_NULL_VALUE),
            replication_session_id: self.replication_session_id.unwrap_or(AERON_NULL_VALUE),
            encoded_credentials: inputs.credentials.get(),
        };
        let params = AeronArchiveReplicationParams::from_resource(CResource::owned_value(native));
        params.inner.add_dependency(inputs);
        Ok(AeronArchiveReplicationParamsOwned { params })
    }
}

/// Borrow the context for as long as this retained handle is alive.
///
/// ```compile_fail,E0505
/// # use rusteron_archive::RetainedArchiveContext;
/// fn use_after_drop(handle: RetainedArchiveContext) {
///     let context = handle.as_ref();
///     drop(handle);
///     context.get_control_request_stream_id();
/// }
/// ```
///
/// ```compile_fail,E0505
/// # use rusteron_archive::RetainedArchiveContext;
/// fn nested_ref_after_drop(handle: RetainedArchiveContext) {
///     let client = handle.as_ref().get_aeron();
///     drop(handle);
///     client.is_closed();
/// }
/// ```
/// A connected archive context kept alive by its native archive owner.
pub type RetainedArchiveContext =
    OwnedWithReference<ResourceRef<ManagedCResource<aeron_archive_t>>, AeronArchiveContext>;

impl AeronArchive {
    /// Keep the archive's context alive after the original archive handle is
    /// dropped or closed. Cloning this handle also keeps the archive alive.
    /// Ordinary `get_archive_context()` borrows the archive without cloning it.
    ///
    /// This fails for an uninitialised archive or after native context ownership
    /// has been transferred away from the archive.
    ///
    /// ```no_run
    /// # use rusteron_archive::*;
    /// # fn example(archive: AeronArchive) -> Result<(), AeronCError> {
    /// let context = archive.retain_archive_context()?;
    /// archive.close()?;
    /// let _stream_id = context.as_ref().get_control_request_stream_id();
    /// # Ok(()) }
    /// ```
    pub fn retain_archive_context(&self) -> Result<RetainedArchiveContext, AeronCError> {
        let Some(archive_owner) = self.inner.as_owned() else {
            return Err(AeronCError::with_message(
                -1,
                "archive requires owning, live heap storage",
            ));
        };
        let archive = archive_owner.get();
        if archive.is_null() {
            return Err(AeronCError::with_message(
                -1,
                "archive requires owning, live heap storage",
            ));
        }
        // The checked heap owner keeps the native struct at this address.
        let (owns_context, context) = unsafe { ((*archive).owns_ctx, (*archive).ctx) };
        if !owns_context {
            return Err(AeronCError::with_message(-1, "archive does not own its context"));
        }
        if context.is_null() {
            return Err(AeronCError::with_message(-1, "archive context is null"));
        }
        // SAFETY: the native archive owns this context. Its shared Rust owner
        // defers close until this handle and all its clones have dropped.
        Ok(unsafe { OwnedWithReference::new(archive_owner.clone(), context) })
    }

    /// Connect to an Aeron Archive in one call: context wiring, async connect, and a
    /// bounded blocking poll.
    ///
    /// To tune error handlers, credentials, recording-signal consumers or
    /// message timeouts, build the [`AeronArchiveContext`] yourself and use
    /// [`AeronArchiveAsyncConnect`]. The context used here is retrievable afterwards via
    /// [`Self::get_archive_context`].
    pub fn connect(
        aeron: &Aeron,
        control_request_channel: &str,
        control_response_channel: &str,
        recording_events_channel: Option<&str>,
        timeout: std::time::Duration,
    ) -> Result<AeronArchive, AeronCError> {
        let ctx = AeronArchiveContext::new()?;
        ctx.set_aeron(aeron)?;
        ctx.set_control_request_channel(&control_request_channel.into_c_string())?;
        ctx.set_control_response_channel(&control_response_channel.into_c_string())?;
        if let Some(events) = recording_events_channel {
            ctx.set_recording_events_channel(&events.into_c_string())?;
        }
        AeronArchiveAsyncConnect::new_with_aeron(&ctx, aeron)?.poll_blocking(timeout)
    }
}

impl AeronArchive {
    /// Typed variant of [`Self::poll_for_error_response_as_string`]: polls the control
    /// response stream once and returns the archive error it carries, or `Ok(None)` when
    /// the stream is clean.
    ///
    /// Reads the numeric error code and full message from the native response poller.
    /// Returns an error response even when its message is empty.
    ///
    /// Do not call it, or any other request on this archive, while an `AeronArchiveReplayMerge`
    /// on it is in progress: the merge reads the same responses, and one taken here stalls it
    /// until its progress timeout. The merge reports archive errors itself, as `Err` from its
    /// poll.
    pub fn poll_for_error(&self) -> Result<Option<AeronArchiveError>, AeronCError> {
        // Aeron still fills the response poller when no text buffer is requested.
        // Reading that result avoids a temporary buffer and message truncation.
        self.poll_for_error_response(&mut [])?;
        let poller = self.control_response_poller();
        if !poller.is_poll_complete()
            || !poller.is_control_response()
            || !poller.is_code_error()
            || poller.control_session_id() != self.control_session_id()
        {
            return Ok(None);
        }
        let code = i32::try_from(poller.relevant_id())
            .map_err(|_| AeronCError::with_message(-1, "Archive error code exceeds the i32 range"))?;
        Ok(Some(AeronArchiveError {
            code: AeronArchiveErrorCode::from_code(code),
            message: poller.error_message_owned().into(),
        }))
    }
}

impl<S: ResourceStorage<aeron_archive_recording_signal_t>> AeronArchiveRecordingSignal<S> {
    /// Return the typed recording signal, or `None` for a null or unknown code.
    #[inline]
    pub fn signal(&self) -> Option<aeron_archive_client_recording_signal_t> {
        match aeron_archive_client_recording_signal_t::try_from(self.recording_signal_code()).ok()? {
            aeron_archive_client_recording_signal_en::AERON_ARCHIVE_CLIENT_RECORDING_SIGNAL_NULL_VALUE => None,
            signal => Some(signal),
        }
    }
}

