// Archive-only hand-written wrapper code, appended after `aeron_custom.rs` into the
// generated `aeron_custom.rs` of rusteron-archive ONLY. Unlike the common custom file,
// this one may reference archive-only types (AeronArchive, AeronArchiveContext, ...).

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

// C reads these responses and returns them through on_free. The context and
// connection dependencies retain this immutable allocation through native cleanup.
struct StaticArchiveCredentials {
    encoded: aeron_archive_encoded_credentials_t,
    empty: aeron_archive_encoded_credentials_t,
    _data: Box<[u8]>,
}

unsafe extern "C" fn static_archive_credentials_encoded(
    clientd: *mut std::os::raw::c_void,
) -> *mut aeron_archive_encoded_credentials_t {
    // SAFETY: native registration retains this Rc allocation. C only reads the response.
    unsafe { std::ptr::addr_of!((*clientd.cast::<StaticArchiveCredentials>()).encoded).cast_mut() }
}

unsafe extern "C" fn static_archive_credentials_challenge(
    challenge: *mut aeron_archive_encoded_credentials_t,
    clientd: *mut std::os::raw::c_void,
) -> *mut aeron_archive_encoded_credentials_t {
    // SAFETY: C supplies the challenge for this call. Match the dynamic supplier's
    // rejection of absent or invalid challenge buffers before returning an empty response.
    let Some(challenge) = (unsafe { challenge.as_ref() }) else {
        return std::ptr::null_mut();
    };
    if challenge.length > 0 && (challenge.data.is_null() || challenge.length as usize > isize::MAX as usize) {
        return std::ptr::null_mut();
    }
    // SAFETY: native registration retains this immutable allocation through cleanup.
    unsafe { std::ptr::addr_of!((*clientd.cast::<StaticArchiveCredentials>()).empty).cast_mut() }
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
    // Keep at most one descriptor after free. Credential bytes are released immediately.
    recycled: Option<Box<ArchiveCredentialsBuffer>>,
}

impl<T> ArchiveCredentialsState<T> {
    fn allocate(&mut self, bytes: Vec<u8>) -> *mut aeron_archive_encoded_credentials_t {
        let Ok(length) = u32::try_from(bytes.len()) else {
            return std::ptr::null_mut();
        };
        let data = bytes;
        let native = aeron_archive_encoded_credentials_t { data: data.as_ptr().cast(), length };
        let mut buffer = if let Some(mut buffer) = self.recycled.take() {
            buffer.native = native;
            buffer._data = data;
            buffer
        } else {
            Box::new(ArchiveCredentialsBuffer { native, _data: data })
        };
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
        let mut buffer = state.allocations.swap_remove(index);
        // C has returned this response. Release its bytes before caching the descriptor.
        buffer._data = Vec::new();
        buffer.native.data = std::ptr::null();
        buffer.native.length = 0;
        state.recycled = Some(buffer);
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
    /// Requests reuse one immutable response. The context and its connections retain the storage.
    /// Changing this context does not change credentials already copied into a connection.
    pub fn set_credentials(&mut self, credentials: &[u8]) -> Result<(), AeronCError> {
        self.inner.check_configurable()?;
        let length = u32::try_from(credentials.len())
            .map_err(|_| AeronCError::with_message(-1, "credentials exceed the native u32 length limit"))?;
        let data: Box<[u8]> = credentials.into();
        let state = std::rc::Rc::new(StaticArchiveCredentials {
            encoded: aeron_archive_encoded_credentials_t { data: data.as_ptr().cast(), length },
            empty: aeron_archive_encoded_credentials_t { data: c"".as_ptr(), length: 0 },
            _data: data,
        });
        // SAFETY: C reads these fixed responses. The dependency retains the Rc for
        // this context and every connection snapshot. No per-response free is needed.
        let code = unsafe {
            aeron_archive_context_set_credentials_supplier(
                self.get_inner(),
                Some(static_archive_credentials_encoded),
                Some(static_archive_credentials_challenge),
                None,
                std::rc::Rc::as_ptr(&state).cast_mut().cast(),
            )
        };
        if code < 0 {
            return Err(AeronCError::from_code(code));
        }
        self.inner.as_owned().unwrap()
            .replace_callback_dependency("archive_credentials", Some(state));
        Ok(())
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
            recycled: None,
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
        let inputs = (
            aeron_archive_encoded_credentials_t { data: credentials_str.as_ptr().cast(), length: credentials_len },
            [live_destination, replication_channel, src_response_channel, credentials_str],
        );
        let native = aeron_archive_replication_params_t {
            stop_position: self.stop_position.unwrap_or(AERON_NULL_VALUE as i64),
            dst_recording_id: self.dst_recording_id.unwrap_or(AERON_NULL_VALUE as i64),
            live_destination: std::ptr::null(),
            replication_channel: std::ptr::null(),
            src_response_channel: std::ptr::null(),
            channel_tag_id: self.channel_tag_id.unwrap_or(AERON_NULL_VALUE as i64),
            subscription_tag_id: self.subscription_tag_id.unwrap_or(AERON_NULL_VALUE as i64),
            file_io_max_length: self.file_io_max_length.unwrap_or(AERON_NULL_VALUE),
            replication_session_id: self.replication_session_id.unwrap_or(AERON_NULL_VALUE),
            encoded_credentials: std::ptr::null_mut(),
        };
        let params = AeronArchiveReplicationParams::from_resource(CResource::owned_value(native));
        let owner = params.inner.as_owned().expect("owned replication parameters");
        // SAFETY: this owner has its final address and is not shared yet. Store
        // the descriptor before pointing the native params into its retained data.
        unsafe {
            let retained = &mut *owner.inline_value._retained.get();
            *retained = Some(inputs);
            let inputs = retained.as_mut().unwrap();
            let native = &mut *params.get_inner();
            native.live_destination = inputs.1[0].as_ptr().cast();
            native.replication_channel = inputs.1[1].as_ptr().cast();
            native.src_response_channel = inputs.1[2].as_ptr().cast();
            native.encoded_credentials = &raw mut inputs.0;
        }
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
