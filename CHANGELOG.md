# Changelog

Main changes, newest first, grouped by published crate version. Release-only
commits, build logs, and changes later reverted or superseded are omitted.
Early history predating the available release tags is grouped separately.

## 0.3.5

- Breaking: client add/remove methods for counter and close handlers now require
  `unsafe`. Aeron C can leave a stack command queued if the conductor times out.
  Use conductor invoker mode or configure handlers on the context before start.
  Add operations retain callback state before the native call, including failures.
- Handwritten native storage policies replace type-specific layouts in the generator.
  Archive proxy construction and cleanup now live in the Archive custom code.
- Shared owners use ordinary Rust initialization. Images and Archive proxies retain
  parents through the dependency list. Fixed and dynamic Archive credentials use
  the same supplier code, without a response-descriptor cache.
- Low-level replication owners no longer reserve 112 bytes for builder inputs.
  Owned builders retain inputs through ordinary dependencies. Reusable builders
  still provide allocation-free scoped requests through `with_params`.
- Generated allocation tests count allocation and reallocation calls on their own
  thread. Scalar output getters use initialized values without function exceptions.
- Generated methods select their error type before emitting signatures and bodies.
  Archive error selection no longer rewrites documentation or generated token text.
  Async constructors identify parents and clients from native argument types.

- The generator checks String output contracts against native signatures before
  using uninitialized capacity. Unknown writers keep initialized buffers.
- The generator uses argument borrowing metadata for scoped parameter inputs.
  Unknown inputs and retained setters keep their owning-handle requirement.
- Added `AeronCountersReader::counter_label_uninit` for uninitialized output buffers.
  `get_counter_label_into` calls it without clearing the String's spare capacity.

- Generated retained callback setters retain the handler's existing Arc.
  Replacing an Archive error handler uses one Rust allocation instead of two.
- Persistent subscription contexts copy parent dependencies into one vector.
  Context copying removes the temporary vector and reserves the destination once.

- Persistent subscription setters retain parent Arcs without allocating another Arc.
  Replacing a client after the first assignment uses no Rust allocation.
- Generated constructors borrow Archive contexts until they retain the parent.
  This removes a temporary Arc clone and drop.

- Header values share one Rust allocation with their owner instead of using two.
- Handle dependencies retain the parent's existing Arc without allocating another Arc.
  Typed dependency lookup and shared-to-local dependency copies keep their existing behavior.

- URI builders and owned URI structs share one Rust allocation with their Arc owner.
  Each constructor uses one Rust allocation instead of two.
- URI builder String output no longer clears unused capacity.
  Aeron C formats the output, and Rust validates the prefix through its first NUL.

- Replay and replication parameters keep their native value inside the shared Rust owner.
- Generated native text getters have String destination methods such as `get_dir_into`.
  They copy the complete text and reuse the destination's allocation when it fits.
- URI builder parsing uses stack storage for inputs below 512 bytes.
  Longer inputs retain the heap fallback. Native parse errors keep their error codes.

- Shared buffer claims keep their native value and Rust owner in one allocation.
  Native C still performs claim, commit and abort operations.
- URI builder reinitialization uses the owner's Acquire and Release close-state accessors.
  This removes two atomic exchanges on x86-64.
- Replication parameter setters retain text capacity across length changes.
  Four-field updates within that capacity avoid four Rust allocations.
- Text URI setters and key removal use stack storage below 512 bytes.
  Inputs of 512 bytes or more retain the heap fallback.

- Dynamic Archive credential suppliers retain returned vectors without shrinking them.
  The native free callback releases each response and its credential bytes.
- Added `new_borrowed` to the four fragment assembler types.
  The delegate stays borrowed through native cleanup. Handlers larger than zero bytes avoid one Rust allocation.

- Replication parameter builders retain text and the credential descriptor through
  their owner dependencies. Cloned parameters keep those inputs alive.
- Added `AeronArchiveReplicationParamsBuilder::with_params` for scoped parameters.
  Native replication calls accept its borrowed storage without a Rust params owner.

- Removed full-capacity String clearing from Archive error response polls.
  Native C writes the output, and Rust validates only the initialized prefix.
- Generated String output uses library scanners for the first NUL.

- Counter key searches skip unused label decoding during the native C scan.
  Lookup order, type filtering and predicate panic handling stay the same.
- Added `AeronUri::with_parsed` for scoped parsing without a Rust heap owner.
  Aeron C parses the URI and frees its parameters on return, error or panic.
- Added `AeronArchiveReplayParamsBuilder::build_inline` without a Rust heap owner.
  Native proxy replay and archive start-replay calls accept inline parameters.
- Added `AeronUriStringBuilderStack` for URI construction without a shared Rust owner.
  Aeron C still owns and frees the parameter entries.
- Added `AeronReservedValueSupplierLocalSlot` for replaceable callbacks on one thread.
  It uses checked local borrows instead of mutexes and atomic reference counts.
  Callbacks can replace or clear themselves during a native offer.
- Added `with_image_at_index` and `with_image_by_session_id` on subscriptions.
  They borrow an image for a closure and release the native reference on return or panic.
  They avoid allocating an owned Rust image handle for each lookup.
- Added `try_claim_with` on concurrent and exclusive publications.
  It fills the native claim in place, commits on return and aborts on panic.
  It calls the existing Aeron C claim, commit and abort bindings.

- Removed full-capacity clearing and scalar NUL scans from URI and endpoint String output.
- Boolean and enum URI setters now pass static C strings to Aeron C.
  Each setter avoids one Rust allocation.
- Restored Aeron C commit and abort calls for owned buffer claims.
- The archive proxy lifetime test now uses a 64 KiB IPC term.
  Its log fits in containers with 128 MiB of shared memory.
- Removed full-capacity buffer clearing from counter-label reads.
- Generated callback slots now store closures directly in their `Arc<Mutex<_>>`.
  This removes the separate `Box` allocation for callbacks with captured data.
- Added `offer_with_reserved_value_fn` on concurrent and exclusive publications.
  It borrows a closure for the existing synchronous Aeron C offer call.
- Added `AeronIoSlice` and `offer_vectored` on concurrent and exclusive publications.
  Callers can reuse borrowed native vectors without converting them on each offer.
  Both methods call Aeron C's existing `offerv` bindings.
- Documented measured wrapper improvements and their limits in `RUSTERON_PERF_FINDINGS.md`.

## 0.3.4

- Added `AeronArchiveContext::set_credentials` for binary credentials and
  `set_credentials_supplier_handler` with `AeronArchiveCredentials` for challenge responses.

## 0.3.3

- Upgraded to Aeron 1.54.3

## 0.3.2

- Breaking: restored the 0.3.0 driver API.
- Breaking: `AeronDriverConductor::on_client_close` needs `unsafe`.

## 0.3.1

- Generated API safety
  - Value constructors, `from_native` and `clone_struct` are safe when the type holds no pointer ownership.
  - Stateless idle functions, default termination validators and fixed-text getters are safe.
  - Scalar pointer getters return raw pointers.
- Media driver extensions
  - Breaking: `AeronDriver` is not `Clone`. `start(self)` returns `ThreadedDriver`, `start_manual(self)` returns `ManualDriver`.
    Removed `main_do_work` and `main_idle_strategy` from the driver. Reverted in 0.3.2.
  - Breaking: raw supplier setters need `unsafe`.
  - Breaking: `IdleStrategy::BUSY_SPIN` prevents `dyn IdleStrategy`.
  - Added typed flow control, congestion control, interceptors, name resolvers, idle strategies,
    duty-cycle trackers, port managers and native transport bindings, with one example each.
  - Added examples for bounded tagged flow control and seeded packet loss, and `environment::inspect_environment`.
  - Driver errors no longer copy the native message. Call `capture_errmsg()` when needed.
- Archive source-identity errors no longer copy the native message.
- CI compiles guide examples against the client, archive and media driver crates.
- ThreadSanitizer
  - Added `just test-tsan` and x86_64 and ARM64 CI jobs covering driver extensions, client and archive threading.
  - TSan builds use compiler atomics for Aeron's atomic operations. Normal builds are unchanged.

## 0.3.0

Breaking release. See the [0.2-to-0.3 migration guide](docs/migrating_0.2_to_0.3.md).

- Ownership and handles
  - Generated wrappers select ownership storage through a sealed type parameter instead of the `CResource` enum. Borrowed views cannot be cloned into owners.
  - `close` and `delete` consume an owning handle and defer cleanup until other owners are done.
  - Removed generated getters that transfer native ownership while returning a borrow.
  - Breaking: `AeronArchive::aeron_owned()` returns `Option<Aeron>`, a clone of the client the archive connected with.
  - Replication params retain their strings and credentials across clones.
  - Failed native cleanup keeps dependencies alive instead of freeing them while C may still use them.
- Thread safety
  - Removed `multi-threaded`. `Send` and `Sync` follow native thread-safety rules, and local handles stay local.
  - Breaking: `AeronSubscription` is not cloneable. It is `Send`, so it can move to the thread that polls it. Images, exclusive publications, replay merges and persistent subscriptions stay cloneable and local. As in Aeron Java and C++, polls and supplier offers do not check for nested calls on the same handle.
- Contexts
  - Contexts reject configuration changes after native initialisation.
  - `AeronArchivePersistentSubscriptionContext::set_archive_context` gives the subscription its own copy of the Archive context, so one context can be reused for several subscriptions.
  - Breaking: `set_udp_channel_incoming_interceptors` and `set_udp_channel_outgoing_interceptors` are `unsafe`, as the driver context frees the bindings when it closes. Their getters and `AeronUdpChannelInterceptorBindings::load` return `Option` instead of panicking on NULL.
- Callbacks and polling
  - Local callbacks use `Handler`. Retained conductor callbacks use `SharedHandler`. Added owned `FragmentAssembler` and `ControlledFragmentAssembler` for local polling.
  - Breaking: fragment polls take `&mut callback` instead of `Option<&Handler>`, so the poll path has no `RefCell`. Own the callback and call `poll(&mut callback, limit)`.
  - Breaking: readers that need a callback, such as `error_log_read`, `foreach_counter`, `loss_reporter_read` and ring buffer `read`, take `&Handler` instead of `Option<&Handler>`. A missing callback is a compile error instead of a panic.
  - Breaking: removed `AeronImage::poll_instrumented`. Use `poll`.
- Archive
  - Archive contexts and native assemblers are not cloneable. Added retained Archive child views.
  - Recording descriptor pollers are not cloneable and need mutable access to poll. Borrowed Archive pollers cannot drive expired listing callbacks.
  - Breaking: `AeronArchiveReplayMerge::new` takes the `AeronArchive` by value. The merge reads the archive's control responses until it finishes, so another request on the same archive can stall it. Pass `archive.clone()` if you need the archive after the merge.
  - Breaking: `find_recording` and `collect_recordings` predicates take the borrowed `&AeronArchiveRecordingDescriptorRef`, so read fields through getters such as `stream_id()`. Only matches are copied into a `RecordingDescriptor`.
  - Archive errors use native numeric codes instead of parsing messages. `poll_for_error()` returns the typed code and full message. Converting an Archive error to `AeronCError` keeps both. `AeronArchiveError.message` is a `Cow<'static, str>`, so errors from Rust checks do not allocate.
  - Resetting a recording descriptor poller releases the consumer it replaces. Repeated listings no longer keep every earlier consumer alive.
  - Added `AeronArchivePersistentSubscription::failure_reason(&mut String)`, which reuses the string's capacity, and `AeronArchiveRecordingDescriptor::to_owned()` for a sendable copy of a descriptor.
  - Fixed archive proxy cleanup closing separately owned publications, async registration reuse, and persistent-subscription context and callback lifetimes.
- Safety checks and `unsafe` APIs
  - Raw APIs that transfer ownership, convert raw pointers or alias native buffers now require `unsafe`. Text getters that a setter, poll or close can change are `unsafe` and return `&str` without allocating. Use the text straight away, or call the `_owned` getter for a safe copy. `AeronBufferClaim::data`, `frame_header_mut`, `commit`, `abort`, `main_do_work` and `main_idle_strategy` are safe. Erased message handlers require `unsafe` to store a borrowed context pointer.
  - Text callbacks validate UTF-8, required callbacks reject `None`, and URI parsing checks input bounds. Rusteron keeps only checks that stop undefined behaviour in Aeron C, such as a NULL callback, an out-of-bounds read or an oversized shift.
  - Native shallow-copy checks cover unions, arrays and unknown embedded types.
  - UDP endpoint validation parses bracketed IPv6 hosts and rejects colons in unbracketed hosts.
  - Breaking: IP prefix utilities return `Result` and reject lengths outside the address width instead of panicking.
- Enums, constants and native codes
  - Added generated `AeronCounterTypeId`, `AeronCounterState` and `AeronDriverErrorCode` enums that keep unknown integer values. Archive error variants and native-code conversions come from the bindings.
  - Added checked integer conversions for native enums. Unknown values return the original integer as an error. The recording-signal helper uses the native enum values.
  - Added Rust names for native enums, such as `AeronControlledFragmentHandlerAction::Continue` and `AeronThreadingMode::Shared`. They are the native types, so setters take them directly, as in `ctx.set_threading_mode(AeronThreadingMode::Shared)`.
  - System counter IDs come from native constants. Replaced the `DummyLast` variant with the counters Aeron defines at IDs 40 through 45.
  - URI setters come from native key constants. Removed `timestamp_offset_reserved()`. Use `"reserved"` as the value of a timestamp offset setter.
  - Added native replay-parameter copying, bounded-replay checks and Archive protocol-version queries. Methods with multiple pointers to the same native type now generate separate source and destination arguments.
- Performance
  - Improved claim, polling and counter lookup paths.
  - Owning handles of values that Rust allocates and Aeron C never frees, such as `AeronBufferClaim::default()`, cache the native pointer. Each access is one load instead of two, and the handle is 16 B instead of 8 B.
  - `Debug` keeps safe fields and immutable queries without allocating. Error formatting uses a stack snapshot, and literal error messages do not allocate.
- Generator and CI
  - Moved repeated Duration, URI, destination and Archive descriptor-poller wrappers into generator templates.
  - Added compile-time ownership checks and guide example checks in CI.

## 0.2.22

- Added `Duration` setters and getters for client context timeouts and intervals and for the archive message timeout, plus `Duration` helpers for URIs. The existing integer methods still work.
- Breaking: the public enums for errors, status, idle strategy, system counters, media and control mode are now `#[non_exhaustive]` (#86). If you `match` on them, add a catch-all arm. Existing variants and number conversions are unchanged.
- Breaking: `AeronClaim<'a>` now borrows the publication passed to `try_claim_owned`. You can no longer drop or close that publication while the claim is live. If a function returns a claim, you may need to write the publication lifetime yourself. A cloned handle can still close the shared publication, so don't do that while a claim is live.
- Owned claims no longer allocate. The claim holds the native claim directly. Behaviour is unchanged.

## 0.2.21

- Breaking: getters that return a C object owned by `self` now return `Ref<'_, T>`. This covers `archive.get_archive_context()`, `get_aeron()`, `context()`, `counters_reader()` and the archive pollers. `Ref` borrows the owner, so code that uses the result after dropping or closing the owner now fails to compile (#81). `AeronArchive::aeron()` returns `Ref<'_, Aeron>`.
- Added callback slots, such as `AeronErrorHandlerSlot`. Call `set` or `clear` to change a callback without registering it again. An old callback is freed after its last call. See the [example](rusteron-archive/examples/replaceable_error_handler.rs).

## 0.2.20

- Documented why registered handlers survive replacement and asynchronous close. Added an archive regression test for copied handler pointers and final callback cleanup.
- Renamed the generated Rust directory in release bundles to `rust-bindings`. The committed `docs-rs` directories remain documentation snapshots.
- Fixed static precompiled builds to load Rust bindings for the same Cargo target as the C libraries. Linux builds no longer use the Darwin documentation snapshots.
- Added `just test-precompiled-bindings` and CI checks for Linux x86_64, Linux ARM64, and macOS.
- Upgraded Aeron to 1.54.2.

## 0.2.19

- Added `AeronUriStringBuilder::socket_tos` for UDP traffic class and `untethered_linger_timeout` for untethered subscription linger timeouts.
- Update docs and general clean-up
- More unit tests

## 0.2.18

- Updated bindgen to 0.73, syn to 3 and proptest to 1.12. bindgen now mangles `C` and `C-unwind` functions alike, so the `trust_clang_mangling(false)` workaround is gone.
- Breaking: forward-declared C structs (`aeron_stct`, `aeron_context_stct`, `aeron_publication_stct`, ...) no longer derive `Copy` or `Clone` (bindgen 0.73). Their wrappers stay `Clone`, but lose `From<Wrapper> for aeron_x_t`, which copied a zero-sized placeholder rather than the C struct. Use `get_inner()` for the pointer.

## 0.2.17

- Breaking: callbacks receive wrapper arguments by reference (`&AeronHeader`, `&AeronImage`, `&AeronSubscription`, `&AeronArchiveRecordingDescriptor`, ...). C frees or reuses the struct when the callback returns, and the reference stops safe code keeping it past that point. Handler trait impls, `_fn` closures, fragment assemblers and `poll` handlers change from `header: AeronHeader` to `header: &AeronHeader` (#73).
- Breaking: structs Aeron only passes to callbacks (`AeronHeader`, `AeronArchiveRecordingDescriptor`, `AeronArchiveRecordingSubscriptionDescriptor`, `AeronArchiveRecordingSignal`, `AeronPublicationErrorValues`) no longer implement `Clone`, `From<*mut T>`, `From<*const T>` or `From<T>`. Copy the fields you need out, or use `unsafe fn from_ptr` / `unsafe fn clone_reference` within the callback (#73).
- Breaking: `clone_struct` is `unsafe` on structs with pointer fields, such as the recording descriptor's channel strings, because the copy still points at the source's memory. It stays safe on structs without pointers (#73).
- Added missing constants such as `AERON_DATA_HEADER_BEGIN_FLAG`, `AERON_DATA_HEADER_END_FLAG`, `AERON_DATA_HEADER_EOS_FLAG`, `AERON_DATA_HEADER_REVOKED_FLAG`, `AERON_DATA_HEADER_UNFRAGMENTED`, `AERON_HDR_TYPE_*` and `AERON_FRAME_ALIGNMENT`. They are generated as `u32`, so compare them with a header's `u8` `flags` using `as u8`.
- Added the driver error codes (`AERON_ERROR_CODE_*`) to rusteron-client and rusteron-archive.
- Added the archive client's context defaults and environment variable names (`AERON_ARCHIVE_*_DEFAULT`, `AERON_ARCHIVE_*_ENV_VAR`). `AeronArchiveContext` now exposes its fields through getters, and `AeronArchiveCredentialsSupplier` is a full wrapper.
- Added `AeronDriver::version_text`, `version_git_sha`, `version_major`, `version_minor` and `version_patch`, plus the default termination validators `termination_validator_default_allow`, `termination_validator_default_deny` and `termination_validator_load`.
- Fixed generated wrappers that pass a slice to a C function with an `int32_t` length; they now cast `len()` to the C length type.

## 0.2.16

- Added `AeronArchiveRecordingDescriptorPoller::new` and `AeronArchiveRecordingSubscriptionDescriptorPoller::new`, so recordings can be listed without blocking. The archive's own pollers are borrowed and refuse `reset`.
- Breaking: `AeronCountersReader::get_counter_value` returns `Result<i64, AeronCError>`. An id that is not a counter (`-1`, or above `max_counter_id`) is an error, instead of a crash or a read past the counters buffer. The value is read atomically (#70).
- Breaking: `AeronBufferClaim::data_mut` is now `data`. It and `frame_header_mut` take `&mut self`. A claim with no buffer gives an empty slice and `None`, instead of a null pointer.

## 0.2.15

- Updated Aeron to 1.54.0, including new errors, APIs, and regenerated bindings.
- Included the upstream fix preventing tagged network subscriptions from reusing closed endpoints (`250f657364`).
- Added archive-scoped recording-counter lookups and corrected source-identity buffer handling.
- Updated driver affinity configuration and enabled destination removal by registration ID after the upstream fix.
- Made persistent-subscription context ownership explicit and expanded regression coverage.
- Prevented SNAPSHOT builds from using incompatible released binaries; corrected macOS AddressSanitizer runtime selection.
- Scoped test cleanup to archive Java processes launched by the test harness.

## 0.2.14

- Propagated supported callback panics safely after Aeron cleanup; logged background callback panics without stopping processing.
- Kept archive clients alive through their contexts and improved callback lifetimes.
- Fixed binary counter-key reads to return the complete key region.

## 0.2.13

- Corrected target-specific compiler flags for cross-language LTO.

## 0.2.11

- Upgraded Aeron to 1.53.3.
- Added cross-language C/Rust LTO support and optimized header reads and generated getters.
- Corrected handle thread-safety requirements under the `multi-threaded` feature.
- Improved archive connection, persistent-subscription lifetimes, and recording-position helpers.
- Expanded benchmarks, examples, and Linux, cloud, and Kubernetes tuning guidance.

## 0.2.6

- Added cancellation for incomplete asynchronous operations and destination-management helpers.
- Adopted Rust edition 2024 and expanded ARM64 coverage.

## 0.2.5

- Fixed binding generation for unnamed helper structs on ARM64 Linux.

## 0.2.2

- Upgraded Aeron to 1.52.2 and corrected static linking on Linux.

## 0.2.1

- Upgraded Aeron to 1.52.0 and fixed dependency compatibility.

## 0.2.0

- Introduced the 0.2 API redesign with reference-counted handlers and deferred resource closure.
- Added typed publication/archive errors, vectored publishing, and zero-copy buffer claims.
- Expanded memory-safety coverage with AddressSanitizer and lifecycle tests.

## 0.1.168

- Applied the handler cleanup fix to precompiled documentation bindings.

## 0.1.167

- Fixed handler cleanup.

## 0.1.164

- Added persistent-subscription builders, listeners, and integration tests.
- Added error, archive, and idle-strategy helpers.
- Improved Valgrind coverage.

## 0.1.163

- Upgraded Aeron to 1.51.0 and refreshed Docker examples.

## 0.1.162

- Upgraded Aeron to 1.50.2.

## 0.1.161

- Added Valgrind checks and simplified dependencies.
- Added packet-loss simulation tests.

## 0.1.158-0.1.160

- Updated Aeron integration and corrected examples.

## 0.1.157

- Avoided panics when decoding invalid UTF-8.

## 0.1.156

- Added richer debug output.
- Fixed double-free errors after failed asynchronous publication/subscription creation.

## 0.1.155

- Added C-binding call logging.

## 0.1.154

- Fixed temporary-value lifetimes in generated field accessors.

## 0.1.153

- Added controlled fragment closure assembly.

## 0.1.151

- Improved precompiled-library compatibility with older Linux systems.

## 0.1.147

- Improved docs.rs support.

## 0.1.145

- Fixed URI-builder cleanup.

## 0.1.143

- Improved error-message reporting.

## 0.1.140-0.1.142

- Fixed precompiled-library paths and docs.rs output.

## 0.1.x (early history)

- Added precompiled-library support, deterministic code generation, and resource-management tests.
- Added system-counter types and publication readiness helpers.
- Fixed missing resource closure and drop-related crashes.
- Introduced generated Rust wrappers for the Aeron client, archive, and media driver.
- Added closure-based handlers, C-string conversion, and media-driver examples.
- Added CnC inspection and driver-heartbeat access.
