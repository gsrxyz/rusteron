# Client guide

This guide covers callbacks, channels, errors and polling in `rusteron-client`.
See the [client README](../rusteron-client/README.md) for setup and a first example.

[Callbacks](#handlers-and-callbacks) · [Threads](#sharing-across-threads) · [Channel URIs](#building-channel-uris) ·
[Send errors](#errors-and-offer-results) · [Idle strategies](#idle-strategies) ·
[Sanitizers](#addresssanitizer)

## Handlers and callbacks

The client accepts retained and synchronous callbacks.

**The poll path uses no `Rc`, `Arc`, `RefCell` or `Mutex`.** `poll(&mut callback, limit)`,
`poll_fn` and the owned assemblers pass Aeron C a plain `&mut` to your callback as
`clientd`. For each fragment, the trampoline casts `clientd` back to `&mut F` and calls
it. Rusteron adds no lock, borrow check, reference count or allocation per fragment or
per poll. `Handler` (`Rc<RefCell<T>>`) and `SharedHandler` (`Arc<Mutex<T>>`) exist only for
callbacks that C keeps after the call returns, such as error, available image,
unavailable image and close handlers. The conductor calls those on events, not per
message.

See [callback costs](thread-safety.md#hot-path-behaviour) for each API.

### Retained callbacks

The C client stores these and can invoke them later from the conductor thread.
Owned setters accept a closure or callback implementation and put it in a
`SharedHandler`. The registering resource retains it through native cleanup.
Dropping the returned handler does not unregister the callback. You do not need
to call `release()`.

For example:

```rust,no_run
# use rusteron_client::*;
# fn snippet(ctx: &AeronContext) -> Result<(), AeronCError> {
ctx.set_error_handler(Some(|code: i32, msg: &str| eprintln!("aeron error {code}: {msg}")))?;
# Ok(()) }
```

Use the returned shared handler's `lock()` for synchronised state access. Each
`lock()` takes a mutex and waits if the callback is running. For a check that runs
on every poll, such as "has the archive reported an error", count errors in an
atomic that the callback and the poll loop share:

```rust,no_run
# use rusteron_client::*;
# fn snippet(ctx: &AeronContext) -> Result<(), AeronCError> {
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

// Clone the Arc once at setup. The poll loop only loads the counter, so it never
// touches the reference count or the handler's mutex
let errors = Arc::new(AtomicUsize::new(0));
let counted = errors.clone();
ctx.set_error_handler(Some(move |_code: i32, _msg: &str| {
    counted.fetch_add(1, Ordering::Release);
}))?;
// ... in the poll loop, one atomic load
if errors.load(Ordering::Acquire) > 0 {
    // Cold path: take the handler's lock here if it also keeps the last message
}
# Ok(()) }
```

Registration methods such as `add_subscription` accept
`Option<&SharedHandler<T>>` for retained image callbacks and keep their own
reference. Use `SharedHandler::new_shared(...)` to create one yourself.

<a id="why-handlers-stay-alive-until-the-client-closes"></a>

### Handler lifetime

The conductor can still call a handler after `close()` returns on a publication,
subscription or counter. Rusteron therefore keeps retained handlers on the owning
`Aeron` client and releases them after C cleanup, when the last owning client
reference drops. Child handles keep the client alive.

Each registration adds a retained handler. On a long-lived client, repeated
registrations keep their closures and captured values allocated until the client
closes. Share large application state through an `Arc` rather than copying it into
each closure. Dropping your own `Handler` reference does not free the registered copy.

Archive connections retain the registrations they copied when connecting.
Replacing an unused handler on its context releases it. See
[replacing handlers](archive-guide.md#why-replaced-handlers-stay-alive).

To update callback state while a callback may be running, keep the setter's returned
`SharedHandler` and use `handler.lock()`. This takes a mutex, so keep updates short.
Local `Handler::lock()` and `borrow()` use a `RefCell` check instead.
`poll(&mut callback, limit)`, `poll_fn` and owned assemblers use direct Rust
borrowing with no guard. See [callback costs](thread-safety.md#hot-path-behaviour) and
[replacing callback state](archive-guide.md#replacing-callback-state-through-its-handler).

Use `AeronErrorHandlerSlot` with `AeronContext::set_error_handler` when replacement
must not wait for an active callback. See the
[example](https://github.com/gsrxyz/rusteron/blob/main/rusteron-archive/examples/replaceable_error_handler.rs)
and [callback docs](https://github.com/gsrxyz/rusteron/blob/main/rusteron-archive/README.md#changing-a-callback-without-registering-another-handler).

### Callback arguments are borrowed

Wrapper arguments such as `&AeronHeader`, `&AeronImageRef`, `&AeronImageLent<'_>` and
`&AeronArchiveRecordingDescriptorRef` are valid for the call only. Aeron may
free or reuse the struct once the callback returns, so the compiler rejects code
that keeps the references. Copy the fields you need, such
as `d.recording_id()` or `d.original_channel().to_owned()`. Borrowed wrappers
have no `Clone` and no safe conversion from raw pointers or native structs.
`unsafe from_ptr()` needs a lifetime guarantee from you.
`clone_struct()` makes a shallow copy and is unsafe for structs that hold pointers,
because the copied pointers still refer to the original memory.

### Synchronous callbacks

Synchronous callbacks run during the call. They accept a stack closure that can borrow
local state without allocating:

```rust,no_run
# use rusteron_client::*;
# fn snippet(subscription: &AeronSubscription) -> Result<(), AeronCError> {
subscription.poll_fn(|buf: &[u8], header: &AeronHeader| {
    println!("received {} bytes", buf.len());
}, 10)?;
# Ok(()) }
```

`poll_fn` delivers raw fragments. To receive complete messages, create an
assembler once and poll through it. Polling takes no lock and changes no reference count.

`AeronFragmentClosureAssembler` takes a new closure on each poll. The closure can
borrow local state for that call only:

```rust,no_run
# use rusteron_client::*;
# fn snippet(subscription: &AeronSubscription) -> Result<(), AeronCError> {
let mut bytes = 0;
let mut assembler = AeronFragmentClosureAssembler::new()?;
let fragments = assembler.poll(subscription, |msg, _header| bytes += msg.len() as u64, 10)?;
println!("{fragments} fragments, {bytes} bytes received");
# Ok(()) }
```

`FragmentAssembler` owns one fixed callback, such as a struct with its
own state. Read that state between polls with `handler()`:

```rust,no_run
# use rusteron_client::*;
# fn snippet(subscription: &AeronSubscription) -> Result<(), AeronCError> {
#[derive(Default)]
struct Bytes(u64);

impl AeronFragmentHandlerCallback for Bytes {
    fn handle_aeron_fragment_handler(&mut self, msg: &[u8], _header: &AeronHeader) {
        self.0 += msg.len() as u64;
    }
}

let mut assembler = FragmentAssembler::new(Bytes::default())?;
assembler.poll(subscription, 10)?;
println!("{} bytes received", assembler.handler().0);
# Ok(()) }
```

To poll an image or use a bounded poll, pass `&mut assembler` for the fixed
form, or `&mut assembler.with(closure)` for the closure form.

For controlled polling, use `ControlledFragmentAssembler` or
`AeronControlledFragmentClosureAssembler` with a callback that returns an Aeron action. `ABORT` leaves the last fragment
available for the next poll:

```rust,no_run
# use rusteron_client::*;
# fn snippet(subscription: &AeronSubscription) -> Result<(), AeronCError> {
use rusteron_client::bindings::aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE;

let mut assembler = ControlledFragmentAssembler::new(
    |msg: &[u8], _header: &AeronHeader| {
        println!("received {} bytes", msg.len());
        AERON_ACTION_CONTINUE
    },
)?;
assembler.poll(subscription, 10)?;
# Ok(()) }
```

Both assemblers expose `handler()` and `handler_mut()` to inspect or update
callback state between polls. Their `delete_session_buffer(session_id)` method
releases an unfinished message for a session.

To poll one image, use `AeronImageFragmentAssembler` or
`AeronImageControlledFragmentAssembler` with `assembler.poll(&image, limit)`. They
keep one buffer, allocated at creation. The subscription assemblers allocate a
buffer the first time each session sends a fragmented message.
Both kinds grow their buffer when a larger fragmented message arrives.

Pass `Handlers::NONE` for any optional callback parameter you do not need.

---

## Sharing across threads

`Aeron`, `AeronPublication`, `AeronCounter` and `AeronCountersReader` are
`Send + Sync`. Put one in an `Arc` to share it with other threads, or clone it.
A clone shares the same native object, and native cleanup runs when the last
owner drops. Several threads can offer on one regular publication at once.

`AeronSubscription` is `Send` but not `Sync`, so one thread at a time can poll it.
`AeronExclusivePublication` and `AeronImage` are neither `Send` nor `Sync`, so the
compiler rejects moving them to another thread. Move the client into the thread
instead and create the exclusive publication there. Subscription and image polls
take `&self`. Do not poll an image from inside its own fragment callback. See
[nested polls](thread-safety.md#nested-polls).

```rust,no_run
use rusteron_client::*;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let client = Aeron::connect_default()?;
let timeout = Duration::from_secs(5);

// One regular publication, shared by every producer thread
let publication = Arc::new(client.add_publication(c"aeron:ipc", 1001, timeout)?);
let producers: Vec<_> = (0..4u8)
    .map(|id| {
        let publication = Arc::clone(&publication);
        thread::spawn(move || loop {
            // Wait for the subscriber so no message is dropped
            if !publication.is_connected() {
                std::hint::spin_loop();
                continue;
            }
            match publication.offer(&[id]) {
                Ok(_) => return Ok(()),
                Err(error) if error.is_retryable() => std::hint::spin_loop(),
                Err(error) => return Err(error),
            }
        })
    })
    .collect();

// The subscription is created on the thread that polls it
let consumer_client = client.clone();
let consumer = thread::spawn(move || -> Result<usize, AeronCError> {
    let subscription = consumer_client
        .async_add_subscription(c"aeron:ipc", 1001, Handlers::NONE, Handlers::NONE)?
        .poll_blocking(timeout)?;
    let mut received = 0;
    while received < 4 {
        received += subscription.poll_fn(|_message, _header| {}, 10)? as usize;
    }
    Ok(received)
});

for producer in producers {
    producer.join().expect("producer panicked")?;
}
consumer.join().expect("consumer panicked")?;
# Ok(()) }
```

Put callback state shared with another thread in a `SharedHandler`, which
locks a mutex on each access. State used only by the polling thread
can stay on that thread's stack and be passed as `&mut callback`, with no lock.
See [retained callbacks](#retained-callbacks) and
[thread safety](thread-safety.md).

## Building channel URIs

Prefer [`AeronUriStringBuilder`] over hand-written URI strings. Its typed setters
rule out misspelled keys. The driver still validates values when it registers the
channel:

```rust,no_run
# use rusteron_client::*;
# fn snippet(id: i64) -> Result<(), AeronCError> {
let channel = AeronUriStringBuilder::udp("localhost:20121")?
    .socket_tos(0x28)?
    .build(256)?;
let untethered = AeronUriStringBuilder::ipc()?
    .tether(false)?
    .untethered_linger_timeout(1_000_000_000)?
    .build(256)?;
let mds_sub = AeronUriStringBuilder::udp_control("localhost:9998", ControlMode::Manual)?.build(256)?;
let response = AeronUriStringBuilder::udp_control("localhost:9999", ControlMode::Response)?
    .response_correlation_id(id)?
    .build(256)?;
# Ok(()) }
```

`socket_tos` sets the UDP traffic class byte, including DSCP and ECN bits. The driver
context's `set_socket_tos` sets the default for channels without `so-tos`.
`untethered_linger_timeout` takes nanoseconds and sets an untethered subscription's
linger timeout. It is separate from publication `linger`.

Use `ipc()`, `udp(endpoint)` or `udp_control(control, ControlMode)` to create a builder.
The builder also has about 50 typed setters, including `session_id`, `mtu_length`,
`term_length`, `fc`, `gtag` and `reliable`. See
`examples/multi_destination_subscription.rs` and `examples/request_response.rs`.

The `*_duration` URI helpers, such as `linger_timeout_duration`, accept
`Duration` and check that the nanosecond value fits Aeron's signed 64-bit range.
Avoid near-maximum values, because Aeron adds the timeout to the current time and
can overflow.

Response channels can also set `session_id`. Use the same session ID on the response
subscription and publication. `examples/request_response.rs` shows this.

## Errors and offer results

- Install a client error handler with `ctx.set_error_handler(Some(handler))` to receive asynchronous errors.
- An `AeronCError` holds only the code. The message text lives in thread-local
  native storage until the next failing call. Call `capture_errmsg()` straight away,
  on the same thread, to keep a copy, or `with_last_err_message` to read it without
  a heap copy.
- A publication error frame is borrowed during its callback. Call `frame.try_to_owned()` to keep it. Aeron allocates a copy only when you call this method. Read the full message with `error_message()` or use `error_message_bytes()` for the original bytes.
- `offer()` and `try_claim()` return `Result<i64, AeronOfferError>`. `Ok` contains the new log position. Use `is_retryable()` to check the error. Retry after back pressure, an administrative action or a missing connection. A closed publication or an exceeded maximum position is a fatal error. Use an idle strategy between retries:

  ```rust,no_run
  # use rusteron_client::*;
  # fn snippet(publication: &AeronPublication, msg: &[u8], idle: &mut BackoffIdleStrategy) -> Result<(), Box<dyn std::error::Error>> {
  match publication.offer(msg) {
      Ok(_) => idle.reset(),
      Err(e) if e.is_retryable() => idle.idle(0), // no work done, so back off and retry
      Err(e) => return Err(e.into()),             // publication gone
  }
  # Ok(()) }
  ```
  Zero-copy `try_claim_owned()` returns an `AeronClaim<'_>` that borrows the
  publication. An uncommitted claim aborts when dropped. Safe close of another
  owning clone keeps the claim's owner alive. `commit()` and `abort()` take the claim
  by value, so it finishes once. The driver reclaims a claim that stays unfinished past
  its publication unblock timeout (15 s by default) as padding, and that deadline is not
  enforced: finish the claim promptly and do not hold it across a long pause. For example:

  ```rust,no_run
  # use rusteron_client::*;
  # fn snippet(publication: &AeronPublication, msg: &[u8], idle: &mut BackoffIdleStrategy) -> Result<(), Box<dyn std::error::Error>> {
  match publication.try_claim_owned(msg.len()) {
      Ok(mut claim) => {
          claim.data().copy_from_slice(msg);
          claim.set_reserved_value(Aeron::nano_clock()); // optional; read with header.reserved_value()
          claim.commit()?;
          idle.reset();
      }
      Err(e) if e.is_retryable() => idle.idle(0),
      Err(e) => return Err(e.into()),
  }
  # Ok(()) }
  ```
  `offer_raw()` and `try_claim_raw()` return the raw `i64` sentinel without converting it to a Rust error.
  A successful typed call allocates nothing. Only a failed call builds the error enum.
- For image handlers, pass `Handlers::NONE` when you do not need image callbacks. Applications can use them to log image availability or synchronise startup. Aeron's `Ping` sample uses one as a latch.

## Idle strategies

Poll loops should back off when a cycle does no work. `idle(work_count)` returns
immediately when work was done and backs off otherwise. For example:

```rust,no_run
# use rusteron_client::{AeronFragmentHandlerCallback, AeronSubscription, AeronCError, Handler};
# fn snippet<H: AeronFragmentHandlerCallback>(subscription: &AeronSubscription, mut handler: H) -> Result<(), AeronCError> {
use rusteron_client::{BackoffIdleStrategy, IdleStrategy};

let mut idle = BackoffIdleStrategy::new(); // Aeron's default spins, yields, then sleeps
loop {
    let fragments = subscription.poll(&mut handler, 10)?;
    if fragments == 0 { /* break when done */ }
    idle.idle(fragments);
}
# }
```

Use an idle strategy in retry and poll loops rather than calling CPU pause hints
directly. Keep one strategy instance per loop or thread and pass the work count
after each cycle. When idling only on retries, call `reset()` after a successful
operation so backoff does not carry over to the next message.

Available strategies are [`BusySpinIdleStrategy`], [`YieldingIdleStrategy`],
[`SleepingIdleStrategy`], [`BackoffIdleStrategy`] and [`NoOpIdleStrategy`].
`BusySpinIdleStrategy` occupies a core.
`SleepingIdleStrategy` sleeps for a fixed interval, and
`BackoffIdleStrategy` progresses through spinning, yielding and sleeping.

`BackoffIdleStrategy::new()` uses Aeron C's backoff of 10 spins, 20 yields, then
sleeps from 1 µs to 1 ms. The client conductor defaults to `sleep-ns` instead.
Change it with `ctx.set_idle_strategy_kind(AeronIdleStrategyKind::Backoff)?`, which
also sets matching initialisation arguments. The media driver's per-agent kind
setters do not, so set the role's `*_idle_strategy_init_args` first when the new
strategy needs them. Spinning does not pin a core. Set CPU affinity yourself.

For recording, replay and persistent subscriptions, see [`rusteron-archive`](https://github.com/gsrxyz/rusteron/blob/main/rusteron-archive/README.md#persistent-subscriptions).

---

## C strings without hidden allocations

Generated channel and URI arguments use `&CStr`, as the C API does. Constructing
a dynamic C string allocates at the call site. Reusing a `&CStr` does not allocate.

A few hand-written convenience helpers take `&str` and allocate on each call:
`AeronArchive::connect`, the persistent-subscription builder's `live_channel` and
`replay_channel`, and the replication params builder's `replication_channel` and
`src_response_channel`. Call these during setup, outside the hot path.

Text getters that a setter, poll or close can change, such as `get_client_name()`,
are `unsafe`. They return a `&str` into native storage with no copy, and the text
can change even through another clone of the handle. Use it straight away and
note why in a `// SAFETY:` comment, or call the `_owned` getter for a copy. Text
fixed for the handle's life, such as publication `channel()`, stays safe. See [borrowed strings](migrating_0.2_to_0.3.md#borrowed-strings).

Choose the allocation pattern for your use case:

```rust,no_run
# use rusteron_client::*;
# fn snippet(aeron: &Aeron, port: u16, endpoint: &str, reconnect_attempts: usize) -> Result<(), AeronCError> {
// 1. Constant channels: c"..." literals are compile-time &'static CStr, zero runtime cost
aeron.async_add_publication(c"aeron:ipc", 10)?;

// 2. Format a dynamic URI into one CString allocation with cformat!
let uri = cformat!("aeron:udp?endpoint=localhost:{port}");
aeron.async_add_publication(&uri, 10)?;

// 3. Repeated paths: build the CString once, store it, pass `&it` (zero-copy on reuse).
let chan: std::ffi::CString = cformat!("aeron:udp?endpoint={endpoint}");
for _ in 0..reconnect_attempts {
    aeron.async_add_publication(&chan, 10)?; // reuses the CString; registration still allocates
}
# Ok(()) }
```

---

## Driver failure and reconnecting

Aeron C's default error handler exits the process on a fatal client error. To
survive driver loss, install your own handler before connecting. After a fatal
error, create a new context and client, then register publications and
subscriptions again. The old client does not reconnect to a restarted driver.

A persistent subscription survives a lost live image, but not a failed client. To
resume after a restart, store the recording ID and the position after the last
message you processed. Then build a new persistent subscription with
`start_position(position)`. See [persistent subscriptions](archive-guide.md#persistent-subscriptions).

## Driver diagnostics

`AeronCnc::read(dir, closure)` opens the driver's `cnc.dat` for one query, then
closes it:

```rust,no_run
# use rusteron_client::{AeronCError, AeronCnc};
# fn read_counters(dir: &std::ffi::CStr) -> Result<(), AeronCError> {
AeronCnc::read(dir, |cnc| {
    cnc.counters_reader().foreach_counter_fn(|value, id, _type_id, _key, label| {
        println!("{id}: {label} = {value}");
    });
})?;
# Ok(()) }
```

For buffer claims, `try_claim_owned` is the safe route, and the raw `AeronBufferClaim`
methods (`data`, `commit`, `abort`, `frame_header_mut`) are the `unsafe` fast route.

For repeated queries, keep the handle from `AeronCnc::open(dir)?` and read
`cnc.to_driver_heartbeat()` or its counters each cycle. `loss_reporter_read_fn`
reads the separate `loss-report.dat` file, opening it on each call.

The error-log and loss-report readers trust the record lengths in these files and
do not check for corruption.

## AddressSanitizer

The `sanitize-address` feature enables `build-from-source` and compiles the Aeron
C sources with `-fsanitize=address`. It detects use-after-free and
double-free errors across the FFI boundary. For example:

```bash
# macOS uses stable rustc. Apple's ASan runtime links automatically and must be
# on the loader path
export DYLD_LIBRARY_PATH="$(clang -print-resource-dir)/lib/darwin"
ASAN_OPTIONS=detect_leaks=0 cargo test --features rusteron-client/sanitize-address

# Linux uses nightly, which also instruments the Rust side
RUSTFLAGS="-Zsanitizer=address" cargo +nightly test -Zbuild-std \
  --target x86_64-unknown-linux-gnu --features rusteron-client/sanitize-address
```

Keep `detect_leaks=0` when a media driver runs in the same process.
`RUSTERON_SANITIZE` selects instrumentation for native C sources. Rust needs its
own sanitizer flags and runtime. In this repository, `just test-asan` sets up
AddressSanitizer and `just test-tsan` sets up ThreadSanitizer for both languages.
See [ThreadSanitizer](thread-safety.md#threadsanitizer) for its native atomics and
suppression rules.
