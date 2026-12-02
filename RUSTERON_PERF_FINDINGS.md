# Rust wrapper performance findings

Measured on 2026-12-01 and 2026-12-02 against work based on
`e0fc65b11d021b55928a12b3583d3d3301a1d867`. Aeron C and its FFI declarations
are unchanged. Every retained implementation calls the existing C bindings.

## Measurement limits

The table records isolated comparisons made during development. Later changes
build on earlier changes. Their percentages overlap and must not be added.
Micro percentiles describe means of 128 operations, not individual message
latency. Allocation counts cover Rust allocations on the measured thread and
exclude setup and native C allocations.

The measurements used a shared KVM guest without isolated host cores. They do
not establish a general reduction in IPC tail latency. Configuration and
construction improvements apply when the application performs those operations.
The throughput gains below apply to the named API comparisons.

Historical result files, experimental benchmark programs, rejected patches and
build scripts were removed during cleanup. These tables preserve the measured
results. The project's original benchmarks and regression tests remain.

## Retained changes

| Change | Measured result | Scope |
| --- | --- | --- |
| Retain the shared callback allocation directly | Archive handler replacement p50 takes 19.9% to 22.7% less time; two Rust allocations become one | Existing retained setters; C still registers the handler's mutex address |
| Copy fresh context dependencies directly into their destination | Four- and eight-dependency p50 takes 21.5% to 24.6% less time; six Rust allocations become four | Existing persistent context setter; one-dependency p50 takes 8.0% to 9.6% less time; one repeat p99 regresses |
| Retain named persistent parents directly | Warm client replacement p50 takes 35.8% to 39.8% less time; one Rust allocation becomes zero | Existing persistent subscription setters; snapshot assignment also removes one Rust allocation; initial dependency-vector allocation remains |
| Retain parent handle allocations directly | Proxy create and delete p50 takes 14.2% to 14.8% less time in the first repeat; four Rust allocations become two | Existing APIs and typed dependency lookup; dependency records grow by eight bytes |
| Remove builder String clearing and use native NUL termination | 4 KiB-capacity p50 takes 15.1% to 27.4% less time; 64 KiB takes 80.8% to 86.4% less | Existing String methods; native C formats; UTF-8 validation remains; zero Rust allocations in both paths |
| Reuse String capacity in native text getters | ASCII context-copy p50 takes 17.3% to 40.2% less time; one Rust allocation becomes zero | Additive destination APIs; Unicode validation still runs; capacity must fit |
| Use Acquire and Release for URI reinitialization | Repeated empty init p50 takes 9.0% to 16.4% less time; two x86-64 atomic exchanges removed | Existing methods; no general parse or fresh-constructor gain is claimed |
| Retain replication text capacity | Four-field resized request p50 takes 18.0% to 34.8% less time in confirmation; four Rust allocations become zero | Existing setters; replacements fit retained capacity; native C encodes every request |
| Keep dynamic credential vector capacity | Spare-capacity response p50 takes 23.7% to 68.1% less time in the isolated change | Existing dynamic API; one shrink reallocation removed; live responses retain spare capacity |
| Borrow fragment assembler delegates | Create, deliver and delete p50 takes 13.5% to 14.3% less time; one Rust allocation becomes zero for a stateful delegate | Additive constructor on all four assembler types; no steady-poll or RTT gain claimed |
| Borrow replication parameters from a reusable builder | Four-field request p50 takes 52.6% to 78.0% less time; 14 Rust allocations become zero per request | New `with_params`; numeric fields change each request; initial builder strings remain allocated |
| Remove Archive error String clearing | Empty poll p50 takes 42.9% to 46.6% less time with 4 KiB capacity and 96.8% to 96.9% less at 64 KiB | Existing String API; native C polls and formats; zero Rust allocations in both paths |
| Replace scalar NUL scans in generated String output | URI builder p50 takes 61.4% to 65.7% less time at 1,408-byte aliases and ordinary or 4 KiB capacity | Existing String methods; bounded library scan; native C formatting retained |
| Skip unused counter label decoding | Key-search p50 takes 75.5% to 84.2% less time with 64 application counters | Existing lookup APIs; native C still performs the full counter scan; zero allocations in both paths |
| Parse a URI in scoped storage | Parse and cleanup p50 takes 31.1% to 43.7% less time at 32-byte aliases | New `AeronUri::with_parsed`; two Rust allocations become zero; about 4 KiB of stack |
| Build Archive replay parameters inline | Request construction and native publication p50 takes 60.1% to 61.1% less time at 32-byte channel lengths; two Rust allocations become zero | New `build_inline`; constructing parameters for each request; 19.2% to 20.1% less time at 1,408-byte channels |
| Own a URI builder inline | Empty initialization and drop p50 takes 33.0% to 35.7% less time; configured builders take 8.6% to 12.9% less time | New `AeronUriStringBuilderStack`; two Rust allocations removed; native entry allocations remain |
| Use a local replaceable reserved-value slot | 32-byte offer p50 takes 56.4% to 59.9% less time; same-publication throughput rises 218.7% to 235.0% at 32 and 256 bytes | New local slot; shared slot remains available; p99.99 results are mixed |
| Convert short URI text on the stack | Setter p50 takes 8.7% to 17.8% less time; one Rust allocation becomes zero below 512 bytes in the original trials | Existing text setters and removal; inputs of 512 bytes or more use the heap fallback |
| Scope a retained image lookup to a closure | Lookup plus one native image poll takes 67.3% to 74.0% less p50 time; two Rust allocations become zero | New indexed and session-id APIs; cached owned image polling already has no allocation |
| Fill a native claim in place | 32-byte p50 takes 22.3% to 34.7% less time; same-publication throughput rises 177.1% to 187.4% | New `try_claim_with`; 1,408-byte exclusive micro p50 regresses 0.9% to 1.9%; RTT is mixed |
| Reuse prepared native vectors | 1.2% to 20.9% lower p50 batch means; 71% to 80% more 32-byte IPC messages/s | Additive API; 1,408-byte throughput regressions are listed below |
| Write URI and endpoint Strings into spare capacity | URI p50 takes 11.7% to 82.4% less time at 512-byte and 4 KiB capacities | Existing String methods; C owns all URI formatting and endpoint lookup |
| Use static C strings for fixed URI values | 21.4% to 27.2% lower p50 batch means; one Rust allocation becomes zero | Eight boolean setters plus media and control-mode setters |
| Read counter labels into spare String capacity | 16.1% to 39.7% lower p50 batch means at ordinary capacities | Existing `get_counter_label_into`; 32, 256 and 380-byte labels |
| Store captured callbacks directly inside `Arc<Mutex<_>>` | Two allocations become one; replacement plus offer takes 4.3% to 9.4% less time | Generated callback slots with nonzero-sized captured data |
| Borrow a reserved-value closure for an offer | One allocation becomes zero; 32-byte IPC throughput increases by 175.8% to 193.0% | New `offer_with_reserved_value_fn`, compared with creating a Handler for each offer |

The report uses less time for latency changes and more messages per second for
throughput changes. Additive APIs require callers to choose them. Existing API
measurements apply without a call-site change.

## Complexity review

[Aeron PR 2210](https://github.com/aeron-io/aeron/pull/2210#issuecomment-6444977783)
was rejected because the benefit did not justify the complexity. A percentage
improvement in a constructor or authentication callback does not establish an
improvement in publication or polling latency.

| Change reviewed | Decision | Reason |
| --- | --- | --- |
| Initialize Arc owners with raw field writes | Removed | The reported claim-construction gain was 9.0% to 13.1%, with no general RTT or throughput gain. Ordinary struct initialization removes the raw Arc conversion and per-field initialization contract. |
| Put proxy parents and image subscriptions in special owner fields | Removed | The roughly 20% gains applied to construction and lookup. Both now use the existing dependency list instead of a second retention mechanism. |
| Cache one freed credential descriptor | Removed | The 32.2% to 39.8% gain applied to empty authentication responses. The cache added ownership states outside the message path. |
| Register separate immutable credential callbacks | Removed | The 78.9% to 95.3% gain applied to credential callbacks during connection setup. Fixed credentials now use the same supplier, validation and cleanup as dynamic credentials. |
| Increase URI scratch storage from 512 to 2048 bytes | Removed | The 7.7% to 8.7% long-input gain required another 1536 stack bytes per call. Long inputs use the existing heap fallback. |
| Share native claims and copied headers with their owner allocation | Kept, simplified | One storage implementation removes a Rust allocation from each owning claim or header copy. Ordinary Arc initialization keeps the same allocation count without manual owner initialization. |
| Retain existing callback and parent allocations directly | Kept | One implementation applies to generated retained setters and dependency lists. It removes a redundant Arc allocation per retained dependency and preserves typed lookup and cleanup order. |
| Scoped claims, images and borrowed parameters | Kept | Borrowed storage removes per-call owner allocations. These APIs call the existing C bindings and keep their lifetime restrictions in Rust types. |
| String reuse, native buffer scans and fixed C strings | Kept | These remove allocation, clearing or decoding work without a new ownership mechanism. |

Shared claims, copied header values, replay parameters and URI values still use
one Rust allocation for the owner and native value. Their prior construction
percentages have been withdrawn because owner initialization changed. The
allocation tests still check this count. Proxy and image owners again allocate
a dependency vector. No new latency result is claimed for the simplified code.

## Changes after the codegen review

Archive proxy construction and native storage policies now live in handwritten
custom code. The generic generator discovers those implementations from their
syntax. It no longer embeds Archive parent types or replication input layouts.
Proxy parents use the ordinary dependency list.

Low-level replication owners no longer reserve 112 bytes for builder inputs.
Owned builders retain a separate input descriptor through ordinary dependencies.
Allocation regression tests count one Rust allocation for low-level heap storage
and four for a default owned builder. The packed builder previously used one.
The scoped `with_params` path still borrows a reusable builder without a Rust
params owner. The old packed-owner timings do not describe the current builder.

Scalar counter getters now initialize their output values. No isolated measurement
justified their six-function `MaybeUninit` exception. Error types are selected
before token generation, and async parent selection uses native argument metadata.

Generated allocation tests count allocations and reallocations on the calling
thread, including allocations freed before return. They no longer use the global
net-allocation helper or its tolerance of 49 outstanding allocations.

Client handler add/remove methods require `unsafe` because native timeout can
leave a pointer to a stack command queued. Add methods retain callback state before
submission, including failed calls. These changes do not modify Aeron C.

No new latency measurements were taken for these refactors. The retained timings
above are historical measurements with the limits stated at the start.

## Latest allocation changes

These comparisons isolate direct callback retention and fresh context dependency
copying against the preceding implementation. Values are medians of six
alternating baseline and patched process pairs. Times are nanoseconds. The
raw arms include native-pointer lookup. Separate counted builds measure Rust
allocations after warmup.

| Linking | Operation | Raw p50 before / after | Wrapper p50 before / after | Less p50 time | Wrapper tax before / after | Rust allocations before / after |
| --- | --- | --- | --- | --- | --- | --- |
| default | Callback replacement | 2.312 / 2.312 | 94.133 / 75.375 | 19.9% | 91.821 / 73.063 | 2 / 1 |
| default | Context copy, 1 dependency | 151.246 / 152.226 | 290.696 / 263.898 | 9.2% | 139.450 / 111.672 | 5 / 4 |
| default | Context copy, 4 dependencies | 151.281 / 152.175 | 371.086 / 287.546 | 22.5% | 219.805 / 135.371 | 6 / 4 |
| default | Context copy, 8 dependencies | 172.105 / 173.653 | 468.910 / 357.632 | 23.7% | 296.805 / 183.980 | 6 / 4 |
| static | Callback replacement | 1.622 / 1.769 | 94.942 / 75.266 | 20.7% | 93.320 / 73.497 | 2 / 1 |
| static | Context copy, 1 dependency | 149.254 / 147.465 | 283.555 / 257.281 | 9.3% | 134.301 / 109.816 | 5 / 4 |
| static | Context copy, 4 dependencies | 149.550 / 147.379 | 372.508 / 284.953 | 23.5% | 222.957 / 137.574 | 6 / 4 |
| static | Context copy, 8 dependencies | 167.363 / 163.168 | 459.821 / 346.890 | 24.6% | 292.458 / 183.723 | 6 / 4 |

Context-copy inputs retain one, four or eight references to the same Aeron
client. They measure dependency copying, not distinct client connections.
Callback replacement retains the same state and passes the same mutex address
to the native setter.

The callback registration assembly lost a 24-byte allocation after the native
setter. The 40-byte callback allocation and native setter call remain. Fresh
context copying lost its temporary vector and two destination mutex acquisitions.
The destination is exclusively borrowed until its owner enters an Arc.

Independent repeats retained the p50 improvements. One static one-dependency
repeat increased p99 by 11.2%. No general tail-latency gain is claimed.

## Baseline wrapper tax

The static baseline calls native commit in every claim comparison. The delta
is wrapper p50 minus raw p50. Variation prevents a reliable sub-nanosecond tax
estimate on this guest. Negative deltas do not establish negative wrapper cost.

| Operation | Bytes | Raw ns | Wrapper ns | Delta ns | Trial delta range, ns |
| --- | ---: | ---: | ---: | ---: | ---: |
| `offer` | 32 | 18.176 | 18.043 | -0.133 | -0.195 to -0.047 |
| `offer` | 256 | 45.742 | 45.609 | -0.133 | -1.274 to +1.133 |
| `offer` | 1408 | 149.555 | 146.933 | -2.622 | -4.188 to +1.773 |
| `exclusive_offer` | 32 | 11.218 | 11.316 | +0.098 | -0.422 to +0.242 |
| `exclusive_offer` | 256 | 31.949 | 31.652 | -0.296 | -1.922 to +0.883 |
| `exclusive_offer` | 1408 | 132.519 | 125.769 | -6.750 | -9.648 to -1.938 |
| `claim` | 32 | 9.961 | 12.973 | +3.012 | +2.930 to +3.414 |
| `claim` | 256 | 29.023 | 30.438 | +1.414 | -6.625 to +3.218 |
| `claim` | 1408 | 25.535 | 29.121 | +3.586 | +2.492 to +4.071 |
| `claim_copy` | 32 | 10.684 | 23.504 | +12.820 | +12.500 to +13.109 |
| `claim_copy` | 256 | 31.114 | 44.082 | +12.968 | +12.289 to +15.000 |
| `claim_copy` | 1408 | 130.250 | 145.321 | +15.071 | +10.813 to +17.704 |
| `poll` | 32 | 3.586 | 3.527 | -0.059 | -0.102 to +0.187 |
| `poll` | 256 | 4.050 | 4.071 | +0.020 | -0.055 to +0.281 |
| `poll` | 1408 | 6.024 | 5.989 | -0.035 | -0.187 to +0.086 |
| `controlled_poll` | 32 | 3.351 | 3.633 | +0.282 | +0.258 to +0.625 |
| `controlled_poll` | 256 | 4.039 | 4.321 | +0.282 | +0.203 to +0.360 |
| `controlled_poll` | 1408 | 6.160 | 6.144 | -0.016 | -1.047 to +0.196 |
| `empty_poll` | 32 | 11.093 | 10.789 | -0.304 | -0.398 to +0.445 |
| `empty_poll` | 256 | 11.261 | 10.758 | -0.504 | -1.101 to -0.164 |
| `empty_poll` | 1408 | 11.035 | 10.872 | -0.163 | -0.508 to -0.085 |

`claim` omits the payload copy. `claim_copy` includes it. Poll costs are per
fragment. Empty-poll costs are per call. Separate counted builds recorded zero
Rust allocations in these raw and wrapper cases.

The original owned claim implementation committed with Rust stores. The retained
code calls `aeron_buffer_claim_commit` and `aeron_buffer_claim_abort`, including
abort on drop. Restoring those calls satisfies the C-binding requirement and is
not counted as a speedup. Measurements that bypassed native commit are excluded.

Direct poll callbacks already use generic `extern "C-unwind"` trampolines. The
audited callback had no trait-object dispatch, allocation, reference-count
increment or `catch_unwind`. Its byte-count callback had five emitted instructions
against three for raw C dispatch. Publication probes load the cached native
pointer once and have no atomic reference-count instruction. Standalone raw and
wrapper return ABIs differ, so their instruction counts are not timed wrapper tax.

## Files and lifetime checks

The implementation changes are in these generator files. Client, Archive and
driver documentation snapshots contain the generated output.

- [common.rs](rusteron-code-gen/src/common.rs) contains shared owners, inline
  storage, direct dependency retention and callback storage.
- [generator.rs](rusteron-code-gen/src/generator.rs) and
  [arg_classifier.rs](rusteron-code-gen/src/arg_classifier.rs) generate owner
  construction, retained setters and String output methods.
- [aeron_custom.rs](rusteron-code-gen/src/aeron_custom.rs) contains client claims,
  scoped images, URI storage, native getters and reserved-value callbacks.
- [aeron_custom_archive.rs](rusteron-code-gen/src/aeron_custom_archive.rs) contains
  credential responses, parameter owners, context copies and Archive text output.
- [convenience.rs](rusteron-code-gen/src/convenience.rs) skips unused counter labels
  during native key searches.

Owners keep native addresses stable. Native cleanup runs before retained parents
and callbacks drop. Dependency replacement drops old state after unlocking its
vector. Context copies retain their own callback references. Shared owners retain
Send bounds. Scoped APIs borrow their storage until C returns, including error
and panic paths. Claims still use native claim, commit and abort calls.

Regression tests check these contracts in the client and Archive test directories
and generator unit tests. They cover pointer identity after clones and moves,
callback replacement during active borrows, context snapshots, cross-thread
release, native cleanup, String capacity and UTF-8 boundaries. Compile-fail tests
reject borrowed values that escape their owners or closures.

## Environment and method

- Intel Xeon Platinum 8375C at 2.90 GHz, KVM guest, eight logical CPUs and four
  guest core IDs. Driver and conductor used CPU 0, receiver CPU 1 and publisher
  CPU 2. Affinity succeeded. No guest CPU was isolated.
- Rust 1.98.1, LLVM 22.1.8, x86_64 Linux. GCC 14.2 built Aeron C 1.54.3.
  The rejected cross-language LTO comparison used Clang and LLD 22.1.8.
- Release benchmark builds used `target-cpu=native`, fat LTO and one codegen unit.
  Both static and default linking built C from source. Timing builds disabled
  the allocation counter and enabled none of `extra-logging`, `backtrace` or
  `log-c-bindings`. Counted builds ran separately.
- IPC used unique directories under `/dev/shm`, 1 MiB terms and a 4096-byte MTU.
  The 32, 256 and 1408-byte messages were unfragmented. Safety tests used `/tmp`.
- Trials alternated baseline and patch, with warmup before measurement. Micro
  batches contained 128 operations. Poll input and receive draining were untimed.
  Builds and tests did not overlap timing runs. Statistics are medians of trials.
- The guest exposed no CPU PMU. `perf_event_paranoid` was 4. Hardware counters
  and task-clock were denied. No cycles, retired-instruction, IPC, cache-miss or
  branch-miss measurement is claimed.

RTT and p99.99 results were mixed. The latest default 1408-byte throughput result
initially regressed 6.3%. Eight additional paired trials measured 2.6% more wrapper
throughput while raw C increased 1.6%. This does not establish an IPC improvement
for the latest configuration changes. Prepared vectors also had 1408-byte
throughput regressions. No ReplayMerge or descriptor performance gain is claimed.

## Rejected experiments

| Experiment | Observation | Decision |
| --- | --- | --- |
| Keep four dependency snapshots on the stack | All six p50 medians regressed 3.7% to 10.4% | Removed |
| Move callback panic containment | Loaded static 256-byte poll regressed 5.0%; default 1408-byte poll regressed 1.9% | Removed |
| Remove nullable-slice conversion in direct polling | Removed two callback instructions; 32-byte poll changed 3.511 to 3.644 ns | Removed |
| Make cross-language ThinLTO the default | Throughput fell at all three payload sizes; RTT changes were mixed | Removed |
| Initialize only populated native vectors | Static gains accompanied a default two-part regression of 24.375 to 44.718 ns | Removed |
| Compute header position in Rust | Replaced the existing C getter | Removed as outside scope |
| Pack replication inputs into all low-level owners | Default request p50 took 39.2% to 42.1% less time, but every low-level owner reserved 112 extra bytes | Removed after review; owned builders use ordinary dependencies and scoped requests retain `with_params` |

## Validation

The implementation passed these checks after the codegen and complexity reviews.

| Check | Result |
| --- | --- |
| Workspace tests | 1492 passed, 0 failed, 45 ignored |
| Static client and Archive unit tests | 645 passed, 0 failed, 9 ignored |
| Snapshot filter | 7 passed |
| Static workspace Clippy, all targets | Passed with the two existing test lints below allowed |
| Static client and Archive with `log-c-bindings` | Passed `cargo check` |
| Workspace formatting and whitespace checks | Passed |
| Valgrind parameter-owner tests | 2 passed, no unsuppressed errors or definite or possible leaks |
| Miri Stacked Borrows, inline storage and dependency lifetimes | 12 passed |
| Miri Tree Borrows, inline storage | 4 passed |

Workspace tests used `AERON_DIR=/tmp/rusteron-complexity-aeron-` to keep concurrent
drivers off the 128 MiB `/dev/shm` mount. Static tests used a separate directory.
Valgrind used the existing `valgrind.supp` file for Rust runtime allocations.
Miri checked Rust ownership without executing C. AddressSanitizer was not rerun
after this refactor.

Strict workspace Clippy stops on two pre-existing test warnings.
`rusteron-client/tests/getter_strings.rs` triggers `manual_c_str_literals`.
`rusteron-archive/tests/soundness_regression.rs` triggers `type_complexity`.
The complete run used `-D warnings` with those two lints allowed. Neither test
changed in this refactor. Cargo also reports the existing unused `release`
manifest key.
