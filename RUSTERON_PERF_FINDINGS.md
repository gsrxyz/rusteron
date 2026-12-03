# Retained wrapper improvements

The performance changes cover fixed URI setters and counter key searches.
Both call the existing Aeron C bindings. The upstream C sources are unchanged.
The comparison baseline is authenticated rusteron 0.3.4 at
`e0fc65b11d021b55928a12b3583d3d3301a1d867`.

These measurements were recorded before cleanup. The one-off benchmark runners,
raw logs and rejected experiments have been removed from the branch.
The existing crate benchmarks remain.

## Measured gains

| Case | Median time reduction | Instruction reduction | Rust allocations |
| --- | ---: | ---: | --- |
| Fixed setters on an existing URI builder | 21.7% to 30.1% | 21.3% to 24.8% | 1 to 0 per setter |
| Fresh IPC builder plus a boolean setter | 17.6% | 13.7% | 4 to 2 |
| Counter key searches | 54.3% to 97.5% | 68.5% to 98.6% | 0 in both builds |

The changed helpers have lower p50 in 514 of 516 paired trials.
Every case has lower median p50, p99, p99.9 and p99.99 across the rounds.
Instruction counts use Callgrind Ir. Allocation counts exclude C allocations.

Representative measurements follow. Times are medians across 12 rounds.
Instruction counts are the same in all three repetitions.

| Case | Baseline ns | Patched ns | Baseline Ir/op | Patched Ir/op |
| --- | ---: | ---: | ---: | ---: |
| URI sparse setter | 74.473 | 54.246 | 1036 | 805.5 |
| URI media setter | 76.023 | 57.809 | 1056 | 829.5 |
| URI control mode setter | 101.340 | 79.320 | 1234.5 | 971 |
| Fresh IPC builder plus boolean setter | 290.723 | 239.414 | 3541.5 | 3057.5 |
| 1 application counter, empty label, first match | 595.867 | 186.855 | 8828 | 1758 |
| 64 application counters, empty labels, last match | 945.090 | 431.473 | 14183 | 4467 |
| 64 application counters, 380-byte ASCII labels, last match | 2223.715 | 426.668 | 31143 | 4467 |
| 64 application counters, 380-byte UTF-8 labels, last match | 15532.387 | 425.312 | 269991 | 4467 |

There is no demonstrated messaging hot path improvement. The completed IPC/UDP
comparison found identical messaging machine code and identical instruction
counts in all 60 instruction cases. Timing varied on the VM. These measurements
cannot establish zero regression for every input, architecture or scheduler.

## Fixed URI values

`rusteron-code-gen/src/convenience.rs` emits `put` with static C strings for
boolean, media and control mode values. `common.rs` supplies `as_c_str` for
`Media` and `ControlMode`. The previous setters created a temporary `CString`
on every call. Aeron C still validates and copies the value through
`aeron_uri_string_builder_put`.

The static strings have process lifetime and a terminating NUL. The change adds
no retained pointers or cleanup rules. Tests cover both media values, all three
control modes and all eight boolean setters, including replacement values.
They compare the stored values with native `put` calls.

The inspected setter assembly removes `CString::new::SpecNewImpl` and the
matching free call. The native `aeron_uri_string_builder_put` call remains.

## Counter key searches

`rusteron-code-gen/src/aeron_custom.rs` gives `find_by_type_id` a callback that
reads keys without decoding unused labels. It calls
`aeron_counters_reader_foreach_counter`. C controls iteration and memory ordering.
The old general callback validated every label as UTF-8, including counters with
a different type and counters after a match.

The callback state stays on the stack until the synchronous C call returns.
C retains neither the state nor the key slices. The callback catches predicate
panics, and Rust resumes them after C returns. The search still returns the first
match and calls predicates in native order. Tests check iteration order, missing
keys, missing types, first matches and recovery after a predicate panic.

All 31 counter instruction cases improve. The measured callback has 42 static
instructions instead of 69, including cold paths and alignment. It removes the
UTF-8 validation call and retains panic cleanup. A 64 KiB captured predicate has
one input `memcpy` in both release builds.

## Measurement method

The machine is a KVM guest with an Intel Xeon Platinum 8375C and eight logical
CPUs. The builds use Rust 1.98.1, LLVM 22.1.8, GCC 14.2, release mode, `static`,
Rust fat LTO, one codegen unit and `x86-64-v3` for Rust and C.
Logging and backtrace features are disabled. C uses the existing build scripts
without cross-language LTO.

Both versions built sequentially at identical source and Cargo project paths.
They used the same fixture source, dependencies and native driver.
Trials alternated baseline-first and patch-first order.
The native driver used CPU 0, and focused measurements used CPU 2.
Counter clients used conductor invoker mode. The guest core IDs are distinct.
The CPUs are not scheduler-isolated. Drivers used fresh directories on `/dev/shm`.

Focused timings used 12 paired rounds, 25,600 warmup operations and 1,000 samples
of 128 operations. Percentiles describe batch means, not individual calls.
The p99.99 value is the maximum of those 1,000 samples. Longer repeats of three
URI cases used 24 paired rounds and 10,000 samples. Their median p99.99 batch
means fell by 11.0% to 18.8%.

Counter cases cover 0, 1 and 64 application counters; labels of 0, 32 and 380
bytes; ASCII and multibyte UTF-8; first and last matches; and missing keys and
types. The native reader also contains the driver's system counters.
A free-text URI setter was the unchanged control.

Callgrind measured application-thread Ir at 1,024 and 2,048 operations.
Subtracting the counts removes fixed measurement overhead. Each pair ran three
times. A separate build counted Rust allocations on the measured thread.
Hardware counters were unavailable because `perf stat` could not enable cycles.

## Safety correction and test fixture

The existing handler registration safety correction remains. Add operations
retain callback state before calling C, including error returns. Six client
add/remove methods require `unsafe` because a native conductor timeout can leave
a stack command queued. This is a breaking safety API change. Its tests cover
callback retention and the unsafe declarations.

The Archive proxy clone test requests a 64 KiB IPC term. Its default 192 MiB log
could not fit the environment's 128 MiB shared-memory mount.
The changelog records both changes separately from the performance changes.

## Verification

The retained code passed both full workspace test runs, with default features
and with `static`. Each run had 1,376 passing tests, zero failures and 39 ignored
tests. The commands set `AERON_IPC_TERM_BUFFER_LENGTH=2097152` and
`AERON_TERM_BUFFER_LENGTH=2097152` and used `--test-threads=1`.
Formatting and Clippy passed with warnings denied, including all static targets.

Memcheck reported zero errors for the URI replacement test and four release
counter cases. The debug counter test used an AVX-512 instruction unsupported by
Valgrind and was excluded from the Memcheck passes. Native tests covered
predicate panic recovery.

The review found no new owner types, reference-count operations, native layout
assumptions or C function-name exceptions in the two performance changes.
Their inputs and return values are unchanged.
