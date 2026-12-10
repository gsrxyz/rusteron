//! Per-operation cost of the hot paths over IPC: `offer`, `offerv` and `try_claim` + `commit` on
//! concurrent and exclusive publications, `poll` per fragment, header reads inside the poll handler (the slope between 0, 1 and 4 reads), and the
//! generated `get_constants` getters.
//! Used to compare build setups such as cross-language LTO.
//! Run with `cargo bench -p rusteron-client --features static --bench hot_path`.

use criterion::{Criterion, criterion_group, criterion_main};
use rusteron_client::bindings::{
    aeron_controlled_fragment_handler_action_t, aeron_exclusive_publication_offerv, aeron_exclusive_publication_t,
    aeron_header_t, aeron_iovec_t, aeron_subscription_poll,
};
use rusteron_client::*;
use rusteron_media_driver::testing::EmbeddedDriver;
use std::ffi::{CStr, c_void};
use std::hint::black_box;
use std::time::{Duration, Instant};

const STREAM_ID: i32 = 7003;
const EXCLUSIVE_STREAM_ID: i32 = 7004;
static CHANNEL: &CStr = AERON_IPC_STREAM;
const PAYLOAD_LEN: usize = 32;
// a 32-byte payload takes a 64-byte frame
const FRAME_LEN: i64 = 64;
const BATCH: u64 = 1024;

#[derive(Default)]
struct ByteCounter(u64);

impl AeronFragmentHandlerCallback for ByteCounter {
    #[inline]
    fn handle_aeron_fragment_handler(&mut self, message: &[u8], _: &AeronHeader) {
        self.0 += message.len() as u64;
    }
}
impl AeronControlledFragmentHandlerCallback for ByteCounter {
    #[inline]
    fn handle_aeron_controlled_fragment_handler(
        &mut self,
        message: &[u8],
        _: &AeronHeader,
    ) -> aeron_controlled_fragment_handler_action_t {
        self.0 += message.len() as u64;
        aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE
    }
}

struct Harness {
    publisher: AeronPublication,
    subscription: AeronSubscription,
    exclusive: AeronExclusivePublication,
    exclusive_subscription: AeronSubscription,
    claim: AeronBufferClaim,
    payload: [u8; PAYLOAD_LEN],
    _aeron: Aeron,
    _ctx: AeronContext,
    // last, so the client closes before the driver stops
    _driver: EmbeddedDriver,
}

fn harness() -> Harness {
    let driver = EmbeddedDriver::launch().unwrap();
    let ctx = AeronContext::new().unwrap();
    ctx.set_dir(&driver.dir().into_c_string()).unwrap();
    let aeron = Aeron::new(&ctx).unwrap();
    aeron.start().unwrap();
    let timeout = Duration::from_secs(5);
    let publisher = aeron.add_publication(CHANNEL, STREAM_ID, timeout).unwrap();
    let subscription = aeron
        .add_subscription(CHANNEL, STREAM_ID, Handlers::NONE, Handlers::NONE, timeout)
        .unwrap();
    let exclusive = aeron
        .add_exclusive_publication(CHANNEL, EXCLUSIVE_STREAM_ID, timeout)
        .unwrap();
    let exclusive_subscription = aeron
        .add_subscription(CHANNEL, EXCLUSIVE_STREAM_ID, Handlers::NONE, Handlers::NONE, timeout)
        .unwrap();
    let deadline = Instant::now() + timeout;
    while !publisher.is_connected() || !exclusive.is_connected() {
        assert!(Instant::now() < deadline, "publication never connected");
        std::thread::sleep(Duration::from_millis(1));
    }
    Harness {
        publisher,
        subscription,
        exclusive,
        exclusive_subscription,
        claim: AeronBufferClaim::default(),
        payload: [7u8; PAYLOAD_LEN],
        _aeron: aeron,
        _ctx: ctx,
        _driver: driver,
    }
}

/// Publishes once through every publish call before timing. Besides warming up, this gives each
/// Aeron C function a second call site, as a real application has: under LTO, LLVM inlines a
/// function called from one site only almost regardless of its size, which would flatter the
/// timed loops.
fn warm_up(h: &mut Harness) {
    let _ = h.publisher.offer(&h.payload);
    if h.publisher.try_claim_raw(PAYLOAD_LEN, &h.claim) >= 0 {
        // SAFETY: the claim succeeded and the publication is open
        let _ = unsafe { h.claim.commit() };
    }
    let _ = h.exclusive.offer(&h.payload);
    if h.exclusive.try_claim_raw(PAYLOAD_LEN, &h.claim) >= 0 {
        // SAFETY: the claim succeeded and the publication is open
        let _ = unsafe { h.claim.commit() };
    }
    offerv(h.exclusive.get_inner(), &h.payload);
    while h.subscription.poll_fn(|_, _| {}, 1024).expect("drain") > 0 {}
    while h.exclusive_subscription.poll_fn(|_, _| {}, 1024).expect("drain") > 0 {}
}

/// `aeron_exclusive_publication_offerv` of `payload` in two halves.
#[inline]
fn offerv(publication: *mut aeron_exclusive_publication_t, payload: &[u8]) -> i64 {
    let (head, tail) = payload.split_at(payload.len() / 2);
    let mut iov = [
        aeron_iovec_t {
            iov_base: head.as_ptr().cast_mut(),
            iov_len: head.len(),
        },
        aeron_iovec_t {
            iov_base: tail.as_ptr().cast_mut(),
            iov_len: tail.len(),
        },
    ];
    // SAFETY: the publication outlives the call, and C only reads through the vectors.
    unsafe { aeron_exclusive_publication_offerv(publication, iov.as_mut_ptr(), 2, None, std::ptr::null_mut()) }
}

/// A publication with the subscription that drains it.
trait Lane {
    fn position(&self) -> i64;
    fn position_limit(&self) -> i64;
    fn subscription(&mut self) -> &mut AeronSubscription;

    fn wait_for_window(&self, batch: u64) {
        while self.position_limit() - self.position() < batch as i64 * FRAME_LEN {
            std::thread::yield_now();
        }
    }

    /// Times `iters` publishes in batches, draining between batches untimed.
    fn time_publish(&mut self, iters: u64, mut publish: impl FnMut()) -> Duration {
        let mut elapsed = Duration::ZERO;
        let mut left = iters;
        while left > 0 {
            let batch = left.min(BATCH);
            self.wait_for_window(batch);
            let before = self.position();
            let start = Instant::now();
            for _ in 0..batch {
                publish();
            }
            elapsed += start.elapsed();
            let published = (self.position() - before) / FRAME_LEN;
            assert!(
                published + 1 >= batch as i64,
                "only {published} of {batch} publishes landed"
            );
            while self.subscription().poll_fn(|_, _| {}, 1024).expect("drain") > 0 {}
            left -= batch;
        }
        elapsed
    }
}

// Each lane borrows only its own fields, so a publish closure can still share the rest of the harness
struct Concurrent<'a>(&'a AeronPublication, &'a mut AeronSubscription);
struct Exclusive<'a>(&'a AeronExclusivePublication, &'a mut AeronSubscription);

impl Lane for Concurrent<'_> {
    fn position(&self) -> i64 {
        self.0.position()
    }
    fn position_limit(&self) -> i64 {
        self.0.position_limit()
    }
    fn subscription(&mut self) -> &mut AeronSubscription {
        self.1
    }
}

impl Lane for Exclusive<'_> {
    fn position(&self) -> i64 {
        self.0.position()
    }
    fn position_limit(&self) -> i64 {
        self.0.position_limit()
    }
    fn subscription(&mut self) -> &mut AeronSubscription {
        self.1
    }
}

impl Harness {
    /// Publishes batches untimed and times polling every fragment back with `poll`.
    fn time_poll(&mut self, iters: u64, mut poll: impl FnMut(&mut AeronSubscription, usize) -> usize) -> Duration {
        let mut elapsed = Duration::ZERO;
        let mut left = iters;
        while left > 0 {
            let batch = left.min(BATCH);
            Concurrent(&self.publisher, &mut self.subscription).wait_for_window(batch);
            for _ in 0..batch {
                while self.publisher.offer(&self.payload).is_err() {}
            }
            let mut read = 0;
            let start = Instant::now();
            while read < batch as usize {
                read += poll(&mut self.subscription, batch as usize - read);
            }
            elapsed += start.elapsed();
            left -= batch;
        }
        elapsed
    }
}

unsafe extern "C-unwind" fn c_count(
    clientd: *mut c_void,
    _buffer: *const u8,
    length: usize,
    _header: *mut aeron_header_t,
) {
    // SAFETY: clientd is the `&mut u64` the poll call passed.
    unsafe { *clientd.cast::<u64>() += length as u64 };
}

fn hot_path(c: &mut Criterion) {
    let mut h = harness();
    warm_up(&mut h);
    let mut g = c.benchmark_group("hot_path");

    let mut concurrent = Concurrent(&h.publisher, &mut h.subscription);
    let mut exclusive = Exclusive(&h.exclusive, &mut h.exclusive_subscription);
    g.bench_function("offer_32b", |b| {
        b.iter_custom(|iters| {
            concurrent.time_publish(iters, || {
                let _ = black_box(h.publisher.offer(black_box(&h.payload)));
            })
        })
    });
    g.bench_function("try_claim_commit_32b", |b| {
        b.iter_custom(|iters| {
            concurrent.time_publish(iters, || {
                if h.publisher.try_claim_raw(PAYLOAD_LEN, &h.claim) >= 0 {
                    // SAFETY: the claim succeeded and the publication is open
                    let _ = black_box(unsafe { h.claim.commit() });
                }
            })
        })
    });
    g.bench_function("exclusive_offer_32b", |b| {
        b.iter_custom(|iters| {
            exclusive.time_publish(iters, || {
                let _ = black_box(h.exclusive.offer(black_box(&h.payload)));
            })
        })
    });
    g.bench_function("exclusive_try_claim_commit_32b", |b| {
        b.iter_custom(|iters| {
            exclusive.time_publish(iters, || {
                if h.exclusive.try_claim_raw(PAYLOAD_LEN, &h.claim) >= 0 {
                    // SAFETY: the claim succeeded and the publication is open
                    let _ = black_box(unsafe { h.claim.commit() });
                }
            })
        })
    });
    let c_exclusive = h.exclusive.get_inner();
    g.bench_function("exclusive_offerv_2x16b", |b| {
        b.iter_custom(|iters| {
            exclusive.time_publish(iters, || {
                black_box(offerv(c_exclusive, black_box(&h.payload)));
            })
        })
    });

    g.bench_function("publication_get_constants", |b| {
        b.iter(|| black_box(h.publisher.get_constants()))
    });
    g.bench_function("subscription_get_constants", |b| {
        b.iter(|| black_box(h.subscription.get_constants()))
    });
    g.bench_function("exclusive_publication_get_constants", |b| {
        b.iter(|| black_box(h.exclusive.get_constants()))
    });
    let image = h.subscription.image_at_index(0).expect("subscription has an image");
    g.bench_function("image_get_constants", |b| b.iter(|| black_box(image.get_constants())));
    drop(image);
    // Compare with `poll_per_fragment` to get the cost of copying the header values
    let mut values_read = 0i64;
    g.bench_function("poll_per_fragment_header_get_values", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                subscription
                    .poll_fn(
                        |_, header| {
                            values_read += header.get_values().expect("header values").frame().term_offset() as i64
                        },
                        limit,
                    )
                    .expect("poll") as usize
            })
        })
    });
    black_box(values_read);
    let mut received = 0u64;
    // The callback work and fragment limits match. Only callback ownership differs.
    let mut direct = ByteCounter::default();
    g.bench_function("poll_callback_per_fragment", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                subscription.poll(&mut direct, limit).expect("poll") as usize
            })
        })
    });
    black_box(direct.0);
    let shared = Handler::new(ByteCounter::default());
    g.bench_function("poll_handler_lock_per_fragment", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                subscription.poll(&mut *shared.lock(), limit).expect("poll") as usize
            })
        })
    });
    black_box(shared.borrow().0);
    g.bench_function("poll_callback_empty", |b| {
        b.iter(|| black_box(h.subscription.poll(&mut direct, 32).expect("poll")))
    });
    g.bench_function("poll_handler_lock_empty", |b| {
        b.iter(|| black_box(h.subscription.poll(&mut *shared.lock(), 32).expect("poll")))
    });
    let c_subscription = h.subscription.get_inner();
    g.bench_function("c_poll_per_fragment", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |_, limit| {
                // SAFETY: the subscription outlives the bench; the handler only writes `received`.
                let n = unsafe {
                    aeron_subscription_poll(c_subscription, Some(c_count), (&raw mut received).cast(), limit)
                };
                n as usize
            })
        })
    });
    g.bench_function("poll_per_fragment", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                subscription
                    .poll_fn(|msg, _| received += msg.len() as u64, limit)
                    .expect("poll") as usize
            })
        })
    });
    g.bench_function("poll_per_fragment_1_header_read", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                subscription
                    .poll_fn(
                        |msg, header| {
                            received += msg.len() as u64;
                            black_box(header.session_id());
                        },
                        limit,
                    )
                    .expect("poll") as usize
            })
        })
    });
    g.bench_function("poll_per_fragment_4_header_reads", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                subscription
                    .poll_fn(
                        |msg, header| {
                            received += msg.len() as u64;
                            black_box(header.session_id());
                            black_box(header.stream_id());
                            black_box(header.term_id());
                            black_box(header.reserved_value());
                        },
                        limit,
                    )
                    .expect("poll") as usize
            })
        })
    });
    // Each 32-byte message is one fragment, so this measures the assembler wrapper cost
    let mut fixed = FragmentAssembler::new(ByteCounter::default()).expect("assembler");
    g.bench_function("assembler_struct_per_message", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                fixed.poll(subscription, limit).expect("poll") as usize
            })
        })
    });
    black_box(fixed.handler().0);
    let mut closures = AeronFragmentClosureAssembler::new().expect("assembler");
    g.bench_function("assembler_closure_per_message", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                closures
                    .poll(subscription, |msg, _| received += msg.len() as u64, limit)
                    .expect("poll") as usize
            })
        })
    });
    let mut controlled = ControlledFragmentAssembler::new(ByteCounter::default()).expect("assembler");
    g.bench_function("controlled_assembler_struct_per_message", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                controlled.poll(subscription, limit).expect("poll") as usize
            })
        })
    });
    black_box(controlled.handler().0);
    let mut controlled_closures = AeronControlledFragmentClosureAssembler::new().expect("assembler");
    g.bench_function("controlled_assembler_closure_per_message", |b| {
        b.iter_custom(|iters| {
            h.time_poll(iters, |subscription, limit| {
                controlled_closures
                    .poll(
                        subscription,
                        |msg, _| {
                            received += msg.len() as u64;
                            aeron_controlled_fragment_handler_action_t::AERON_ACTION_CONTINUE
                        },
                        limit,
                    )
                    .expect("poll") as usize
            })
        })
    });
    g.finish();
    black_box(received);
}

criterion_group!(benches, hot_path);
criterion_main!(benches);
