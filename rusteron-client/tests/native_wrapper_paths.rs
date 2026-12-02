//! Native coverage for counter lookups and scoped URI parsing.
use rusteron_client::*;
use rusteron_media_driver::testing::EmbeddedDriver;
use std::cell::Cell;
use std::time::Duration;

#[test]
fn counter_key_search_preserves_order_filters_and_panics() {
    let driver = EmbeddedDriver::launch().unwrap();
    let client = Aeron::connect_dir(driver.dir()).unwrap();
    let reader = client.counters_reader();
    let counters = (0..6i64)
        .map(|i| {
            client
                .add_counter(
                    if i == 2 { 1_400_009 } else { 1_400_008 },
                    &i.to_le_bytes(),
                    &"é".repeat(190),
                    Duration::from_secs(5),
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let ids = counters
        .iter()
        .map(|c| c.get_constants().unwrap().counter_id())
        .collect::<Vec<_>>();
    let mut visited = Vec::new();
    assert_eq!(
        reader.find_by_type_id(1_400_008, |key| {
            visited.push(i64::from_le_bytes(key[..8].try_into().unwrap()));
            false
        }),
        None
    );
    assert_eq!(visited, [0, 1, 3, 4, 5]);
    let calls = Cell::new(0);
    assert_eq!(
        reader.find_by_type_id(1_400_008, |_| {
            calls.set(calls.get() + 1);
            true
        }),
        Some(ids[0])
    );
    assert_eq!(calls.get(), 1);
    assert_eq!(reader.find_by_type_id(1_400_010, |_| panic!("wrong type")), None);
    for i in [0, 1, 3, 4, 5] {
        assert_eq!(
            reader.find_by_type_and_registration_id(1_400_008, i),
            Some(ids[i as usize])
        );
    }
    assert_eq!(reader.find_by_type_and_registration_id(1_400_008, 2), None);
    assert_eq!(reader.find_by_type_and_registration_id(1_400_008, -1), None);
    // The key prefix is not the native counter value descriptor's registration id.
    assert_ne!(reader.find_by_type_id_and_registration_id(1_400_008, 0), ids[0]);
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        reader.find_by_type_id(1_400_008, |_| std::panic::panic_any(719usize));
    }))
    .unwrap_err();
    assert_eq!(payload.downcast_ref::<usize>(), Some(&719));
    assert_eq!(reader.find_by_type_id(1_400_008, |_| true), Some(ids[0]));
}

#[test]
fn scoped_uri_uses_native_parse_output_and_closes_after_errors_and_panics() {
    for prefix in ["aeron:ipc?alias=", "aeron:udp?ttl=42|endpoint=127.0.0.1:40123|alias="] {
        for size in [32, 256, 1408] {
            let text = format!("{prefix}{}", "x".repeat(size)).into_c_string();
            let owned = unsafe { AeronUri::new_zeroed_on_heap() };
            owned.parse(text.to_bytes().len(), &text).unwrap();
            let expected = owned.sprint_as_string(8192).unwrap();
            let ttl = owned.multicast_ttl();
            let found = AeronUri::with_parsed(&text, |uri| {
                assert_eq!(uri.multicast_ttl(), ttl);
                assert_eq!(uri.type_(), owned.type_());
                // A nested parse must not invalidate the outer URI's pointers.
                assert_eq!(
                    AeronUri::with_parsed(c"aeron:ipc", |inner| inner.multicast_ttl()).unwrap(),
                    0
                );
                uri.sprint_as_string(8192).unwrap()
            })
            .unwrap();
            assert_eq!(found, expected);
            // SAFETY: the owned storage stays live until after native URI cleanup.
            unsafe { bindings::aeron_uri_close(owned.get_inner()) };
        }
    }
    let called = Cell::new(false);
    for invalid in [c"bad:ipc", c"aeron:ipc?alias=", c"aeron:udp?alias=ok|broken="] {
        assert!(AeronUri::with_parsed(invalid, |_| called.set(true)).is_err());
    }
    let too_long = format!("aeron:ipc?alias={}", "x".repeat(4096)).into_c_string();
    assert!(AeronUri::with_parsed(&too_long, |_| called.set(true)).is_err());
    assert!(!called.get());
    let payload = std::panic::catch_unwind(|| {
        AeronUri::with_parsed(c"aeron:ipc?alias=cleanup", |_| std::panic::panic_any(913usize)).unwrap();
    })
    .unwrap_err();
    assert_eq!(payload.downcast_ref::<usize>(), Some(&913));
    assert_eq!(
        AeronUri::with_parsed(c"aeron:ipc", |uri| uri.multicast_ttl()).unwrap(),
        0
    );
}
