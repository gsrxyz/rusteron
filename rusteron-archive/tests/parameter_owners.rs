//! Native parameter initialization after owner clones move and drop.
use rusteron_archive::bindings::*;
use rusteron_archive::*;

#[test]
fn replay_owner_keeps_its_address_and_native_initialization_matches_c() {
    let original = AeronArchiveReplayParams::builder()
        .position(4096)
        .length(8192)
        .build()
        .unwrap();
    let pointer = original.get_inner();
    let moved = Box::new(original.clone());
    drop(original);
    assert_eq!(moved.position(), 4096);
    assert_eq!(moved.get_inner(), pointer);
    moved.init().unwrap();
    let mut native = aeron_archive_replay_params_t::default();
    // SAFETY: both values have complete writable native storage.
    unsafe {
        assert_eq!(aeron_archive_replay_params_init(&raw mut native), 0);
        assert_eq!(*moved.get_inner(), native);
    }
    assert_eq!(moved.get_inner(), pointer);
}

#[test]
fn replication_owner_keeps_inputs_after_clones_move_and_allows_native_initialization() {
    let original = AeronArchiveReplicationParams::builder()
        .live_destination("live")
        .replication_channel("replication")
        .src_response_channel("response")
        .encoded_credentials("credentials")
        .build()
        .unwrap();
    let pointer = original.get_inner();
    let moved = Box::new(AeronArchiveReplicationParams::clone(&original));
    drop(original);
    assert_eq!(moved.live_destination(), "live");
    assert_eq!(moved.replication_channel(), "replication");
    assert_eq!(moved.src_response_channel(), "response");
    assert_eq!(moved.get_inner(), pointer);
    moved.init().unwrap();
    let mut native = aeron_archive_replication_params_t::default();
    // SAFETY: C initializes every native field before either value is read.
    unsafe {
        assert_eq!(aeron_archive_replication_params_init(&raw mut native), 0);
        assert_eq!(*moved.get_inner(), native);
    }
    assert_eq!(moved.get_inner(), pointer);
}
