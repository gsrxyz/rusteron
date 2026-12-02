//! Owned URIs and URI builders retain their native addresses across handle moves.
use rusteron_client::*;

#[test]
fn builder_owner_keeps_its_address_and_entries_after_the_original_drops() {
    for size in [32, 256, 1408] {
        let original = AeronUriStringBuilder::ipc().unwrap();
        let alias = "x".repeat(size);
        original.alias(&alias).unwrap();
        let pointer = original.get_inner();
        let remaining = Box::new(original.clone());
        drop(original);
        assert_eq!(remaining.get_inner(), pointer);
        assert_eq!(remaining.get_owned(c"alias"), alias);
        let mut output = String::with_capacity(4096);
        remaining.build_into(&mut output).unwrap();
        assert_eq!(output, format!("aeron:ipc?alias={alias}"));
        remaining.init_on_string(c"aeron:udp?endpoint=localhost:12345").unwrap();
        assert_eq!(remaining.get_inner(), pointer);
        assert_eq!(remaining.get_owned(c"endpoint"), "localhost:12345");
    }
}

#[test]
fn builder_owner_can_reinitialize_after_a_native_parse_error() {
    let original = AeronUriStringBuilder::ipc().unwrap();
    let remaining = original.clone();
    let pointer = remaining.get_inner();
    drop(original);
    assert!(remaining.init_on_string(c"invalid").is_err());
    remaining.init_new().unwrap();
    remaining.media(Media::Ipc).unwrap().alias("recovered").unwrap();
    assert_eq!(remaining.get_inner(), pointer);
    assert_eq!(remaining.build(4096).unwrap(), "aeron:ipc?alias=recovered");
}

#[test]
fn owned_uri_internal_pointers_survive_owner_moves_and_clone_drops() {
    for size in [32, 256, 1408] {
        let text = format!("aeron:udp?endpoint=localhost:12345|ttl=42|alias={}", "x".repeat(size)).into_c_string();
        // SAFETY: native parse initializes this storage before its getters run.
        let original = unsafe { AeronUri::new_zeroed_on_heap() };
        let pointer = original.get_inner();
        assert!(original.parse(7, c"invalid").is_err());
        original.parse(text.to_bytes().len(), &text).unwrap();
        let expected = original.sprint_as_string(8192).unwrap();
        assert!(expected.contains(&format!("alias={}", "x".repeat(size))));
        let remaining = Box::new(original.clone());
        drop(original);
        assert_eq!(remaining.get_inner(), pointer);
        assert_eq!(remaining.multicast_ttl(), 42);
        assert_eq!(remaining.sprint_as_string(8192).unwrap(), expected);
        // SAFETY: the last owner retains all internal URI pointers until native cleanup.
        unsafe { bindings::aeron_uri_close(pointer) };
    }
}
