//! String conversion over the real native Archive response poller.
#[path = "fixtures/native_archive.rs"]
mod native_archive;
use native_archive::{NativeArchive, SESSION, response};
use rusteron_archive::*;

#[test]
fn error_string_preserves_native_output_and_utf8_boundaries() {
    let fixture = NativeArchive::new();
    // SAFETY: fixture owns the Archive and its dependencies for this test.
    let archive = unsafe { AeronArchive::from_ptr(fixture.pointer()) };
    for message in [
        b"authentication rejected".as_slice(),
        "é☃🦀".as_bytes(),
        b"valid\xfftail",
        b"head\0tail",
    ] {
        let encoded = response(SESSION, message);
        for requested in [0, 1, 2, 3, 4, 7, 16, 64, 8192] {
            let mut output = String::with_capacity(requested);
            let capacity = output.capacity();
            let pointer = output.as_ptr();
            fixture.offer(&encoded);
            assert_eq!(archive.poll_for_error_response_into(&mut output).unwrap(), 0);
            let written = &message[..message.len().min(capacity.saturating_sub(1))];
            let end = written.iter().position(|&byte| byte == 0).unwrap_or(written.len());
            let valid = std::str::from_utf8(&written[..end]).map_or_else(|error| error.valid_up_to(), str::len);
            assert_eq!(output.as_bytes(), &written[..valid]);
            assert_eq!(output.capacity(), capacity);
            assert_eq!(output.as_ptr(), pointer);
            // An empty poll must clear the previous response, including spare capacity.
            assert_eq!(archive.poll_for_error_response_into(&mut output).unwrap(), 0);
            assert!(output.is_empty());
        }
    }
    fixture.offer(&response(SESSION + 1, b"different control session"));
    let mut output = String::from("old response");
    archive.poll_for_error_response_into(&mut output).unwrap();
    assert!(output.is_empty());
}

#[test]
fn native_poll_error_leaves_the_string_empty() {
    let fixture = NativeArchive::new();
    // SAFETY: no other thread polls this Archive. This flag makes the native
    // lock guard reject the call before it touches the output buffer.
    unsafe { (*fixture.pointer()).is_in_callback = true };
    let archive = unsafe { AeronArchive::from_ptr(fixture.pointer()) };
    let mut output = String::from("old response");
    let capacity = output.capacity();
    assert!(archive.poll_for_error_response_into(&mut output).is_err());
    assert!(output.is_empty());
    assert_eq!(output.capacity(), capacity);
    // SAFETY: restore the Archive before the next call and native close.
    unsafe { (*fixture.pointer()).is_in_callback = false };
    archive.poll_for_error_response_into(&mut output).unwrap();
    assert!(output.is_empty());
}
