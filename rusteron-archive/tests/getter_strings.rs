//! Archive context text copies through native getters.
use rusteron_archive::*;

#[test]
fn archive_text_copy_survives_context_changes_and_reuses_capacity() {
    let context = AeronArchiveContext::new().unwrap();
    let mut output = String::with_capacity(4096);
    let pointer = output.as_ptr();
    for alias in ["plain".to_owned(), "é☃🦀".repeat(32), "x".repeat(1408)] {
        let text = format!("aeron:ipc?alias={alias}");
        let native = std::ffi::CString::new(text.as_str()).unwrap();
        context.set_control_request_channel(&native).unwrap();
        context.get_control_request_channel_into(&mut output);
        assert_eq!(output, text);
        assert_eq!(output, context.get_control_request_channel_owned());
        assert_eq!(output.as_ptr(), pointer);
        context.set_control_request_channel(c"aeron:ipc").unwrap();
        assert_eq!(output, text);
    }
    drop(context);
    assert!(!output.is_empty());
}
