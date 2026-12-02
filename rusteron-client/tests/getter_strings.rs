//! Copies of native text through generated String getters.
use rusteron_client::*;

#[test]
fn text_getters_reuse_storage_and_copy_before_native_changes() {
    let context = AeronContext::new().unwrap();
    let builder = AeronUriStringBuilder::ipc().unwrap();
    let mut output = String::new();
    for text in ["x".repeat(32), "é☃🦀".repeat(32), "x".repeat(1408), String::new()] {
        let native = std::ffi::CString::new(text.as_str()).unwrap();
        context.set_dir(&native).unwrap();
        builder.alias(&text).unwrap();
        context.get_dir_into(&mut output);
        assert_eq!(output, context.get_dir_owned());
        assert_eq!(output, text);
        let capacity = output.capacity();
        let pointer = output.as_ptr();
        builder.get_into(c"alias", &mut output);
        assert_eq!(output, text);
        assert_eq!(output.capacity(), capacity);
        assert_eq!(output.as_ptr(), pointer);
        builder.alias("replacement").unwrap();
        context.set_dir(c"replacement").unwrap();
        assert_eq!(output, text);
    }
    output.push_str("stale");
    builder.get_into(c"missing", &mut output);
    assert!(output.is_empty());
    let invalid = std::ffi::CStr::from_bytes_with_nul(b"invalid\xff\0").unwrap();
    context.set_dir(invalid).unwrap();
    builder.put(c"alias", invalid).unwrap();
    for uri in [false, true] {
        output.push_str("stale");
        if uri {
            builder.get_into(c"alias", &mut output);
        } else {
            context.get_dir_into(&mut output);
        }
        assert!(output.is_empty());
    }
}

#[test]
fn uri_from_str_copies_temporary_text_and_preserves_error_codes() {
    for length in [0, 32, 256, 1408, 2030, 2031, 2032, 3000] {
        let builder: AeronUriStringBuilder = {
            let text = if length == 0 {
                "aeron:ipc".to_owned()
            } else {
                format!("aeron:ipc?alias={}", "x".repeat(length))
            };
            text.parse().unwrap()
        };
        assert_eq!(builder.get_owned(c"alias"), "x".repeat(length));
        let copy = builder.clone();
        drop(builder);
        assert_eq!(copy.get_owned(c"alias"), "x".repeat(length));
    }
    for text in ["aeron:ipc?alias=before\0after", "\0"] {
        assert_eq!(text.parse::<AeronUriStringBuilder>().unwrap_err().code, -1);
    }
    for text in ["", "invalid", "aeron:ipc?alias=valid|=invalid"] {
        let input = std::ffi::CString::new(text).unwrap();
        let builder = AeronUriStringBuilder::default();
        let expected = builder.init_on_string(&input).unwrap_err();
        assert_eq!(text.parse::<AeronUriStringBuilder>().unwrap_err().code, expected.code);
    }
}

#[test]
fn native_error_text_copy_survives_the_next_error() {
    let builder = AeronUriStringBuilder::default();
    builder.init_on_string(c"invalid").unwrap_err();
    let expected = Aeron::errmsg_owned();
    assert!(!expected.is_empty());
    let mut output = String::new();
    Aeron::errmsg_into(&mut output);
    assert_eq!(output, expected);
    builder.init_on_string(c"aeron:ipc?alias=valid|=invalid").unwrap_err();
    assert_eq!(output, expected);
}
