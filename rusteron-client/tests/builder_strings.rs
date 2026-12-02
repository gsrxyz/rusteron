//! URI builder output through native C formatting.
use rusteron_client::*;

#[test]
fn builder_string_matches_native_output_at_utf8_boundaries() {
    let builder = AeronUriStringBuilder::ipc().unwrap();
    for alias in ["plain", "é☃🦀", ""] {
        builder.alias(alias).unwrap();
        for capacity in [9, 10, 11, 12, 15, 16, 17, 31, 4096, 65536] {
            let mut output = String::with_capacity(capacity);
            let capacity = output.capacity();
            let pointer = output.as_ptr();
            let mut native = vec![0u8; capacity];
            let code = builder.sprint(&mut native).unwrap();
            assert_eq!(builder.sprint_into(&mut output).unwrap(), code);
            let end = native.iter().position(|&byte| byte == 0).unwrap_or(capacity);
            let valid = std::str::from_utf8(&native[..end]).map_or_else(|error| error.valid_up_to(), str::len);
            assert_eq!(output.as_bytes(), &native[..valid]);
            assert_eq!(output.capacity(), capacity);
            assert_eq!(output.as_ptr(), pointer);
        }
    }
}

#[test]
fn builder_string_is_empty_after_a_native_error() {
    let builder = AeronUriStringBuilder::default();
    builder.init_new().unwrap();
    for mut output in [String::new(), String::from("old URI")] {
        let capacity = output.capacity();
        assert!(builder.sprint_into(&mut output).is_err());
        assert!(output.is_empty());
        assert_eq!(output.capacity(), capacity);
    }
}

#[test]
fn builder_string_reuses_nonempty_destinations_for_complete_native_output() {
    let builder = AeronUriStringBuilder::udp_control("localhost:12345", ControlMode::Manual).unwrap();
    for capacity in [4096, 65536] {
        let mut output = String::with_capacity(capacity);
        let pointer = output.as_ptr();
        for alias in ["x".repeat(1408), "é☃🦀".repeat(32), String::new(), "short".into()] {
            output.clear();
            output.push_str(&"z".repeat(capacity - 1));
            builder.alias(&alias).unwrap();
            let mut native = vec![0xa5; capacity];
            let code = builder.sprint(&mut native).unwrap();
            let expected = std::ffi::CStr::from_bytes_until_nul(&native).unwrap().to_str().unwrap();
            assert_eq!(builder.sprint_into(&mut output).unwrap(), code);
            assert_eq!(output, expected);
            assert_eq!(output.as_ptr(), pointer);
            assert_eq!(output.capacity(), capacity);
        }
    }
}
