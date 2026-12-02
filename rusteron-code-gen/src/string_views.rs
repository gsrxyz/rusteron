//! Borrowing and output buffer contracts for native text.

use crate::Method;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StringView {
    Borrowed,
    BorrowedWithLength(&'static str),
    Static,
    Argument(&'static str),
    Unchecked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StringOutput {
    NeedsInitializedBuffer,
    // C does not read the buffer. On success it writes through NUL or leaves the
    // buffer untouched. Seeding its first byte makes untouched output empty.
    NulTerminated,
}

// Audited native output contracts. A char pointer and capacity alone do not
// guarantee NUL termination or permit passing uninitialized storage to C.
const NUL_TERMINATED_OUTPUTS: &[(&str, &str)] = &[
    ("aeron_uri_sprint", "aeron_uri_t"),
    ("aeron_uri_string_builder_sprint", "aeron_uri_string_builder_t"),
    ("aeron_subscription_resolved_endpoint", "aeron_subscription_t"),
    (
        "aeron_subscription_try_resolve_channel_endpoint_port",
        "aeron_subscription_t",
    ),
    ("aeron_archive_poll_for_error_response", "aeron_archive_t"),
];

pub(crate) fn output(method: &Method) -> StringOutput {
    let [receiver, buffer, capacity] = method.arguments.as_slice() else {
        return StringOutput::NeedsInitializedBuffer;
    };
    if method.return_type.is_c_raw_int()
        && buffer.is_mut_c_string()
        && capacity.is_usize()
        && NUL_TERMINATED_OUTPUTS.iter().any(|&(function, native)| {
            method.fn_name == function && receiver.c_type.strip_prefix("* mut ") == Some(native)
        })
    {
        StringOutput::NulTerminated
    } else {
        StringOutput::NeedsInitializedBuffer
    }
}

pub(crate) fn method(wrapper: &str, method: &Method) -> StringView {
    match method.fn_name.as_str() {
        "aeron_version_full"
        | "aeron_version_text"
        | "aeron_version_gitsha"
        | "aeron_archive_client_version_text"
        | "aeron_archive_client_version_git_sha"
        | "aeron_driver_version_text"
        | "aeron_driver_version_git_sha"
        | "aeron_driver_threading_mode_to_string"
        | "aeron_driver_uri_get_offset_info"
        | "aeron_error_code_str" => StringView::Static,
        "aeron_publication_channel" | "aeron_cnc_filename" => StringView::Borrowed,
        // POSIX returns constant text; Windows writes into this bounded buffer.
        "aeron_tmpdir" => StringView::Argument("path"),
        _ => {
            let _ = wrapper;
            StringView::Unchecked
        }
    }
}

pub(crate) fn field(wrapper: &crate::CWrapper, field: &str) -> StringView {
    match (wrapper.type_name.as_str(), field) {
        ("aeron_archive_encoded_credentials_t", "data") => StringView::BorrowedWithLength("length"),
        // These keys point into caller storage and carry their own length, so they are not NUL terminated
        ("aeron_str_to_ptr_hash_map_key_t", "str_") => StringView::BorrowedWithLength("str_length"),
        ("aeron_flow_control_tagged_options_t", "strategy_name") => {
            StringView::BorrowedWithLength("strategy_name_length")
        }
        // Plain data with no native methods and no safe native writer. Every way to fill
        // their pointers (`new`, `from_native`, `from_ptr`, `clone_struct`) is unsafe and
        // requires the text to outlive the handle, and zeroed storage reads as empty
        ("aeron_udp_channel_params_t" | "aeron_ipc_channel_params_t", _) | ("aeron_uri_param_t", "key" | "value") => {
            StringView::Borrowed
        }
        // The role name stays fixed until unsafe native close. Runner constructors
        // require its storage to remain valid for every use of the runner.
        ("aeron_agent_runner_t", "role_name")
        | ("aeron_publication_constants_t" | "aeron_subscription_constants_t", "channel")
        | ("aeron_image_constants_t", "source_identity")
        | ("aeron_archive_recording_descriptor_t", "stripped_channel" | "original_channel" | "source_identity")
        | ("aeron_archive_recording_subscription_descriptor_t", "stripped_channel")
        | ("aeron_archive_replication_params_t", "live_destination" | "replication_channel" | "src_response_channel") => {
            StringView::Borrowed
        }
        // Records without native methods have no safe writer for their text.
        // Their unsafe constructors require the pointers to remain valid.
        _ if !wrapper.opaque
            && wrapper.methods.is_empty()
            && wrapper
                .fields
                .iter()
                .any(|arg| arg.name == field && arg.is_c_string_any()) =>
        {
            StringView::Borrowed
        }
        _ => StringView::Unchecked,
    }
}

pub(crate) fn has_owned_method(wrapper: &str, method: &Method) -> bool {
    (wrapper.ends_with("_context_t") && method.struct_method_name.starts_with("get_"))
        || method.fn_name == "aeron_errmsg"
        || method.fn_name == "aeron_uri_string_builder_get"
}

pub(crate) fn has_owned_field(wrapper: &str) -> bool {
    wrapper.ends_with("_context_t") || wrapper == "aeron_archive_control_response_poller_t"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn native(name: &str) -> Method {
        Method {
            fn_name: name.into(),
            struct_method_name: name.rsplit('_').next().unwrap().into(),
            arguments: vec![],
            return_type: crate::Arg {
                name: String::new(),
                c_type: "* const :: std :: os :: raw :: c_char".into(),
                processing: crate::ArgProcessing::Default,
            },
            docs: Default::default(),
        }
    }

    #[test]
    fn string_outputs_require_an_audited_native_signature() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("bindings/archive.rs");
        let bindings = crate::parse_bindings(&path);
        for &(name, receiver) in NUL_TERMINATED_OUTPUTS {
            let method = bindings
                .wrappers
                .values()
                .flat_map(|wrapper| &wrapper.methods)
                .find(|method| method.fn_name == name)
                .unwrap_or_else(|| panic!("missing native writer {name}"));
            assert_eq!(output(method), StringOutput::NulTerminated, "{name}");

            let mut changed = method.clone();
            changed.fn_name.push_str("_unknown");
            assert_eq!(output(&changed), StringOutput::NeedsInitializedBuffer);

            for (argument, c_type) in [
                (0, "* mut aeron_other_t".into()),
                (0, format!("* const {receiver}")),
                (0, format!("* mut * const {receiver}")),
                (1, "* const :: std :: os :: raw :: c_char".into()),
                (1, "* mut u8".into()),
                (2, "u64".into()),
            ] {
                let mut changed = method.clone();
                changed.arguments[argument].c_type = c_type;
                assert_eq!(output(&changed), StringOutput::NeedsInitializedBuffer, "{changed:?}");
            }

            let mut changed = method.clone();
            changed.return_type.c_type = "i64".into();
            assert_eq!(output(&changed), StringOutput::NeedsInitializedBuffer);
            let mut changed = method.clone();
            changed.arguments.pop();
            assert_eq!(output(&changed), StringOutput::NeedsInitializedBuffer);
            let mut changed = method.clone();
            changed.arguments.push(method.arguments[2].clone());
            assert_eq!(output(&changed), StringOutput::NeedsInitializedBuffer);
        }
    }

    #[test]
    fn unknown_string_writers_keep_the_initialized_buffer_path() {
        use quote::ToTokens;
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("bindings/archive.rs");
        let bindings = crate::parse_bindings(&path);
        let uri = &bindings.wrappers["aeron_uri_t"];
        let writer = uri
            .methods
            .iter()
            .find(|method| method.fn_name == "aeron_uri_sprint")
            .unwrap();
        let mut wrapper = uri.clone();
        let mut unknown = writer.clone();
        unknown.fn_name = "aeron_uri_future_writer".into();
        unknown.struct_method_name = "future_writer".into();
        wrapper.methods = vec![writer.clone(), unknown];
        let generated = crate::generate_rust_code(
            &wrapper,
            &bindings.wrappers,
            false,
            false,
            true,
            &bindings.handlers,
            &bindings.constants,
        );
        let file = syn::parse2::<syn::File>(generated).unwrap();
        let bodies: std::collections::BTreeMap<_, _> = file
            .items
            .into_iter()
            .filter_map(|item| match item {
                syn::Item::Impl(item) => Some(item.items),
                _ => None,
            })
            .flatten()
            .filter_map(|item| match item {
                syn::ImplItem::Fn(item) => Some((item.sig.ident.to_string(), item.block.to_token_stream().to_string())),
                _ => None,
            })
            .collect();
        let known = &bodies["sprint_into"];
        assert!(!known.contains("resize"));
        assert!(known.contains("CStr :: from_ptr"));
        let unknown = &bodies["future_writer_into"];
        assert!(unknown.contains("vec . resize (capacity , 0)"));
        assert!(!unknown.contains("CStr :: from_ptr"));
    }

    #[test]
    fn unknown_text_requires_an_explicit_borrow_contract() {
        assert_eq!(method("future_t", &native("aeron_future_text")), StringView::Unchecked);
        assert_eq!(
            field(
                &crate::CWrapper {
                    type_name: "future_t".into(),
                    ..Default::default()
                },
                "text"
            ),
            StringView::Unchecked
        );
        assert_eq!(method("aeron_t", &native("aeron_errmsg")), StringView::Unchecked);
        assert_eq!(method("aeron_t", &native("aeron_version_text")), StringView::Static);
        assert_eq!(
            method("aeron_publication_t", &native("aeron_publication_channel")),
            StringView::Borrowed
        );
        assert_eq!(
            field(
                &crate::CWrapper {
                    type_name: "aeron_archive_recording_descriptor_t".into(),
                    ..Default::default()
                },
                "original_channel"
            ),
            StringView::Borrowed
        );
        assert_eq!(
            field(
                &crate::CWrapper {
                    type_name: "aeron_archive_control_response_poller_t".into(),
                    ..Default::default()
                },
                "error_message"
            ),
            StringView::Unchecked
        );
    }

    #[test]
    fn generated_text_getters_only_copy_when_the_name_requests_ownership() {
        use quote::ToTokens;
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("bindings/archive.rs");
        let bindings = crate::parse_bindings_with_custom(&path, &[crate::CUSTOM_ARCHIVE_CODE]);
        // Unchecked text is unsafe, as a setter or close can free it. Text fixed for the handle's life stays safe
        for (native, name, safe, has_owned) in [
            ("aeron_archive_context_t", "get_control_response_channel", false, true),
            ("aeron_archive_recording_descriptor_t", "original_channel", true, false),
            ("aeron_publication_t", "channel", true, false),
            ("aeron_t", "errmsg", false, true),
        ] {
            let generated = crate::generate_rust_code(
                &bindings.wrappers[native],
                &bindings.wrappers,
                false,
                false,
                true,
                &bindings.handlers,
                &bindings.constants,
            );
            let file = syn::parse2::<syn::File>(generated).unwrap();
            let methods: Vec<_> = file
                .items
                .into_iter()
                .filter_map(|item| match item {
                    syn::Item::Impl(item) => Some(item.items),
                    _ => None,
                })
                .flatten()
                .filter_map(|item| match item {
                    syn::ImplItem::Fn(item) => Some(item),
                    _ => None,
                })
                .collect();
            let getter = methods.iter().find(|method| method.sig.ident == name).unwrap();
            assert_eq!(
                matches!(getter.sig.safety, syn::Safety::Default),
                safe,
                "{native}::{name}"
            );
            assert!(getter.sig.output.to_token_stream().to_string().ends_with("str"));
            let body = getter.block.to_token_stream().to_string();
            assert!(!body.contains("to_owned"), "{native}::{name}");
            assert!(!body.contains("String ::"), "{native}::{name}");
            if has_owned {
                let owned_name = format!("{name}_owned");
                let owned = methods.iter().find(|method| method.sig.ident == owned_name).unwrap();
                assert!(matches!(owned.sig.safety, syn::Safety::Default));
                assert!(owned.block.to_token_stream().to_string().contains("to_owned"));
            }
        }
    }

    #[test]
    fn immutable_record_text_does_not_need_an_unsafe_getter() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("bindings/media-driver.rs");
        let bindings = crate::parse_bindings(&path);
        for (record, name) in [("aeron_system_counter_t", "label"), ("addrinfo", "ai_canonname")] {
            let wrapper = &bindings.wrappers[record];
            assert_eq!(field(wrapper, name), StringView::Borrowed);
            let mut mutable = wrapper.clone();
            mutable.methods.push(native("aeron_future_update"));
            assert_eq!(field(&mutable, name), StringView::Unchecked);
        }
    }
}
