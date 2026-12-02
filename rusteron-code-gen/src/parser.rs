use crate::generator::{CBinding, CWrapper, Method, parse_custom_methods, parse_custom_resources};
use crate::{Arg, ArgProcessing, CHandler};
use itertools::Itertools;
use quote::ToTokens;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use syn::{Attribute, Item, ItemForeignMod, ItemStruct, ItemType, Lit, Meta, MetaNameValue};

/// bindgen maps C `va_list` to platform-specific opaque types (e.g.
/// `__va_list_tag` on Linux, `VaListTag` on some platforms).  These never
/// need a real Rust repr, so replace every occurrence with `*mut c_char`
/// so the generated handler wrappers compile everywhere.
fn normalise_va_list(c_type: &str) -> String {
    for needle in &["va_list", "__va_list_tag", "VaListTag", "__builtin_va_list"] {
        if c_type.contains(needle) {
            return "*mut ::std::os::raw::c_char".to_string();
        }
    }
    c_type.to_string()
}

pub fn parse_bindings(out: &PathBuf) -> CBinding {
    parse_bindings_with_custom(out, &[])
}

/// Parses bindings and per-crate custom code appended after `aeron_custom.rs`.
/// Skips generation of methods supplied by that custom code.
pub fn parse_bindings_with_custom(out: &PathBuf, extra_custom_code: &[&str]) -> CBinding {
    let file_content = fs::read_to_string(out.clone()).expect("Unable to read file");
    let syntax_tree = syn::parse_file(&file_content).expect("Unable to parse file");
    let mut wrappers = BTreeMap::new();
    let mut methods = Vec::new();
    let mut handlers = Vec::new();

    let items = syntax_tree.items;

    for item in &items {
        if let Item::Type(ty) = item {
            process_type(&mut wrappers, &mut handlers, ty);
        }
    }

    let handler_names = handlers
        .iter()
        .filter(|h| {
            !["aeron_udp_channel", "aeron_udp_transport"]
                .iter()
                .any(|&filter| h.type_name.starts_with(filter))
        })
        .map(|handler| handler.type_name.clone())
        .collect();

    for item in &items {
        if let Item::Struct(s) = item {
            process_struct(&mut wrappers, s, &handler_names);
        }
    }

    // a typedef of an opaque struct under another name, e.g.
    // `aeron_async_add_counter_t = aeron_client_registering_resource_stct`, is opaque too
    for item in &items {
        if let Item::Type(ty) = item
            && let Some(target) = struct_typedef_target(&ty.ty)
            && wrappers.get(&target).is_some_and(|w| w.opaque)
            && let Some(w) = wrappers.get_mut(&ty.ident.to_string())
        {
            w.opaque = true;
        }
    }

    for item in &items {
        if let Item::ForeignMod(fm) = item {
            process_c_method(&mut wrappers, &mut methods, fm, &handler_names);
        }
    }

    let mut bindings = CBinding {
        enums: items
            .iter()
            .filter_map(|item| match item {
                Item::Enum(item) => crate::native_enums::parse(item),
                _ => None,
            })
            .collect(),
        constants: items
            .iter()
            .filter_map(|item| match item {
                Item::Const(constant) => Some(Arg {
                    name: constant.ident.to_string(),
                    c_type: constant.ty.to_token_stream().to_string(),
                    processing: ArgProcessing::Default,
                }),
                _ => None,
            })
            .collect(),
        wrappers: wrappers
            .into_iter()
            .filter(|(_, wrapper)| {
                // media driver types, which do not follow the naming convention
                ![
                    "aeron_thread",
                    "aeron_command",
                    "aeron_executor",
                    "aeron_name_resolver",
                    "aeron_udp_channel_transport", // handlers unsupported
                    "aeron_udp_transport",         // handlers unsupported
                ]
                .iter()
                .any(|&filter| wrapper.type_name.starts_with(filter))
            })
            .collect(),
        methods,
        handlers: handlers
            .into_iter()
            .filter(|h| {
                !["aeron_udp_channel", "aeron_udp_transport"]
                    .iter()
                    .any(|&filter| h.type_name.starts_with(filter))
            })
            .collect(),
    };

    let mismatched_types = bindings
        .wrappers
        .iter()
        .filter(|(key, w)| key.as_str() != w.type_name)
        .map(|(a, b)| (a.clone(), b.clone()))
        .collect_vec();
    assert_eq!(Vec::<(String, CWrapper)>::new(), mismatched_types);

    let mut custom = parse_custom_methods(crate::CUSTOM_AERON_CODE);
    let mut resources = parse_custom_resources(crate::CUSTOM_AERON_CODE);
    for code in extra_custom_code {
        resources.extend(parse_custom_resources(code));
        for (class, methods) in parse_custom_methods(code) {
            custom.entry(class).or_default().extend(methods);
        }
    }
    let mut callback_aliases = BTreeSet::new();
    // Resolve aliases to a fixed point. Suppliers have no clientd and therefore
    // are absent from `handlers`, but still require an unsafe raw API.
    loop {
        let count = callback_aliases.len();
        for item in &items {
            if let Item::Type(alias) = item {
                fn is_callback(ty: &syn::Type, aliases: &BTreeSet<String>) -> bool {
                    match ty {
                        syn::Type::FnPtr(callback) => {
                            callback.unsafety.is_some()
                                && callback
                                    .abi
                                    .as_ref()
                                    .and_then(|abi| abi.name.as_ref())
                                    .is_some_and(|name| name.value().starts_with('C'))
                        }
                        syn::Type::Path(path) => path.path.segments.last().is_some_and(|segment| {
                            aliases.contains(&segment.ident.to_string())
                                || (segment.ident == "Option"
                                    && matches!(&segment.arguments, syn::PathArguments::AngleBracketed(args)
                                    if args.args.iter().any(|arg| matches!(arg,
                                        syn::GenericArgument::Type(ty) if is_callback(ty, aliases)))))
                        }),
                        _ => false,
                    }
                }
                if is_callback(&alias.ty, &callback_aliases) {
                    callback_aliases.insert(alias.ident.to_string());
                }
            }
        }
        if count == callback_aliases.len() {
            break;
        }
    }
    let callback_aliases = std::sync::Arc::new(callback_aliases);
    let native_types = std::sync::Arc::new(crate::NativeTypeMetadata::from_items(&items));
    for wrapper in bindings.wrappers.values_mut() {
        wrapper.custom_resource = resources.contains(&wrapper.type_name);
        wrapper.native_types = native_types.clone();
        wrapper.unsafe_callback_aliases = callback_aliases.clone();
        if let Some(methods) = custom.get(&wrapper.class_name) {
            wrapper.skipped_methods = methods.clone();
        }
    }

    bindings
}

fn process_c_method(
    wrappers: &mut BTreeMap<String, CWrapper>,
    methods: &mut Vec<Method>,
    fm: &ItemForeignMod,
    handler_names: &BTreeSet<String>,
) {
    // Extract functions inside extern "C" and extern "C-unwind" blocks
    if fm
        .abi
        .name
        .as_ref()
        .is_some_and(|abi| matches!(abi.value().as_str(), "C" | "C-unwind"))
    {
        for foreign_item in &fm.items {
            if let syn::ForeignItem::Fn(f) = foreign_item {
                let docs = get_doc_comments(&f.attrs);
                let fn_name = f.sig.ident.to_string();

                // aeronc.h has a deprecated typo alias:
                //   aeron_async_add_exclusive_exclusive_publication_get_registration_id
                // (note the doubled "exclusive"). It attaches to the same wrapper as the
                // canonical aeron_async_add_exclusive_publication_get_registration_id and
                // would either collide with it or emit a garbled method name. Upstream
                // marks it @deprecated, so drop it outright.
                if fn_name.contains("exclusive_exclusive") {
                    continue;
                }

                // Get function arguments and return type as Rust code
                let args = extract_function_arguments(&f.sig.inputs);
                let ret = extract_return_type(&f.sig.output);

                let option = if let Some(arg) = args
                    .iter()
                    .skip_while(|a| a.is_mut_pointer() && a.is_primitive())
                    .next()
                {
                    let ty = &arg.c_type;
                    let ty = ty.split(' ').last().map(|t| t.to_string()).unwrap();
                    if wrappers.contains_key(&ty) {
                        Some(ty)
                    } else {
                        find_closest_wrapper_from_method_name(wrappers, &fn_name)
                    }
                } else {
                    find_closest_wrapper_from_method_name(wrappers, &fn_name)
                };

                match option {
                    Some(key) => {
                        let wrapper = wrappers.get_mut(&key).unwrap();
                        wrapper.methods.push(Method {
                            fn_name: fn_name.clone(),
                            struct_method_name: fn_name
                                .replace(&wrapper.type_name[..wrapper.type_name.len() - 1], "")
                                .to_string(),
                            return_type: Arg {
                                name: "".to_string(),
                                c_type: ret.clone(),
                                processing: ArgProcessing::Default,
                            },
                            arguments: process_types(args.clone(), Some(handler_names)),
                            docs: docs.clone(),
                        });
                    }
                    None => methods.push(Method {
                        fn_name: fn_name.clone(),
                        struct_method_name: "".to_string(),
                        return_type: Arg {
                            name: "".to_string(),
                            c_type: ret.clone(),
                            processing: ArgProcessing::Default,
                        },
                        arguments: process_types(args.clone(), Some(handler_names)),
                        docs: docs.clone(),
                    }),
                }
            }
        }
    }
}

fn find_closest_wrapper_from_method_name(
    wrappers: &mut BTreeMap<String, CWrapper>,
    fn_name: &String,
) -> Option<String> {
    let type_names = get_possible_wrappers(&fn_name);

    let mut value = None;
    for ty in type_names {
        if wrappers.contains_key(&ty) {
            value = Some(ty);
            break;
        }
    }

    value
}

pub fn get_possible_wrappers(fn_name: &str) -> Vec<String> {
    // Try all possible wrapper names by splitting at underscores
    fn_name
        .char_indices()
        .filter(|(_, c)| *c == '_')
        .map(|(i, _)| format!("{}_t", &fn_name[..i]))
        .rev()
        .collect_vec()
}

fn process_type(wrappers: &mut BTreeMap<String, CWrapper>, handlers: &mut Vec<CHandler>, ty: &ItemType) {
    // Handle type definitions and get docs
    let docs = get_doc_comments(&ty.attrs);

    let type_name = ty.ident.to_string();
    let class_name = snake_to_pascal_case(&type_name);

    if is_struct_typedef(&ty.ty) {
        wrappers
            .entry(type_name.clone())
            .or_insert(CWrapper {
                class_name,
                native_type: ty.ty.to_token_stream().to_string(),
                without_name: type_name[..type_name.len() - 2].to_string(),
                type_name,
                ..Default::default()
            })
            .docs
            .extend(docs);
    } else {
        // Parse the function pointer type -> it is typically used for handlers/callbacks
        if let syn::Type::Path(type_path) = &*ty.ty {
            if let Some(segment) = type_path.path.segments.last() {
                if segment.ident.to_string() == "Option" {
                    if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                        if let Some(syn::GenericArgument::Type(syn::Type::FnPtr(bare_fn))) = args.args.first() {
                            let args: Vec<Arg> = bare_fn
                                .inputs
                                .iter()
                                .map(|arg| {
                                    let arg_name = match &arg.name {
                                        Some((ident, _)) => ident.to_string(),
                                        None => "".to_string(),
                                    };
                                    let arg_type = arg.ty.to_token_stream().to_string();
                                    (arg_name, arg_type)
                                })
                                .map(|(field_name, field_type)| Arg {
                                    name: field_name,
                                    c_type: normalise_va_list(&field_type),
                                    processing: ArgProcessing::Default,
                                })
                                .collect();
                            let string = bare_fn.output.to_token_stream().to_string();
                            let mut return_type = string.trim();

                            if return_type.starts_with("-> ") {
                                return_type = &return_type[3..];
                            }

                            if return_type.is_empty() {
                                return_type = "()";
                            }

                            if is_handler_typedef(&args) {
                                let value = CHandler {
                                    type_name: ty.ident.to_string(),
                                    args: process_types(args, None),
                                    return_type: Arg {
                                        name: "".to_string(),
                                        c_type: return_type.to_string(),
                                        processing: ArgProcessing::Default,
                                    },
                                    docs: docs.clone(),
                                    fn_mut_signature: Default::default(),
                                    closure_type_name: Default::default(),
                                };
                                handlers.push(value);
                            }
                        }
                    }
                }
            }
        }
    }
}

fn is_handler_typedef(args: &[Arg]) -> bool {
    args.iter().filter(|arg| arg.is_c_void()).count() == 1
        || args
            .first()
            .map(|arg| arg.is_c_void() && is_client_data_arg(&arg.name))
            .unwrap_or(false)
}

fn is_client_data_arg(name: &str) -> bool {
    name == "clientd"
        || name == "state"
        || name == "task_clientd"
        || name.ends_with("_clientd")
        || name.ends_with("_state")
}

fn is_struct_typedef(ty: &syn::Type) -> bool {
    struct_typedef_target(ty).is_some()
}

/// The wrapper type name (`_t`) of the struct a `type x_t = y_stct` typedef points at
fn struct_typedef_target(ty: &syn::Type) -> Option<String> {
    if let syn::Type::Path(type_path) = ty
        && let Some(segment) = type_path.path.segments.last()
    {
        let ident = segment.ident.to_string();
        return ident.strip_suffix("_stct").map(|base| format!("{base}_t"));
    }
    None
}

fn process_struct(wrappers: &mut BTreeMap<String, CWrapper>, s: &ItemStruct, handler_names: &BTreeSet<String>) {
    if !matches!(s.fields, syn::Fields::Named(_)) {
        return;
    }

    // Print the struct name and its doc comments
    let docs = get_doc_comments(&s.attrs);
    let type_name = s.ident.to_string().replace("_stct", "_t");
    let class_name = snake_to_pascal_case(&type_name);

    let fields: Vec<Arg> = s
        .fields
        .iter()
        .map(|f| {
            let field_name = f.ident.as_ref().unwrap().to_string();
            let field_type = f.ty.to_token_stream().to_string();
            (field_name, field_type)
        })
        .map(|(field_name, field_type)| Arg {
            name: field_name,
            c_type: field_type,
            processing: ArgProcessing::Default,
        })
        .collect();

    let w = wrappers.entry(type_name.to_string()).or_insert(CWrapper {
        native_type: s.ident.to_string(),
        class_name,
        without_name: type_name[..type_name.len() - 2].to_string(),
        type_name,
        ..Default::default()
    });
    w.docs.extend(docs);
    // bindgen's marker for a forward-declared struct
    w.opaque = fields.iter().any(|f| f.name == "_unused");
    w.fields = process_types(fields, Some(handler_names));
}

fn process_types(mut name_and_type: Vec<Arg>, handler_names: Option<&BTreeSet<String>>) -> Vec<Arg> {
    // now mark arguments which can be reduced
    for i in 1..name_and_type.len() {
        let param1 = &name_and_type[i - 1];
        let param2 = &name_and_type[i];

        let is_int = param2.c_type == "usize" || param2.c_type == "i32";
        // Length fields use varied names across Aeron headers; match the common ones so
        // (buffer, length) pairs merge into a slice rather than leaking two raw params.
        let length_field = matches!(param2.name.as_str(), "length" | "len" | "count" | "capacity")
            || param2.name.ends_with("_length")
            || param2.name.ends_with("_len")
            || param2.name.ends_with("_size");
        if param2.is_c_void()
            && !param1.is_mut_pointer()
            && param1.c_type.ends_with("_t")
            && handler_names
                .map(|handler_names| handler_names.contains(&param1.c_type))
                .unwrap_or(false)
        {
            // closures
            //         handler: aeron_on_available_counter_t,
            //         clientd: *mut ::std::os::raw::c_void,
            let processing = ArgProcessing::Handler(vec![param1.clone(), param2.clone()]);
            name_and_type[i - 1].processing = processing.clone();
            name_and_type[i].processing = processing.clone();
        } else if param1.is_c_string_any() && is_int && length_field {
            //     pub stripped_channel: *mut ::std::os::raw::c_char,
            //     pub stripped_channel_length: usize,
            // `*const` pairs become `&str` arguments; `*mut` pairs are C fill-buffers
            // (snprintf-style) and become `&mut [u8]` arguments / `&str` field reads.
            let processing = ArgProcessing::StringWithLength(vec![param1.clone(), param2.clone()]);
            name_and_type[i - 1].processing = processing.clone();
            name_and_type[i].processing = processing.clone();
        } else if param1.is_byte_array() && is_int && length_field {
            //         key_buffer: *const u8,
            //         key_buffer_length: usize,
            let processing = ArgProcessing::ByteArrayWithLength(vec![param1.clone(), param2.clone()]);
            name_and_type[i - 1].processing = processing.clone();
            name_and_type[i].processing = processing.clone();
        }

        //
    }

    name_and_type
}

// Helper function to extract doc comments
fn get_doc_comments(attrs: &[Attribute]) -> BTreeSet<String> {
    attrs
        .iter()
        .filter_map(|attr| {
            // Parse the attribute meta to check if it is a `Meta::NameValue`
            if let Meta::NameValue(MetaNameValue {
                path,
                value: syn::Expr::Lit(expr_lit),
                ..
            }) = &attr.meta
            {
                // Check if the path is "doc"
                if path.is_ident("doc") {
                    // Check if the literal is a string and return its value
                    if let Lit::Str(lit_str) = &expr_lit.lit {
                        return Some(lit_str.value().trim().to_string());
                    }
                }
            }
            None
        })
        .collect()
}

pub fn snake_to_pascal_case(mut snake: &str) -> String {
    if snake.ends_with("_t") {
        snake = &snake[..snake.len() - 2];
    }
    snake
        .split('_')
        .filter(|x| *x != "on") // Split the string by underscores
        .map(|word| {
            let mut chars = word.chars();
            // Capitalize the first letter and collect the rest of the letters
            match chars.next() {
                Some(c) => c.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

// Helper function to extract function arguments as Rust code
fn extract_function_arguments(inputs: &syn::punctuated::Punctuated<syn::FnArg, syn::token::Comma>) -> Vec<Arg> {
    inputs
        .iter()
        .map(|arg| match arg {
            syn::FnArg::Receiver(_) => "self".to_string(), // Handle self receiver
            syn::FnArg::Typed(pat_type) => pat_type.to_token_stream().to_string(), // Convert the pattern and type to Rust code
        })
        .map(|arg| {
            arg.splitn(2, ':')
                .map(|s| s.trim().to_string())
                .collect_tuple()
                .unwrap()
        })
        .map(|(name, ty)| Arg {
            name,
            c_type: ty,
            processing: ArgProcessing::Default,
        })
        .collect_vec()
}

// Helper function to extract return type as Rust code
fn extract_return_type(output: &syn::ReturnType) -> String {
    match output {
        syn::ReturnType::Default => "()".to_string(), // No return type, equivalent to ()
        syn::ReturnType::Type(_, ty) => ty.to_token_stream().to_string(), // Convert the type to Rust code
    }
}

#[cfg(test)]
mod tests {
    use crate::ArgProcessing;
    use crate::parser::parse_bindings;
    use std::path::PathBuf;

    fn running_under_valgrind() -> bool {
        std::env::var_os("RUSTERON_VALGRIND").is_some()
    }

    #[test]
    fn media_driver() {
        if running_under_valgrind() {
            return;
        }

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("bindings")
            .join("media-driver.rs");
        let bindings = parse_bindings(&path);
        assert_eq!(
            "AeronImageFragmentAssembler",
            bindings
                .wrappers
                .get("aeron_image_fragment_assembler_t")
                .unwrap()
                .class_name
        );
    }
    #[test]
    fn client() {
        if running_under_valgrind() {
            return;
        }

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("bindings")
            .join("client.rs");
        let bindings = parse_bindings(&path);
        assert_eq!(
            "AeronImageFragmentAssembler",
            bindings
                .wrappers
                .get("aeron_image_fragment_assembler_t")
                .unwrap()
                .class_name
        );
        assert!(bindings.handlers.len() > 1);
    }

    /// `(buffer, frame_length)` must merge into one slice.
    #[test]
    fn reserved_value_supplier_buffer_merges_with_frame_length() {
        if running_under_valgrind() {
            return;
        }

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("bindings")
            .join("client.rs");
        let bindings = parse_bindings(&path);
        let handler = bindings
            .handlers
            .iter()
            .find(|h| h.type_name == "aeron_reserved_value_supplier_t")
            .expect("reserved value supplier handler missing");
        let buffer = handler.args.iter().find(|a| a.name == "buffer").unwrap();
        assert!(
            matches!(buffer.processing, ArgProcessing::ByteArrayWithLength(_)),
            "buffer must merge with frame_length into a slice, got {:?}",
            buffer.processing
        );
    }

    /// `*mut c_char` fill-buffers must merge so the wrapper takes `&mut [u8]`.
    #[test]
    fn mut_string_fill_buffer_merges() {
        if running_under_valgrind() {
            return;
        }

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("bindings")
            .join("client.rs");
        let bindings = parse_bindings(&path);
        let reader = bindings.wrappers.get("aeron_counters_reader_t").unwrap();
        let method = reader
            .methods
            .iter()
            .find(|m| m.fn_name == "aeron_counters_reader_counter_label")
            .expect("counter_label method missing");
        let buffer = method.arguments.iter().find(|a| a.name == "buffer").unwrap();
        assert!(
            matches!(buffer.processing, ArgProcessing::StringWithLength(_)),
            "mut string buffer must merge with its length, got {:?}",
            buffer.processing
        );
    }

    /// An `int32_t` length merges into a slice too, so the generator must cast `len()` rather
    /// than assume `usize`
    #[test]
    fn i32_length_merges_into_byte_slice() {
        if running_under_valgrind() {
            return;
        }

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("bindings")
            .join("media-driver.rs");
        let bindings = parse_bindings(&path);
        let method = bindings
            .wrappers
            .values()
            .flat_map(|w| w.methods.iter())
            .find(|m| m.fn_name == "aeron_driver_termination_validator_default_allow")
            .expect("termination validator method missing");
        let length = method.arguments.iter().find(|a| a.name == "token_length").unwrap();
        assert_eq!(length.c_type, "i32");
        assert!(
            matches!(length.processing, ArgProcessing::ByteArrayWithLength(_)),
            "i32 length must merge with its buffer, got {:?}",
            length.processing
        );
    }
}
