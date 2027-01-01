use super::source::Source;
use super::{function, throw_type_error};
use crate::diag_log::Emitter;

struct Group {
    name: &'static str,
    source: Source,
    exports: &'static [&'static str],
    enumerable: &'static [&'static str],
}

static EVENTS: Group = Group {
    name: "events",
    source: Source::new("runv8:events", include_str!("web_api/events.js")),
    exports: &[
        "DOMException",
        "QuotaExceededError",
        "Event",
        "EventTarget",
        "AbortController",
        "AbortSignal",
    ],
    enumerable: &[],
};
static ENCODING: Group = Group {
    name: "encoding",
    source: Source::new("runv8:encoding", include_str!("web_api/encoding.js")),
    exports: &["TextEncoder", "TextDecoder", "atob", "btoa"],
    enumerable: &["atob", "btoa"],
};
static URL: Group = Group {
    name: "url",
    source: Source::new("runv8:url", include_str!("web_api/url.js")),
    exports: &["URL", "URLSearchParams"],
    enumerable: &[],
};
static CRYPTO: Group = Group {
    name: "crypto",
    source: Source::new("runv8:crypto", include_str!("web_api/crypto.js")),
    exports: &["crypto", "Crypto", "CryptoKey", "SubtleCrypto"],
    enumerable: &[],
};
static STREAMS: Group = Group {
    name: "streams",
    source: Source::new("runv8:streams", include_str!("web_api/streams.js")),
    exports: &[
        "ReadableStream",
        "ReadableStreamDefaultReader",
        "ReadableStreamDefaultController",
    ],
    enumerable: &[],
};
static PUBLIC_GROUPS: &[&Group] = &[&EVENTS, &ENCODING, &URL, &CRYPTO, &STREAMS];

static URL_CODEC: Group = Group {
    name: "urlCodec",
    source: Source::new("runv8:urlCodec", include_str!("web_api/url_codec.js")),
    exports: &["encode", "decode"],
    enumerable: &[],
};
static URL_HOST: Group = Group {
    name: "urlHost",
    source: Source::new("runv8:urlHost", include_str!("web_api/url_host.js")),
    exports: &["parseHost"],
    enumerable: &[],
};
static URL_IDNA: Group = Group {
    name: "urlIdna",
    source: Source::new("runv8:urlIdna", include_str!("web_api/url_idna.js")),
    exports: &["toASCII"],
    enumerable: &[],
};
static URL_IDNA_DATA: Group = Group {
    name: "urlIdnaData",
    source: Source::new(
        "runv8:urlIdnaData",
        include_str!("web_api/url_idna_data.js"),
    ),
    exports: &[
        "mapping",
        "ccc",
        "mark",
        "bidi",
        "joining",
        "decompose",
        "compose",
    ],
    enumerable: &[],
};
static URL_PARAMS: Group = Group {
    name: "urlParams",
    source: Source::new("runv8:urlParams", include_str!("web_api/url_params.js")),
    exports: &["URLSearchParams", "linkedParams", "replaceQuery"],
    enumerable: &[],
};
static URL_PARSER: Group = Group {
    name: "urlParser",
    source: Source::new("runv8:urlParser", include_str!("web_api/url_parser.js")),
    exports: &[
        "parse",
        "update",
        "serialize",
        "origin",
        "pathText",
        "setQuery",
    ],
    enumerable: &[],
};
static PRIVATE_GROUPS: &[&Group] = &[
    &URL_CODEC,
    &URL_HOST,
    &URL_IDNA,
    &URL_IDNA_DATA,
    &URL_PARAMS,
    &URL_PARSER,
];

struct Diagnostics(Emitter);

/// Only the trusted bootstrap receives this callback. It keeps the kit and group state private.
pub(super) fn loader<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    diagnostics: Option<&Emitter>,
) -> Option<v8::Local<'s, v8::Function>> {
    if let Some(diagnostics) = diagnostics {
        scope.set_slot(Diagnostics(diagnostics.clone()));
    }
    let load = v8::Function::new(scope, load_callback)?;
    let react = v8::Function::new(scope, react_callback)?;
    let mark_handled = v8::Function::new(scope, mark_promise_handled_callback)?;
    let react_key = v8::String::new(scope, "react")?;
    let mark_handled_key = v8::String::new(scope, "markPromiseHandled")?;
    if !load.create_data_property(scope, react_key.into(), react.into())?
        || !load.create_data_property(scope, mark_handled_key.into(), mark_handled.into())?
    {
        return None;
    }
    Some(load)
}

fn react_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut result: v8::ReturnValue,
) {
    let (Ok(promise), Ok(fulfilled)) = (
        v8::Local::<v8::Promise>::try_from(args.get(0)),
        v8::Local::<v8::Function>::try_from(args.get(1)),
    ) else {
        throw_type_error(scope, "invalid internal Promise reaction");
        return;
    };
    // V8 performs the reaction directly. The exposed Promise may have a user-defined
    // constructor or then property by the time another iterator operation needs it.
    let next = if args.get(2).is_undefined() {
        promise.then(scope, fulfilled)
    } else if let Ok(rejected) = v8::Local::<v8::Function>::try_from(args.get(2)) {
        promise.then2(scope, fulfilled, rejected)
    } else {
        throw_type_error(scope, "invalid internal Promise rejection reaction");
        return;
    };
    if let Some(next) = next {
        result.set(next.into());
    }
}

fn mark_promise_handled_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _result: v8::ReturnValue,
) {
    if let Ok(promise) = v8::Local::<v8::Promise>::try_from(args.get(0)) {
        promise.mark_as_handled();
    } else {
        throw_type_error(scope, "invalid internal Promise");
    }
}

pub(super) fn install<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    resolve: v8::Local<'s, v8::Function>,
) -> Option<()> {
    let global = scope.get_current_context().global(scope);
    for group in PUBLIC_GROUPS {
        let name = v8::String::new(scope, group.name)?;
        // Callback data is never exposed. Both array indices are own data properties.
        let data = v8::Array::new_with_elements(scope, &[resolve.into(), name.into()]);
        for export in group.exports {
            // The bootstrap installs the readonly global attribute as an accessor.
            if *export == "crypto" {
                continue;
            }
            let key = v8::String::new(scope, export)?;
            let attributes = if group.enumerable.contains(export) {
                v8::PropertyAttribute::NONE
            } else {
                v8::PropertyAttribute::DONT_ENUM
            };
            // V8's native data property keeps its getter after a read. Leave writes to its
            // default setter, and never replace the global from the getter.
            let configuration = v8::AccessorConfiguration::new(get_callback)
                .data(data.into())
                .property_attribute(attributes);
            if !global.set_accessor_with_configuration(scope, key.into(), configuration)? {
                return None;
            }
        }
    }
    Some(())
}

fn get_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    key: v8::Local<'s, v8::Name>,
    args: v8::PropertyCallbackArguments<'s>,
    mut result: v8::ReturnValue,
) {
    if let Some(value) = get_export(scope, key, args.data()) {
        result.set(value);
    }
}

fn get_export<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    key: v8::Local<'s, v8::Name>,
    data: v8::Local<'s, v8::Value>,
) -> Option<v8::Local<'s, v8::Value>> {
    let data = v8::Local::<v8::Array>::try_from(data).ok()?;
    let resolve = v8::Local::<v8::Function>::try_from(data.get_index(scope, 0)?).ok()?;
    let group = data.get_index(scope, 1)?;
    let receiver = v8::undefined(scope).into();
    let exports =
        v8::Local::<v8::Object>::try_from(resolve.call(scope, receiver, &[group])?).ok()?;
    // load_callback has checked that this fixed name is an own data property.
    exports.get(scope, key.into())
}

fn load_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut result: v8::ReturnValue,
) {
    if let Some(exports) = load(scope, args.get(0), args.get(1)) {
        result.set(exports.into());
    }
}

fn load<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: v8::Local<'s, v8::Value>,
    kit: v8::Local<'s, v8::Value>,
) -> Option<v8::Local<'s, v8::Object>> {
    let name = v8::Local::<v8::String>::try_from(name).ok()?;
    let name = name.to_rust_string_lossy(scope);
    let Some(group) = PUBLIC_GROUPS
        .iter()
        .chain(PRIVATE_GROUPS)
        .find(|group| group.name == name)
    else {
        throw_type_error(scope, "unknown built-in Web API group");
        return None;
    };
    let diagnostics = scope.get_slot::<Diagnostics>().map(|value| value.0.clone());
    let script = group.source.compile(scope, diagnostics.as_ref())?;
    let Ok(factory) = v8::Local::<v8::Function>::try_from(script.run(scope)?) else {
        throw_type_error(scope, "invalid built-in Web API factory");
        return None;
    };
    let receiver = v8::undefined(scope).into();
    let value = factory.call(scope, receiver, &[kit])?;
    let kit = v8::Local::<v8::Object>::try_from(kit).ok()?;
    let Some(exports) = validate_exports(scope, group, value, kit)? else {
        throw_type_error(scope, "invalid built-in Web API exports");
        return None;
    };
    group.source.make_cache(scope, script);
    Some(exports)
}

/// An empty outer result means a V8 operation failed. Do not make any further V8 calls then.
fn validate_exports<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    group: &Group,
    value: v8::Local<'s, v8::Value>,
    kit: v8::Local<'s, v8::Object>,
) -> Option<Option<v8::Local<'s, v8::Object>>> {
    if value.is_proxy() {
        return Some(None);
    }
    let Ok(exports) = v8::Local::<v8::Object>::try_from(value) else {
        return Some(None);
    };
    if !exports.get_prototype(scope)?.is_null() {
        return Some(None);
    }
    let field = v8::String::new(scope, "value")?;
    for name in group.exports {
        let key = v8::String::new(scope, name)?;
        let descriptor = exports.get_own_property_descriptor(scope, key.into())?;
        let Ok(descriptor) = v8::Local::<v8::Object>::try_from(descriptor) else {
            return Some(None);
        };
        if !descriptor.has_own_property(scope, field.into())? {
            return Some(None);
        }
    }
    let is_frozen = v8::Local::<v8::Function>::try_from(function(scope, kit, "isFrozen")?).ok()?;
    let receiver = v8::undefined(scope).into();
    let frozen = is_frozen.call(scope, receiver, &[exports.into()])?;
    Some(frozen.is_true().then_some(exports))
}
