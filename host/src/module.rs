use std::cell::Cell;

use crate::EngineError;

thread_local! {
    static DYNAMIC_IMPORT_REJECTED: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn reset_dynamic_import_marker() {
    DYNAMIC_IMPORT_REJECTED.with(|marker| marker.set(false));
}

pub(crate) fn dynamic_import_was_rejected() -> bool {
    DYNAMIC_IMPORT_REJECTED.with(Cell::get)
}

pub(crate) fn reject_dynamic_import<'s, 'i>(
    scope: &mut v8::PinScope<'s, 'i>,
    _host_defined_options: v8::Local<'s, v8::Data>,
    _resource_name: v8::Local<'s, v8::Value>,
    _specifier: v8::Local<'s, v8::String>,
    _import_attributes: v8::Local<'s, v8::FixedArray>,
) -> Option<v8::Local<'s, v8::Promise>> {
    DYNAMIC_IMPORT_REJECTED.with(|marker| marker.set(true));
    let resolver = v8::PromiseResolver::new(scope)?;
    let message = v8::String::new(scope, "module imports are unsupported")?;
    let exception = v8::Exception::error(scope, message);
    resolver.reject(scope, exception);
    Some(resolver.get_promise(scope))
}

pub(crate) fn compile<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    source: &[u8],
) -> Result<(v8::Local<'s, v8::Module>, v8::Local<'s, v8::Function>), EngineError> {
    let source = std::str::from_utf8(source).map_err(|_| EngineError::InvalidModule)?;
    let source_string = v8::String::new(scope, source).ok_or(EngineError::InvalidModule)?;
    let resource_name = v8::String::new(scope, "runv8:module").ok_or(EngineError::InvalidModule)?;
    let origin = v8::ScriptOrigin::new(
        scope,
        resource_name.into(),
        0,
        0,
        false,
        0,
        None,
        false,
        false,
        true,
        None,
    );
    let mut compiler_source = v8::script_compiler::Source::new(source_string, Some(&origin));
    let module = v8::script_compiler::compile_module(scope, &mut compiler_source)
        .ok_or(EngineError::InvalidModule)?;

    if module.has_top_level_await() {
        return Err(EngineError::UnsupportedAsync);
    }
    if module.get_module_requests().length() != 0 {
        return Err(EngineError::UnsupportedImport);
    }

    let instantiated = module
        .instantiate_module(scope, |_context, _specifier, _attributes, _referrer| None)
        .ok_or_else(|| {
            if dynamic_import_was_rejected() {
                EngineError::UnsupportedImport
            } else {
                EngineError::JsException
            }
        })?;
    if !instantiated {
        return Err(EngineError::UnsupportedImport);
    }

    module.evaluate(scope).ok_or_else(|| {
        if dynamic_import_was_rejected() {
            EngineError::UnsupportedImport
        } else {
            EngineError::JsException
        }
    })?;
    if dynamic_import_was_rejected() {
        return Err(EngineError::UnsupportedImport);
    }
    if module.get_status() != v8::ModuleStatus::Evaluated {
        return Err(EngineError::JsException);
    }

    let namespace = module.get_module_namespace();
    let namespace = namespace
        .to_object(scope)
        .ok_or(EngineError::InvalidModule)?;
    let export_name = v8::String::new(scope, "handle").ok_or(EngineError::InvalidModule)?;
    let handle = namespace
        .get(scope, export_name.into())
        .ok_or(EngineError::InvalidModule)?;
    let handle =
        v8::Local::<v8::Function>::try_from(handle).map_err(|_| EngineError::InvalidModule)?;
    Ok((module, handle))
}
