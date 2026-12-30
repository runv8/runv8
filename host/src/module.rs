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

/// The name V8 knows the task's module by, and `error.stack` shows. It has a space so that no
/// text given to `eval` or `new Function` can go by it: such text names itself with a
/// `sourceURL` comment, whose value holds no white space.
pub(crate) const RESOURCE_NAME: &str = "runv8 module";
pub(crate) const DYNAMIC_IMPORT: &str = "import() is not supported";
const STATIC_IMPORT: &str = "import is not supported";

/// Why a module did not load.
pub(crate) enum LoadFailure<'s> {
    /// Compiling, linking or evaluating it threw: the caller's `TryCatch` holds what.
    Thrown,
    /// Its evaluation threw this, which V8 keeps in the module.
    Rejected(v8::Local<'s, v8::Value>),
    /// The Host does not run such a module.
    Unsupported(&'static str),
    /// A failure that says nothing of the task's code.
    Internal,
}

type Loaded<'s> = (v8::Local<'s, v8::Module>, v8::Local<'s, v8::Function>);

pub(crate) fn compile<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    source: &[u8],
) -> Result<Loaded<'s>, (EngineError, LoadFailure<'s>)> {
    let internal = || (EngineError::InvalidModule, LoadFailure::Internal);
    let thrown = |error| {
        if dynamic_import_was_rejected() {
            dynamic_import()
        } else {
            (error, LoadFailure::Thrown)
        }
    };
    let source = std::str::from_utf8(source).map_err(|_| internal())?;
    let source_string = v8::String::new(scope, source).ok_or_else(internal)?;
    let resource_name = v8::String::new(scope, RESOURCE_NAME).ok_or_else(internal)?;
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
        .ok_or((EngineError::InvalidModule, LoadFailure::Thrown))?;

    if module.has_top_level_await() {
        return Err((
            EngineError::UnsupportedAsync,
            LoadFailure::Unsupported("top-level await is not supported"),
        ));
    }
    let static_import = || {
        (
            EngineError::UnsupportedImport,
            LoadFailure::Unsupported(STATIC_IMPORT),
        )
    };
    if module.get_module_requests().length() != 0 {
        return Err(static_import());
    }

    let instantiated = module
        .instantiate_module(scope, |_context, _specifier, _attributes, _referrer| None)
        .ok_or_else(|| thrown(EngineError::JsException))?;
    if !instantiated {
        return Err(static_import());
    }

    module
        .evaluate(scope)
        .ok_or_else(|| thrown(EngineError::JsException))?;
    if dynamic_import_was_rejected() {
        return Err(dynamic_import());
    }
    if module.get_status() != v8::ModuleStatus::Evaluated {
        let failure = if module.get_status() == v8::ModuleStatus::Errored {
            LoadFailure::Rejected(module.get_exception())
        } else {
            LoadFailure::Internal
        };
        return Err((EngineError::JsException, failure));
    }

    let namespace = module.get_module_namespace();
    let namespace = namespace.to_object(scope).ok_or_else(internal)?;
    let export_name = v8::String::new(scope, "handle").ok_or_else(internal)?;
    let handle = namespace
        .get(scope, export_name.into())
        .ok_or((EngineError::InvalidModule, LoadFailure::Thrown))?;
    let handle = v8::Local::<v8::Function>::try_from(handle).map_err(|_| {
        (
            EngineError::InvalidModule,
            LoadFailure::Unsupported("the module does not export a function named handle"),
        )
    })?;
    Ok((module, handle))
}

fn dynamic_import<'s>() -> (EngineError, LoadFailure<'s>) {
    (
        EngineError::UnsupportedImport,
        LoadFailure::Unsupported(DYNAMIC_IMPORT),
    )
}
