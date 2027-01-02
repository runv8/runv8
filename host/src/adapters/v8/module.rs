use std::cell::Cell;

use crate::EngineError;
use crate::adapters::logs::diag_log::Emitter;
use crate::adapters::workers;
use crate::driver::deadline::DeadlineToken;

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
    // Code of a call of `fetch` carries the call's record, whoever's turn runs it: the mark
    // goes there, so that it fails no other call. Code outside every call marks the run.
    let carried = scope.get_continuation_preserved_embedder_data();
    match v8::Local::<v8::Object>::try_from(carried) {
        Ok(record) => workers::set_imported(scope, record),
        Err(_) => DYNAMIC_IMPORT_REJECTED.with(|marker| marker.set(true)),
    }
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
    /// Its evaluation threw this, which V8 keeps in the module or its evaluation Promise.
    Rejected(v8::Local<'s, v8::Value>),
    /// The Host does not run such a module.
    Unsupported(&'static str),
    /// A failure that says nothing of the task's code.
    Internal,
}

/// What a loaded module is called by.
pub(crate) enum Entry<'s> {
    Handle(v8::Local<'s, v8::Function>),
    Fetch(workers::Fetcher<'s>),
}

type Loaded<'s> = (v8::Local<'s, v8::Module>, Entry<'s>);

const NO_ENTRY: &str =
    "the module exports neither a function named handle nor a default object with a fetch method";
const HANDLE_WITH_BINDINGS: &str = "the container mounts volumes at /bindings, which only a module \
     with export default { fetch } can read; this module exports handle";

/// Loads the module. `binds`: the container has bindings, which a module with `handle` cannot
/// read.
pub(crate) fn compile<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    source: &[u8],
    run: &DeadlineToken,
    binds: bool,
    diagnostics: Option<&Emitter>,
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

    let namespace = module.get_module_namespace();
    let namespace = namespace.to_object(scope).ok_or_else(internal)?;
    let export_name = v8::String::new(scope, "handle").ok_or_else(internal)?;
    let has_await = module.has_top_level_await();
    // A module without `handle` may use the Workers globals at its top level, so they are
    // defined before evaluation. Check for the export by name because its value may be
    // uninitialized.
    let adapter = if namespace.has(scope, export_name.into()) == Some(true) {
        if has_await {
            return Err((
                EngineError::UnsupportedAsync,
                LoadFailure::Unsupported("top-level await is not supported"),
            ));
        }
        if binds {
            return Err((
                EngineError::InvalidModule,
                LoadFailure::Unsupported(HANDLE_WITH_BINDINGS),
            ));
        }
        None
    } else {
        Some(workers::install(scope, diagnostics).ok_or_else(internal)?)
    };

    let evaluation = module.evaluate(scope);
    if has_await && run.is_stopped() {
        return Err((EngineError::DeadlineExceeded, LoadFailure::Internal));
    }
    let evaluation = evaluation.ok_or_else(|| thrown(EngineError::JsException))?;
    if dynamic_import_was_rejected() {
        return Err(dynamic_import());
    }
    if has_await {
        let promise = v8::Local::<v8::Promise>::try_from(evaluation)
            .map_err(|_| (EngineError::JsException, LoadFailure::Internal))?;
        // The Host reports a failure of evaluation through the load diagnostic.
        promise.mark_as_handled();
        workers::run_microtasks(scope, run).map_err(|error| (error, LoadFailure::Internal))?;
        if dynamic_import_was_rejected() {
            return Err(dynamic_import());
        }
        match promise.state() {
            v8::PromiseState::Fulfilled => {}
            v8::PromiseState::Rejected => {
                return Err((
                    EngineError::JsException,
                    LoadFailure::Rejected(promise.result(scope)),
                ));
            }
            v8::PromiseState::Pending => {
                return Err((
                    EngineError::UnsupportedAsync,
                    LoadFailure::Unsupported(
                        "top-level await is still pending after running microtasks",
                    ),
                ));
            }
        }
    }
    match module.get_status() {
        v8::ModuleStatus::Evaluated => {}
        v8::ModuleStatus::Errored => {
            return Err((
                EngineError::JsException,
                LoadFailure::Rejected(module.get_exception()),
            ));
        }
        _ => return Err((EngineError::JsException, LoadFailure::Internal)),
    }

    if let Some(adapter) = adapter {
        let fetcher = adapter
            .fetcher(scope, namespace)
            .ok_or_else(|| thrown(EngineError::InvalidModule))?
            .ok_or((
                EngineError::InvalidModule,
                LoadFailure::Unsupported(NO_ENTRY),
            ))?;
        // The module or its fetch getter may have queued more work.
        workers::run_microtasks(scope, run).map_err(|error| (error, LoadFailure::Internal))?;
        if dynamic_import_was_rejected() {
            return Err(dynamic_import());
        }
        return Ok((module, Entry::Fetch(fetcher)));
    }

    let handle = namespace
        .get(scope, export_name.into())
        .ok_or((EngineError::InvalidModule, LoadFailure::Thrown))?;
    let handle = v8::Local::<v8::Function>::try_from(handle).map_err(|_| {
        (
            EngineError::InvalidModule,
            LoadFailure::Unsupported("the module does not export a function named handle"),
        )
    })?;
    Ok((module, Entry::Handle(handle)))
}

fn dynamic_import<'s>() -> (EngineError, LoadFailure<'s>) {
    (
        EngineError::UnsupportedImport,
        LoadFailure::Unsupported(DYNAMIC_IMPORT),
    )
}
