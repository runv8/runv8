use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::adapters::logs::diag_log::Emitter;

/// One built-in script and the V8 code cache its isolates can share.
pub(super) struct Source {
    name: &'static str,
    text: &'static str,
    // Held only to read or change the state, never while V8 works.
    cache: Mutex<CodeCache>,
}

enum CodeCache {
    NotMade,
    // The first successful isolate is making the cache. If V8 gives none, no other tries.
    Making,
    Made(Arc<[u8]>),
    // V8 refused the cache. Subsequent isolates compile the source.
    Refused,
}

impl Source {
    pub(super) const fn new(name: &'static str, text: &'static str) -> Self {
        // V8 reads the source in place without copying it into each isolate's heap.
        assert!(text.is_ascii());
        Self {
            name,
            text,
            cache: Mutex::new(CodeCache::NotMade),
        }
    }

    fn cache(&self) -> MutexGuard<'_, CodeCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn compile<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        diagnostics: Option<&Emitter>,
    ) -> Option<v8::Local<'s, v8::Script>> {
        let text = v8::String::new_external_onebyte_static(scope, self.text.as_bytes())?;
        let name = v8::String::new(scope, self.name)?;
        let origin = v8::ScriptOrigin::new(
            scope,
            name.into(),
            0,
            0,
            false,
            0,
            None,
            false,
            false,
            false,
            None,
        );
        let made = match &*self.cache() {
            CodeCache::Made(bytes) => Some(Arc::clone(bytes)),
            _ => None,
        };
        let Some(bytes) = made else {
            return v8::Script::compile(scope, text, Some(&origin));
        };
        // V8 reads `bytes` in place. `compiler_source` is dropped before them.
        let mut compiler_source = v8::script_compiler::Source::new_with_cached_data(
            text,
            Some(&origin),
            v8::script_compiler::CachedData::new(&bytes),
        );
        let script = v8::script_compiler::compile(
            scope,
            &mut compiler_source,
            v8::script_compiler::CompileOptions::ConsumeCodeCache,
            v8::script_compiler::NoCacheReason::NoReason,
        );
        if compiler_source
            .get_cached_data()
            .is_some_and(|data| data.rejected())
        {
            // V8 has compiled the source without the cache. Only the isolate that drops it logs.
            let before = std::mem::replace(&mut *self.cache(), CodeCache::Refused);
            if matches!(before, CodeCache::Made(_))
                && let Some(diagnostics) = diagnostics
            {
                diagnostics.code_cache_refused(self.name);
            }
        }
        script
    }

    /// Called once a script has run successfully and its exports have been checked.
    pub(super) fn make_cache(
        &self,
        scope: &mut v8::PinScope<'_, '_>,
        script: v8::Local<v8::Script>,
    ) {
        {
            let mut cache = self.cache();
            if !matches!(*cache, CodeCache::NotMade) {
                return;
            }
            *cache = CodeCache::Making;
        }
        if let Some(made) = script.get_unbound_script(scope).create_code_cache() {
            let bytes = Arc::from(&made[..]);
            *self.cache() = CodeCache::Made(bytes);
        }
    }
}
