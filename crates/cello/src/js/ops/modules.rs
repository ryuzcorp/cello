// Modified by Ryuz Corp (Cello): loader external stubs from the union of main + sibling imports (upstream #304); node:process eager global (upstream #296); node:url lazy module (upstream #280).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! ES module resolution and compilation.
//!
//! A specifier is either a builtin, whose source this module holds, or an
//! import of another worker, which resolves through the loader. Most builtins
//! are lazy: a module compiles the first time something reads its global, so
//! a worker that never touches `node:zlib` never compiles it.
use super::*;
macro_rules! ensure_internals_function {
    ($scope:expr, $name:literal, $callback:expr) => {{
        let internals = internals($scope);
        let key = v8::String::new($scope, $name).unwrap();
        if internals
            .get($scope, key.into())
            .is_none_or(|value| value.is_undefined())
        {
            if let Some(function) = v8::Function::new($scope, $callback) {
                internals.set($scope, key.into(), function.into());
            }
        }
    }};
}

macro_rules! static_source {
    ($name:ident, $file:literal) => {
        static $name: v8::OneByteConst =
            v8::String::create_external_onebyte_const(include_bytes!(concat!("../shims/", $file)));
    };
}

static_source!(NODE_ASSERT_SOURCE, "node/node_assert.js");
static_source!(NODE_TIMERS_SOURCE, "node/node_timers.js");
static_source!(NODE_TEST_SOURCE, "node/node_test.js");
static_source!(NODE_UTIL_SOURCE, "node/node_util.js");
static_source!(NODE_EVENTS_SOURCE, "node/node_events.js");
static_source!(NODE_OS_SOURCE, "node/node_os.js");
static_source!(NODE_PATH_SOURCE, "node/node_path.js");
static_source!(NODE_BUFFER_SOURCE, "node/node_buffer.js");
static_source!(NODE_CRYPTO_SOURCE, "node/node_crypto.js");
static_source!(NODE_ASYNC_HOOKS_SOURCE, "node/node_async_hooks.js");
static_source!(
    NODE_DIAGNOSTICS_CHANNEL_SOURCE,
    "node/node_diagnostics_channel.js"
);
static_source!(NODE_STREAM_SOURCE, "node/node_stream.js");
static_source!(NODE_URL_SOURCE, "node/node_url.js");
static_source!(
    IDENTITY_TRANSFORM_STREAM_SOURCE,
    "web/identity_transform_stream.js"
);
static_source!(COMPRESSION_STREAMS_SOURCE, "web/compression_streams.js");
static_source!(BYTE_STREAMS_SOURCE, "web/byte_streams.js");
static_source!(SET_IMMEDIATE_SOURCE, "web/set_immediate.js");
static_source!(URL_PATTERN_SOURCE, "web/url_pattern.js");

/// Bounded process-wide V8 bytecode cache for ES modules (user Worker bundles
/// and internal shims). Keyed by `(sha256_head(origin), sha256_head(source))`
/// so identical bundle modules across cell isolates skip re-lexing and
/// re-parsing on every cold isolate build.
///
/// Bounded by BOTH entry count and total cached bytes so large multi-MB bundles
/// cannot balloon host RSS across deployments.
#[derive(Default)]
struct ModuleCodeCache {
    entries: std::collections::HashMap<(u64, u64), std::sync::Arc<Vec<u8>>>,
    order: std::collections::VecDeque<(u64, u64)>,
    total_bytes: usize,
}

const MODULE_CODE_CACHE_MAX_ENTRIES: usize = 512;
const MODULE_CODE_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;
/// Minimum source length before sharing an ASCII `Arc<str>` with V8 as an
/// external one-byte string instead of copying into the isolate's V8 heap.
const EXTERNAL_MODULE_MIN_BYTES: usize = 4096;

impl ModuleCodeCache {
    fn get(&self, key: &(u64, u64)) -> Option<std::sync::Arc<Vec<u8>>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: (u64, u64), bytes: std::sync::Arc<Vec<u8>>) {
        let len = bytes.len();
        // Never let a single oversized entry wipe the entire cache.
        if len > MODULE_CODE_CACHE_MAX_BYTES / 2 {
            return;
        }
        if let Some(prev) = self.entries.insert(key, bytes) {
            self.total_bytes = self.total_bytes.saturating_sub(prev.len());
        } else {
            self.order.push_back(key);
        }
        self.total_bytes = self.total_bytes.saturating_add(len);
        while self.entries.len() > MODULE_CODE_CACHE_MAX_ENTRIES
            || self.total_bytes > MODULE_CODE_CACHE_MAX_BYTES
        {
            let Some(evict) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&evict) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.len());
            }
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.entries.shrink_to_fit();
        self.order.clear();
        self.order.shrink_to_fit();
        self.total_bytes = 0;
    }
}

fn module_code_cache() -> &'static std::sync::Mutex<ModuleCodeCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<ModuleCodeCache>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Drop cached V8 module bytecode under node memory pressure. Cold isolates
/// will re-parse from source and repopulate the cache as needed.
pub(crate) fn clear_module_code_cache() {
    module_code_cache().lock().unwrap().clear();
}

unsafe extern "C" fn drop_arc_str_external_onebyte(ptr: *mut std::ffi::c_char, len: usize) {
    let slice = std::ptr::slice_from_raw_parts(ptr as *const u8, len);
    // SAFETY: `ptr` and `len` came from `Arc::<str>::into_raw`, whose thin
    // data pointer and byte length reconstruct the exact `*const str`.
    let raw_str = slice as *const str;
    unsafe {
        drop(Arc::from_raw(raw_str));
    }
}

/// Wrap an ASCII `Arc<str>` as a zero-copy V8 external one-byte string so
/// multi-MB bundles are shared across all isolates without copying source text
/// into every V8 heap. Falls back to `v8::String::new` for short or non-ASCII
/// sources.
fn v8_string_from_arc<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    src: &Arc<str>,
) -> Option<v8::Local<'s, v8::String>> {
    if src.len() >= EXTERNAL_MODULE_MIN_BYTES && src.len() <= (1 << 28) && src.is_ascii() {
        let cloned = Arc::clone(src);
        let len = cloned.len();
        let raw = Arc::into_raw(cloned) as *const u8 as *mut std::ffi::c_char;
        // SAFETY: `raw` points to `len` immutable ASCII bytes owned by the
        // leaked `Arc<str>` refcount. `v8::String::NewExternalOneByte` always
        // takes ownership of the `ExternalOneByteString` resource (deleting it
        // on failure as well as on GC), invoking `drop_arc_str_external_onebyte`
        // exactly once with `(raw, len)`.
        return unsafe {
            v8::String::new_external_onebyte_raw(scope, raw, len, drop_arc_str_external_onebyte)
        };
    }
    v8::String::new(scope, src)
}

fn module_cache_key(name: &str, src: &str) -> (u64, u64) {
    use sha2::{Digest as _, Sha256};
    let mut h = Sha256::new();
    h.update((name.len() as u64).to_le_bytes());
    h.update(name.as_bytes());
    h.update((src.len() as u64).to_le_bytes());
    h.update(src.as_bytes());
    let digest = h.finalize();
    let lo = u64::from_le_bytes(digest[0..8].try_into().unwrap());
    let hi = u64::from_le_bytes(digest[8..16].try_into().unwrap());
    (lo, hi)
}

pub(super) fn compile_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    let source = v8::String::new(scope, src)?;
    compile_module_with_source(scope, name, src, source)
}

pub(super) fn compile_module_arc<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &Arc<str>,
) -> Option<v8::Local<'s, v8::Module>> {
    let source = v8_string_from_arc(scope, src)?;
    compile_module_with_source(scope, name, src, source)
}

fn compile_module_with_source<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &str,
    source: v8::Local<'s, v8::String>,
) -> Option<v8::Local<'s, v8::Module>> {
    use v8::script_compiler::{CachedData, CompileOptions, NoCacheReason, Source};
    let name_v8 = v8::String::new(scope, name)?;
    let origin = v8::ScriptOrigin::new(
        scope,
        name_v8.into(),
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
    // Only cache non-trivial modules (> 512 bytes) so tiny dynamic wrapper
    // stubs don't thrash the cache.
    if src.len() < 512 {
        let mut s = Source::new(source, Some(&origin));
        return v8::script_compiler::compile_module(scope, &mut s);
    }
    let key = module_cache_key(name, src);
    let cached = module_code_cache().lock().unwrap().get(&key);
    if let Some(bytes) = cached {
        let data = CachedData::new(&bytes);
        let mut s = Source::new_with_cached_data(source, Some(&origin), data);
        let module = v8::script_compiler::compile_module2(
            scope,
            &mut s,
            CompileOptions::ConsumeCodeCache,
            NoCacheReason::NoReason,
        )?;
        if !s.get_cached_data().is_some_and(|d| d.rejected()) {
            return Some(module);
        }
        // Cache rejected (e.g. snapshot/V8 flag mismatch): overwrite below.
        if let Some(fresh) = module.get_unbound_module_script(scope).create_code_cache() {
            module_code_cache()
                .lock()
                .unwrap()
                .insert(key, std::sync::Arc::new(fresh.to_vec()));
        }
        return Some(module);
    }
    let mut s = Source::new(source, Some(&origin));
    let module = v8::script_compiler::compile_module2(
        scope,
        &mut s,
        CompileOptions::NoCompileOptions,
        NoCacheReason::NoReason,
    )?;
    if let Some(data) = module.get_unbound_module_script(scope).create_code_cache() {
        module_code_cache()
            .lock()
            .unwrap()
            .insert(key, std::sync::Arc::new(data.to_vec()));
    }
    Some(module)
}

/// Compile a bundle module with the identity workerd's selected module
/// registry gives it: the canonical `file:///bundle/...` URL under the new
/// registry, or the bare module name under the legacy one. The script origin
/// names stack frames and is the default module URL.
pub(super) fn compile_bundle_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &Arc<str>,
) -> Option<v8::Local<'s, v8::Module>> {
    let origin = modreg(scope).bundle_id(name);
    compile_module_arc(scope, &origin, src)
}

/// specifier -> pre-compiled module. Plain keys serve static resolution, and
/// `dyn:` keys serve dynamic resolution and cache full-surface builtins.
///
/// **An isolate slot, not a thread-local.** These are `Global<Module>`
/// handles into *one* isolate's heap. Under D1 several isolates are built and
/// entered from the same tokio worker, so a thread-local made them share one
/// table: `register_stubs` clearing it for a new isolate wiped a live one's
/// stubs, and `dynamic_namespace` could localise a handle belonging to a
/// different isolate — not a wrong answer but an invalid one. The registry
/// belongs to the isolate because its contents do.
/// How a bundle module is materialized. `require()` unwraps the default export
/// of synthetic modules, while an ESM bundle yields its namespace unless it
/// opts into `module.exports`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BundleModuleKind {
    EsModule,
    Text,
    Data,
    Json,
    CommonJs,
    Wasm,
}

impl BundleModuleKind {
    fn is_synthetic(self) -> bool {
        !matches!(self, Self::EsModule)
    }
}

#[derive(Clone)]
struct ModuleDefinition {
    source: Arc<str>,
    trusted: bool,
    kind: BundleModuleKind,
}

pub(super) struct ModuleRegistry {
    new_module_registry: bool,
    compat: Compat,
    export_commonjs_default_namespace: bool,
    require_returns_default_export: bool,
    no_top_level_await_in_require: bool,
    modules: Mutex<HashMap<String, v8::Global<v8::Module>>>,
    /// Canonical names for source modules. V8 passes only the referrer module
    /// to the static resolve callback, so the registry must retain the name
    /// that relative imports use as their base. Under the new registry this is
    /// the module's full URL (including any query or fragment); under the
    /// legacy registry it is the bare module name.
    source_names: Mutex<Vec<(v8::Global<v8::Module>, String)>>,
    /// The host-generated stubs: the only modules whose `cello:internals`
    /// import resolves. A user module that names the specifier is refused
    /// by [`resolve_external`], so the internals object stays out of reach
    /// of every bundle and every loaded worker.
    trusted: Mutex<Vec<v8::Global<v8::Module>>>,
    internals: Mutex<Option<v8::Global<v8::Module>>>,
    /// Bundle module sources keyed by canonical URL, so a specifier carrying a
    /// query or fragment can instantiate a distinct module under the new
    /// registry (the canonical module registered at load is the no-query
    /// instance).
    definitions: Mutex<HashMap<String, ModuleDefinition>>,
    /// Canonical id of the bundle's main module, for `import.meta.main`.
    main_id: Mutex<Option<String>>,
    /// Compiled Wasm module objects by module name, so every evaluation of a
    /// stub (including query/fragment variants) rehydrates a fresh
    /// `WebAssembly.Module` from the isolate's handle. Retaining the module
    /// here keeps it alive even after the process-wide compile cache evicts
    /// its bytes.
    wasm_modules: Mutex<HashMap<String, v8::Global<v8::WasmModuleObject>>>,
    /// Raw bytes for Worker Loader `data` modules keyed by canonical module id.
    data_entries: Mutex<HashMap<String, bytes::Bytes>>,
    /// Synthetic CommonJS modules and their bodies, keyed by V8 module handle.
    cjs_instances: Mutex<Vec<(v8::Global<v8::Module>, CjsInstance)>>,
    /// Bundle module kinds by canonical id (new registry) or name (legacy).
    module_kinds: Mutex<HashMap<String, BundleModuleKind>>,
    /// Cached mutable namespace copies for legacy `require()` when
    /// `require_returns_default_export` is on and a module has no default.
    mutable_exports: Mutex<Vec<(v8::Global<v8::Module>, v8::Global<v8::Object>)>>,
}

#[derive(Clone)]
struct CjsInstance {
    body: Arc<str>,
    url: String,
    exports: v8::Global<v8::Object>,
    module: v8::Global<v8::Object>,
}

impl Default for ModuleRegistry {
    fn default() -> Self {
        Self::new(Compat::default())
    }
}

impl ModuleRegistry {
    pub(super) fn new(compat: Compat) -> Self {
        Self {
            new_module_registry: compat.new_module_registry_enabled(),
            compat,
            export_commonjs_default_namespace: compat.export_commonjs_default_namespace,
            require_returns_default_export: compat.require_returns_default_export,
            no_top_level_await_in_require: compat.no_top_level_await_in_require,
            modules: Mutex::new(HashMap::new()),
            source_names: Mutex::new(Vec::new()),
            trusted: Mutex::new(Vec::new()),
            internals: Mutex::new(None),
            definitions: Mutex::new(HashMap::new()),
            main_id: Mutex::new(None),
            wasm_modules: Mutex::new(HashMap::new()),
            data_entries: Mutex::new(HashMap::new()),
            cjs_instances: Mutex::new(Vec::new()),
            module_kinds: Mutex::new(HashMap::new()),
            mutable_exports: Mutex::new(Vec::new()),
        }
    }

    /// The external specifier workerd's specifier handling maps `spec` to
    /// before registry lookup, regardless of whether the builtin bundle
    /// actually exposes that module. Bare Node builtins and the retired
    /// `sys` aliases map only under `nodejs_compat_v2`.
    fn mapped_external(&self, spec: &str) -> Option<String> {
        if spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER {
            return external_specifier(spec);
        }
        if spec == "sys" || spec == "node:sys" {
            return self
                .compat
                .nodejs_compat_v2
                .then(|| "node:util".to_string());
        }
        let external = external_specifier(spec)?;
        if spec.starts_with("node:") {
            return Some(external);
        }
        self.compat.nodejs_compat_v2.then_some(external)
    }

    /// External builtin resolution gated by Node compatibility. Cloudflare
    /// modules and the Python host stay available without nodejs_compat, while
    /// node:* and bare Node builtins become ordinary bundle URLs.
    fn external_specifier(&self, spec: &str) -> Option<String> {
        let external = self.mapped_external(spec)?;
        if external.starts_with("cloudflare:") || external == PYTHON_HOST_SPECIFIER {
            return Some(external);
        }
        let canonical = if external.starts_with("node:") {
            external.clone()
        } else {
            format!("node:{external}")
        };
        self.compat
            .node_module_allowed(&canonical)
            .then_some(external)
    }

    /// Workerd's `checkNodeSpecifier` canonicalizes a bare Node builtin to its
    /// `node:` URL before bundle lookup, so a bundle module literally named
    /// `node:util` shadows the builtin for both `import "util"` and
    /// `import "node:util"`.
    fn canonical_builtin_url(external: &str) -> String {
        if external.starts_with("node:")
            || external.starts_with("cloudflare:")
            || external == PYTHON_HOST_SPECIFIER
        {
            external.to_string()
        } else {
            format!("node:{external}")
        }
    }

    /// Look up a legacy bundle module's kind under a single lock; the first
    /// miss must not re-lock `module_kinds` inside `or_else`, which would
    /// deadlock when the target was registered with a leading `./`.
    fn legacy_module_kind(&self, target: &str) -> Option<BundleModuleKind> {
        let kinds = self.module_kinds.lock().unwrap();
        kinds
            .get(target)
            .or_else(|| kinds.get(&format!("./{target}")))
            .copied()
    }

    /// The canonical id workerd's registry assigns a bundle module name.
    fn bundle_id(&self, name: &str) -> String {
        if self.new_module_registry {
            bundle_module_url(name)
        } else {
            name.to_string()
        }
    }

    fn set_main_id(&self, name: &str) {
        *self.main_id.lock().unwrap() = Some(self.bundle_id(name));
    }

    fn module_kind_for_url(&self, url: &str) -> Option<BundleModuleKind> {
        if self.new_module_registry {
            self.module_kinds
                .lock()
                .unwrap()
                .get(&strip_url_query_and_fragment(url))
                .copied()
        } else {
            self.module_kinds.lock().unwrap().get(url).copied()
        }
    }

    fn is_main_id(&self, href: &str) -> bool {
        let Some(main) = self.main_id.lock().unwrap().clone() else {
            return false;
        };
        if main == href {
            return true;
        }
        strip_url_query_and_fragment(href) == main
    }

    /// Register `module` under every spec in `specs`. `trusted` admits it to
    /// `cello:internals`, and is the only way in: every host-generated stub
    /// registers here, and a user module never passes `true`.
    fn register(
        &self,
        scope: &mut v8::PinScope,
        specs: impl IntoIterator<Item = String>,
        module: v8::Local<v8::Module>,
        trusted: bool,
        source_name: Option<&str>,
    ) {
        let global = v8::Global::new(scope, module);
        if trusted {
            self.trusted.lock().unwrap().push(global.clone());
        }
        if let Some(source_name) = source_name {
            self.source_names
                .lock()
                .unwrap()
                .push((global.clone(), source_name.to_string()));
        }
        let mut modules = self.modules.lock().unwrap();
        for spec in specs {
            modules.insert(spec, global.clone());
        }
    }

    fn source_name(
        &self,
        scope: &mut v8::PinScope,
        module: v8::Local<v8::Module>,
    ) -> Option<String> {
        self.source_names
            .lock()
            .unwrap()
            .iter()
            .find(|(registered, _)| v8::Local::new(scope, registered) == module)
            .map(|(_, name)| name.clone())
    }

    fn trusts(&self, scope: &mut v8::PinScope, module: v8::Local<v8::Module>) -> bool {
        self.trusted
            .lock()
            .unwrap()
            .iter()
            .any(|trusted| v8::Local::new(scope, trusted) == module)
    }
}

/// The specifier the stubs import the internals object from. It is not a
/// builtin: `is_external` does not know it, so a dynamic import() of it
/// rejects, and a static import from a user module fails to link.
const INTERNALS_SPECIFIER: &str = "cello:internals";

/// The host module of the Python Worker bundle that `cello deploy` builds.
/// Its one export condemns the calling isolate; see `op_isolate_condemn`.
const PYTHON_HOST_SPECIFIER: &str = "cello:python";

/// One synthetic module per isolate whose default export is the internals
/// object, built the first time a stub links.
fn internals_module<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Module> {
    let registry = modreg(scope);
    let cached = registry
        .internals
        .lock()
        .unwrap()
        .as_ref()
        .map(|module| v8::Local::new(scope, module));
    if let Some(module) = cached {
        return module;
    }
    let name = v8::String::new(scope, INTERNALS_SPECIFIER).unwrap();
    let default = v8::String::new(scope, "default").unwrap();
    let module =
        v8::Module::create_synthetic_module(scope, name, &[default], internals_evaluation_steps);
    *registry.internals.lock().unwrap() = Some(v8::Global::new(scope, module));
    module
}

/// V8 15.8 aborts the process if a synthetic module's evaluation steps
/// return anything other than a Promise. The steps run synchronously, so
/// success is an already-resolved Promise.
fn synthetic_module_success<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Option<v8::Local<'s, v8::Value>> {
    let resolver = v8::PromiseResolver::new(scope)?;
    resolver.resolve(scope, v8::undefined(scope).into())?;
    Some(resolver.get_promise(scope).into())
}

fn internals_evaluation_steps<'s>(
    context: v8::Local<'s, v8::Context>,
    module: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Value>> {
    v8::callback_scope!(unsafe scope, context);
    let internals = internals(scope);
    let default = v8::String::new(scope, "default").unwrap();
    module.set_synthetic_module_export(scope, default, internals.into())?;
    synthetic_module_success(scope)
}

/// Compile a host-generated stub that imports `cello:internals` and register
/// it under `spec` as a trusted referrer.
fn register_internal_stub(scope: &mut v8::PinScope, spec: &str, source: &str) {
    let Some(module) = compile_module(scope, spec, source) else {
        tracing::warn!(%spec, "module stub failed to compile");
        return;
    };
    modreg(scope).register(scope, [spec.to_string()], module, true, None);
}

fn modreg(scope: &mut v8::PinScope) -> Arc<ModuleRegistry> {
    scope
        .get_slot::<Arc<ModuleRegistry>>()
        .cloned()
        .expect("isolate has no module registry")
}

/// Is `spec` an external builtin (`node:*`, `cloudflare:*`, `cello:python`,
/// or a bare node builtin)? esbuild bundles every npm dep inline and leaves
/// only builtins external, so a remaining bare specifier is a node builtin.
fn is_node_external_spec(spec: &str) -> bool {
    spec.starts_with("node:")
        || (!spec.starts_with("cloudflare:") && spec != PYTHON_HOST_SPECIFIER && is_external(spec))
}

/// Whether a scanned external specifier should get a stub under this compat
/// setting. Non-Node externals are always stubbed; Node ones follow the same
/// availability gate as resolution. Bare Node names are only registered when
/// `nodejs_compat_v2` maps them.
fn node_stub_allowed(compat: &Compat, spec: &str) -> bool {
    if !is_node_external_spec(spec) {
        return true;
    }
    let prefixed = spec.starts_with("node:");
    if !prefixed && !compat.nodejs_compat_v2 {
        return false;
    }
    let canonical = if prefixed {
        spec.to_string()
    } else {
        format!("node:{spec}")
    };
    compat.node_module_allowed(&canonical)
}

fn is_external(spec: &str) -> bool {
    if spec.starts_with("node:") || spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER
    {
        return true;
    }
    // bare builtin, or a builtin submodule like `stream/promises`
    BARE_NODE_BUILTINS.contains(&spec)
        || BARE_NODE_BUILTINS.contains(&spec.split('/').next().unwrap_or(""))
}

/// The canonical external specifier for a bundle import, if it names a
/// builtin. Workerd ignores a builtin specifier's search and fragment
/// (`IGNORE_SEARCH | IGNORE_FRAGMENTS`) and maps Node's deprecated `sys` and
/// `node:sys` aliases to `node:util`. Its `checkNodeSpecifier` only matches
/// exact bare names, so a query or fragment on a bare builtin (or on the
/// retired `node:sys` alias) is a bundle URL, not a builtin.
fn external_specifier(spec: &str) -> Option<String> {
    if spec == "sys" || spec == "node:sys" {
        return Some("node:util".to_string());
    }
    if spec.starts_with("node:") || spec.starts_with("cloudflare:") {
        let base = spec.split(['?', '#']).next().unwrap_or(spec);
        if base == "node:sys" {
            return None;
        }
        return Some(base.to_string());
    }
    if spec.contains(['?', '#']) {
        return None;
    }
    is_external(spec).then(|| spec.to_string())
}

/// The import statement, and the brace group inside its clause.
///
/// `Regex::new` compiles the pattern to a program and builds the matcher
/// scaffolding around it, so it is far more expensive than the scan itself on
/// a small bundle. Both patterns were function locals, so an isolate paid that
/// cost once for the main module and once more for each sibling module of a
/// Worker Loader bundle — on every isolate build.
static IMPORT_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    // A minifier can join `import` to `{` or `*`, but a default binding must
    // keep whitespace. Preserve that token boundary so an identifier that
    // starts with `import` cannot look like an import statement.
    regex::Regex::new(r#"\bimport(\s+[^;]*?|\s*[{*][^;]*?)\s*from\s*["']([^"']+)["']"#).unwrap()
});
static IMPORT_BRACES_RE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\{([^}]*)\}").unwrap());

/// External specifier -> the bindings a bundle pulls from it.
pub(super) type ExternalImports =
    std::collections::BTreeMap<String, std::collections::BTreeSet<String>>;

/// Whether `name` may appear as an export name in a host-generated stub:
/// an ASCII identifier. Scanned names come from a regex over raw source
/// (comments included), so anything else — `leak=__cello//` picked out of
/// a comment-shaped import, a string literal, punctuation — is attacker
/// text, not a binding, and must never reach generated source as code.
/// (Builtin surfaces are ASCII-only, so no legitimate import is dropped.)
fn is_valid_export_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    if !matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'$' | b'_')) {
        return false;
    }
    bytes.all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'$' | b'_'))
}

/// Scan a bundle for its external (`cloudflare:*` / `node:*`) imports and the
/// named/default bindings pulled from each. V8 static-links these, so a stub
/// must provide exactly these names; namespace imports (`* as x`) need none.
pub(super) fn scan_external_imports(src: &str) -> ExternalImports {
    let mut map = ExternalImports::default();
    for cap in IMPORT_RE.captures_iter(src) {
        let Some(spec) = external_specifier(&cap[2]) else {
            continue;
        };
        let clause = cap[1].trim();
        let set = map.entry(spec).or_default();
        if let Some(b) = IMPORT_BRACES_RE.captures(clause) {
            for part in b[1].split(',') {
                let name = part.split_whitespace().next().unwrap_or("");
                // The regex also matches inside comments and strings, so a
                // non-identifier here is attacker text, not a binding: drop
                // it rather than splicing it into generated source.
                if is_valid_export_name(name) {
                    set.insert(name.to_string());
                }
            }
        }
        let head = clause
            .split(['{', '*'])
            .next()
            .unwrap_or("")
            .trim()
            .trim_end_matches(',')
            .trim();
        if !head.is_empty() {
            set.insert("default".into());
        } // default import
          // `import * as x` consumes the whole namespace; the stub must then
          // export the module's full surface, not just the scanned names.
        if clause.contains('*') {
            set.insert("*".into());
        }
    }
    map
}

/// A stub ES module for `spec`. `cloudflare:workers` binds the real DO base
/// class from the harness; every other builtin routes to a pass-through proxy
/// so evaluation never crashes on an unsupported node/cf API.
/// A module Cells really implements in JS. Its source is injected into the
/// generated stub module, and `register_stubs` only builds stubs for
/// specifiers a bundle actually imports — so an isolate that never imports it
/// pays nothing at load. `global` is the internals property the source
/// defines and doubles as the redefinition guard when a bundle imports
/// several aliases.
struct LazyModule {
    specs: &'static [&'static str],
    global: &'static str,
    source: &'static v8::OneByteConst,
}

const LAZY_MODULES: &[LazyModule] = &[
    LazyModule {
        specs: &["assert", "node:assert"],
        global: "__assertModule",
        source: &NODE_ASSERT_SOURCE,
    },
    LazyModule {
        specs: &["assert/strict", "node:assert/strict"],
        global: "__assertStrictModule",
        source: &NODE_ASSERT_SOURCE,
    },
    LazyModule {
        specs: &["timers/promises", "node:timers/promises"],
        global: "__timersPromises",
        source: &NODE_TIMERS_SOURCE,
    },
    LazyModule {
        specs: &["test", "node:test", "node:test/reporters"],
        global: "__nodeTest",
        source: &NODE_TEST_SOURCE,
    },
    LazyModule {
        specs: &["util", "node:util"],
        global: "__utilModule",
        source: &NODE_UTIL_SOURCE,
    },
    // Same source, different namespace: node:util/types has the type
    // predicates as its named exports. The shared source defines both
    // globals, so either entry's guard covers the other.
    LazyModule {
        specs: &["util/types", "node:util/types"],
        global: "__utilTypesModule",
        source: &NODE_UTIL_SOURCE,
    },
    LazyModule {
        specs: &["events", "node:events"],
        global: "__eventsModule",
        source: &NODE_EVENTS_SOURCE,
    },
    LazyModule {
        specs: &["os", "node:os"],
        global: "__osModule",
        source: &NODE_OS_SOURCE,
    },
    LazyModule {
        specs: &["path", "node:path", "path/posix", "node:path/posix"],
        global: "__pathModule",
        source: &NODE_PATH_SOURCE,
    },
    // Same source; either entry's guard covers the other.
    LazyModule {
        specs: &["path/win32", "node:path/win32"],
        global: "__pathWin32Module",
        source: &NODE_PATH_SOURCE,
    },
    // Shares its source with the `Buffer` LAZY_GLOBALS entry; the script
    // is self-guarded, so whichever seam runs first wins and the other
    // reuses the same classes.
    LazyModule {
        specs: &["buffer", "node:buffer"],
        global: "__buffer",
        source: &NODE_BUFFER_SOURCE,
    },
    LazyModule {
        specs: &["crypto", "node:crypto"],
        global: "__cryptoModule",
        source: &NODE_CRYPTO_SOURCE,
    },
    LazyModule {
        specs: &["async_hooks", "node:async_hooks"],
        global: "__asyncHooksModule",
        source: &NODE_ASYNC_HOOKS_SOURCE,
    },
    LazyModule {
        specs: &["diagnostics_channel", "node:diagnostics_channel"],
        global: "__diagnosticsChannelModule",
        source: &NODE_DIAGNOSTICS_CHANNEL_SOURCE,
    },
    // One source defines the whole stream family; whichever entry runs
    // first, its guard covers the others.
    LazyModule {
        specs: &["stream", "node:stream"],
        global: "__streamModule",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["url", "node:url"],
        global: "__urlModule",
        source: &NODE_URL_SOURCE,
    },
    LazyModule {
        specs: &["stream/promises", "node:stream/promises"],
        global: "__streamPromises",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/web", "node:stream/web"],
        global: "__streamWeb",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/consumers", "node:stream/consumers"],
        global: "__streamConsumers",
        source: &NODE_STREAM_SOURCE,
    },
];

/// A global whose definition only compiles when something reads the name.
/// One script may define several names; touching any of them installs them
/// all. A bundle that names none pays only the `SetLazyDataProperty` calls
/// at boot, so this is where a new global belongs unless the prelude has to
/// see it.
struct LazyGlobal {
    names: &'static [&'static str],
    source: &'static v8::OneByteConst,
}

const LAZY_GLOBALS: &[LazyGlobal] = &[
    LazyGlobal {
        names: &["IdentityTransformStream", "FixedLengthStream"],
        source: &IDENTITY_TRANSFORM_STREAM_SOURCE,
    },
    LazyGlobal {
        names: &["CompressionStream", "DecompressionStream"],
        source: &COMPRESSION_STREAMS_SOURCE,
    },
    LazyGlobal {
        names: &[
            "ReadableByteStreamController",
            "ReadableStreamBYOBReader",
            "ReadableStreamBYOBRequest",
        ],
        source: &BYTE_STREAMS_SOURCE,
    },
    LazyGlobal {
        names: &["Buffer"],
        source: &NODE_BUFFER_SOURCE,
    },
    LazyGlobal {
        names: &["setImmediate", "clearImmediate"],
        source: &SET_IMMEDIATE_SOURCE,
    },
    LazyGlobal {
        names: &["URLPattern"],
        source: &URL_PATTERN_SOURCE,
    },
];

/// Runs once per group, the first time one of its names is read. V8 then
/// replaces the accessor with the returned value, so the script never
/// compiles twice.
fn lazy_global_getter(
    scope: &mut v8::PinScope,
    name: v8::Local<v8::Name>,
    args: v8::PropertyCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let index = args.data().integer_value(scope).unwrap();
    let group = &LAZY_GLOBALS[index as usize];
    let code = v8_strings::source(scope, group.source);
    let arguments = internal_arguments(scope);
    let exports =
        super::bootstrap::run_internal_script_lazy_cached(scope, group.names[0], code, &arguments)
            .unwrap();
    let exports: v8::Local<v8::Object> = exports.try_into().unwrap();
    // The group's other names are still lazy; define them now or reading one
    // would compile the same script again. Not this one — V8 asserts the
    // property is still an accessor when the getter returns.
    let global = scope.get_current_context().global(scope);
    for other in group.names {
        let key = v8::String::new(scope, other).unwrap();
        if name.strict_equals(key.into()) {
            continue;
        }
        let value = exports.get(scope, key.into()).unwrap();
        global.create_data_property(scope, key.into(), value);
    }
    rv.set(exports.get(scope, name.into()).unwrap());
}

pub(super) fn install_lazy_globals(scope: &mut v8::PinScope, compat: Compat) -> Result<()> {
    let global = scope.get_current_context().global(scope);
    for (i, group) in LAZY_GLOBALS.iter().enumerate() {
        // Workerd exposes these Node globals only under nodejs_compat_v2.
        let node_global = group
            .names
            .iter()
            .any(|name| matches!(*name, "Buffer" | "setImmediate" | "clearImmediate"));
        if node_global && !compat.nodejs_compat_v2 {
            continue;
        }
        let data = v8::Integer::new(scope, i as i32);
        for name in group.names {
            let key = v8::String::new(scope, name).unwrap();
            global.set_lazy_data_property_with_data(
                scope,
                key.into(),
                lazy_global_getter,
                data.into(),
                v8::PropertyAttribute::NONE,
                v8::SideEffectType::HasSideEffect,
                v8::SideEffectType::HasSideEffect,
            );
        }
    }
    Ok(())
}

/// Globals already installed by the src/js/harness for partially supported
/// builtins. These cost every isolate, so new modules belong in
/// `LAZY_MODULES` instead.
fn eager_module_global(spec: &str) -> Option<&'static str> {
    Some(match spec {
        "fs" | "node:fs" => "__fs",
        "fs/promises" | "node:fs/promises" => "__fsPromises",
        "zlib" | "node:zlib" => "__zlibModule",
        // The global process object itself, not a copy: `node:process`
        // default-imports to `globalThis.process`, and a named `env`
        // import reads the same live object (upstream #296).
        "process" | "node:process" => "__processGlobal",
        "cloudflare:email" => "__cfEmail",
        "cloudflare:ai" => "__cfAi",
        _ => return None,
    })
}

/// Materialize an imported builtin from its external source before its small
/// ES module wrapper links. The old wrapper concatenated the full setup text,
/// which turned a shared static source back into one owned string per isolate.
fn install_lazy_module(scope: &mut v8::PinScope, spec: &str) -> Option<&'static LazyModule> {
    let module = LAZY_MODULES
        .iter()
        .find(|module| module.specs.contains(&spec))?;
    if internal_value(scope, module.global).is_some() {
        return Some(module);
    }
    let code = v8_strings::source(scope, module.source);
    let arguments = internal_arguments(scope);
    super::bootstrap::run_internal_script_lazy_cached(scope, module.global, code, &arguments)
        .ok()?;
    Some(module)
}

fn stub_source(spec: &str, names: &std::collections::BTreeSet<String>) -> String {
    let normalized = external_specifier(spec).unwrap_or_else(|| spec.to_string());
    let spec = normalized.as_str();
    let cf = spec == "cloudflare:workers";
    let cf_sockets = spec == "cloudflare:sockets";
    // `cloudflare:workflows` is real, not a pass-through proxy: its one
    // export is `NonRetryableError`, and a proxy standing in for an Error
    // subclass would make `throw new NonRetryableError(...)` throw a value
    // the retry policy cannot recognize — the step would retry, silently.
    let cf_workflows = spec == "cloudflare:workflows";
    let python_host = spec == PYTHON_HOST_SPECIFIER;
    let lazy = LAZY_MODULES.iter().find(|m| m.specs.contains(&spec));
    let eager = eager_module_global(spec);
    let base = if cf {
        "__cello.__cf".to_string()
    } else if cf_sockets {
        "__cello.__cfSockets".to_string()
    } else if cf_workflows {
        "__cello.__cfWorkflows".to_string()
    } else if python_host {
        "__cello.__pythonHost".to_string()
    } else if let Some(m) = lazy {
        format!("__cello.{}", m.global)
    } else if let Some(global) = eager {
        format!("__cello.{global}")
    } else {
        // Unsupported: a path-carrying stub whose property walks stay
        // inert but whose calls throw, so first use fails loudly with the
        // specifier in the message instead of silently passing through.
        format!(
            "__cello.__nodeStubFor({})",
            serde_json::to_string(spec).unwrap()
        )
    };
    let mut out = internals_import();
    // Never splice a scanned name into source as code: even a validated
    // identifier is emitted through a JSON-quoted member read and a quoted
    // export name, the same safe form `full_surface_source` uses. A hostile
    // name that reached this set anyway links as inert data (or fails to
    // link) instead of aliasing the internals object.
    let mut index = 0usize;
    for n in names {
        if n == "*" {
            continue; // namespace imports take the full-surface path
        } else if n == "default" {
            out.push_str(&format!("export default {base};\n"));
        } else {
            let quoted = serde_json::to_string(n).unwrap();
            out.push_str(&format!(
                "const __e{index} = {base}[{quoted}]; export {{ __e{index} as {quoted} }};\n"
            ));
            index += 1;
        }
    }
    out
}

/// The first line of every host-generated stub.
fn internals_import() -> String {
    format!("import __cello from {INTERNALS_SPECIFIER:?};\n")
}

/// Compile one stub module per external specifier into the isolate's module
/// registry. Run before
/// instantiating a real bundle; `resolve_external` then serves them.
pub(super) fn register_stubs(scope: &mut v8::PinScope, config: &WorkerConfig) {
    let registry = modreg(scope);
    registry.modules.lock().unwrap().clear();
    registry.trusted.lock().unwrap().clear();
    registry.definitions.lock().unwrap().clear();
    registry.source_names.lock().unwrap().clear();
    registry.wasm_modules.lock().unwrap().clear();
    registry.data_entries.lock().unwrap().clear();
    registry.cjs_instances.lock().unwrap().clear();
    registry.module_kinds.lock().unwrap().clear();
    registry.mutable_exports.lock().unwrap().clear();
    for (spec, names) in &config.main_imports {
        if !node_stub_allowed(&config.compat, spec) {
            continue;
        }
        install_lazy_module(scope, spec);
        // `import * as x` binds the whole namespace, so the stub's exports
        // must be the module's full surface — probed from the backing
        // object, like dynamic import() — not just the scanned names.
        let s = if names.contains("*") {
            full_surface_source(scope, spec, names).unwrap_or_else(|| stub_source(spec, names))
        } else {
            stub_source(spec, names)
        };
        register_internal_stub(scope, spec, &s);
    }
    // Sibling runtime modules: Wrangler Text and Worker Loader explicit
    // cjs/text/data/json kinds.
    for (spec, source) in &config.modules {
        match source {
            StoredModuleSource::Text(content) => {
                let source: Arc<str> = Arc::from(format!(
                    "export default {};",
                    serde_json::to_string(content.as_ref()).unwrap()
                ));
                register_sibling_module(scope, spec, &source, false, BundleModuleKind::Text);
            }
            StoredModuleSource::Data(bytes) => {
                let id = modreg(scope).bundle_id(spec);
                modreg(scope)
                    .data_entries
                    .lock()
                    .unwrap()
                    .insert(id.clone(), bytes.clone());
                ensure_internals_function!(scope, "__dataModuleFor", op_data_module_for);
                let quoted = serde_json::to_string(&id).unwrap();
                let mut source = internals_import();
                source.push_str(&format!(
                    "export default __cello.__dataModuleFor({quoted});"
                ));
                let source: Arc<str> = Arc::from(source);
                register_sibling_module(scope, spec, &source, true, BundleModuleKind::Data);
            }
            StoredModuleSource::Json(serialized) => {
                ensure_internals_function!(scope, "__jsonModule", op_json_module);
                let quoted = serde_json::to_string(serialized.as_ref()).unwrap();
                let mut source = internals_import();
                source.push_str(&format!("export default __cello.__jsonModule({quoted});"));
                let source: Arc<str> = Arc::from(source);
                register_sibling_module(scope, spec, &source, true, BundleModuleKind::Json);
            }
            StoredModuleSource::CommonJs(body) => {
                let id = modreg(scope).bundle_id(spec);
                let Some(module) = create_cjs_module(scope, Arc::clone(body), &id) else {
                    tracing::warn!(%spec, "commonjs module failed to create");
                    continue;
                };
                register_named_module(
                    scope,
                    spec,
                    module,
                    Arc::clone(body),
                    true,
                    BundleModuleKind::CommonJs,
                );
            }
            StoredModuleSource::EsModule(_) | StoredModuleSource::Wasm(_) => {}
        }
    }
    tracing::debug!(
        mods = modreg(scope).modules.lock().unwrap().len(),
        "registered import stubs + text modules"
    );
}

/// Compile `source` and insert it into the isolate's module registry under
/// its canonical bundle id (legacy: both `name` and `./name`), so sibling
/// imports resolve to one module.
fn register_sibling_module(
    scope: &mut v8::PinScope,
    name: &str,
    source: &Arc<str>,
    trusted: bool,
    kind: BundleModuleKind,
) {
    let Some(m) = compile_bundle_module(scope, name, source) else {
        tracing::warn!(%name, "sibling module failed to compile");
        return;
    };
    register_named_module(scope, name, m, Arc::clone(source), trusted, kind);
}

fn register_named_module(
    scope: &mut v8::PinScope,
    name: &str,
    module: v8::Local<v8::Module>,
    source: Arc<str>,
    trusted: bool,
    kind: BundleModuleKind,
) {
    let registry = modreg(scope);
    if registry.new_module_registry {
        let id = registry.bundle_id(name);
        registry.definitions.lock().unwrap().insert(
            id.clone(),
            ModuleDefinition {
                source,
                trusted,
                kind,
            },
        );
        registry
            .module_kinds
            .lock()
            .unwrap()
            .insert(id.clone(), kind);
        // The canonical URL is the static id; the `dyn:` key lets import()
        // serve the same instance without treating it as a narrow builtin stub.
        let specs = [id.clone(), format!("dyn:{id}")];
        registry.register(scope, specs, module, trusted, Some(&id));
        return;
    }
    // The dynamic key makes the same module available to import() without
    // making a narrow static builtin stub look like a full namespace.
    let specs = [name.to_string(), format!("./{name}")]
        .into_iter()
        .flat_map(|spec| [format!("dyn:{spec}"), spec]);
    registry.register(scope, specs, module, trusted, Some(name));
    registry
        .module_kinds
        .lock()
        .unwrap()
        .insert(name.to_string(), kind);
}

/// A compiled module's identity: the wire bytes plus the source URL it
/// carries. The same bytes loaded by workers with different
/// wasm_source_url_support settings (or under different module names) must
/// not share a cached `CompiledWasmModule`, because V8 keeps the source URL
/// in that module and uses it to name stack frames.
type CompiledWasmKey = ([u8; 32], Option<String>);

/// Compiled-wasm modules shared process-wide: the first isolate to see a blob
/// compiles it and caches the `CompiledWasmModule`; every later isolate (each
/// pool thread, each DO cell activation) rehydrates that without recompiling,
/// as workerd does via `FromCompiledModule`. Bounded LRU: deployed modules
/// are fixed at startup (a redeploy restarts the process), but the Worker
/// Loader can stream in distinct wasm blobs at runtime, so modules that
/// evicted dynamic workers leave behind age out instead of accumulating
/// for the life of the daemon.
#[derive(Default)]
struct CompiledWasmCache {
    entries: HashMap<CompiledWasmKey, (v8::CompiledWasmModule, u64)>,
    tick: u64,
}

const MAX_COMPILED_WASM_MODULES: usize = 32;

static COMPILED_WASM: LazyLock<Mutex<CompiledWasmCache>> = LazyLock::new(Default::default);

impl CompiledWasmCache {
    fn get(&mut self, key: &CompiledWasmKey) -> Option<&v8::CompiledWasmModule> {
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(key).map(|(module, used)| {
            *used = tick;
            &*module
        })
    }

    fn insert(&mut self, key: CompiledWasmKey, module: v8::CompiledWasmModule) {
        if self.entries.len() >= MAX_COMPILED_WASM_MODULES {
            let lru = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(key, _)| key.clone());
            if let Some(lru) = lru {
                self.entries.remove(&lru);
            }
        }
        self.tick += 1;
        self.entries.insert(key, (module, self.tick));
    }
}

static BUNDLE_BASE_URL: LazyLock<url::Url> =
    LazyLock::new(|| url::Url::parse("file:///bundle/").expect("bundle base URL is valid"));

/// The source URL workerd's new module registry assigns to a bundle module:
/// the module name resolved relative to `file:///bundle/`, with path
/// normalization and percent-encoding (query and fragment dropped, matching
/// workerd's `processModuleName`). Leading slashes cannot escape the bundle.
fn bundle_module_url(name: &str) -> String {
    // WHATWG URL parsing trims leading/trailing C0 controls and spaces.
    let name = name.trim_matches(|c: char| c <= ' ');
    let mut url = BUNDLE_BASE_URL
        .join(name)
        .unwrap_or_else(|_| (*BUNDLE_BASE_URL).clone());
    url.set_query(None);
    url.set_fragment(None);
    // Workerd accepts an absolute non-file module URL as its own identity;
    // only file: URLs are forced under the bundle base.
    if url.scheme() != "file" {
        return url.into();
    }
    if !url.path().starts_with("/bundle/") {
        let path = url.path().trim_start_matches('/');
        url = BUNDLE_BASE_URL
            .join(path)
            .unwrap_or_else(|_| (*BUNDLE_BASE_URL).clone());
        url.set_query(None);
        url.set_fragment(None);
    }
    url.into()
}

/// Workerd's `processModuleName` rejects reserved protocols and empty or
/// host-carrying `file:` module names before a module is registered.
pub(super) fn validate_bundle_module_name(name: &str) -> Result<(), String> {
    let trimmed = name.trim_matches(|c: char| c <= ' ');
    let url = BUNDLE_BASE_URL
        .join(trimmed)
        .map_err(|_| format!("Invalid module name: {name}"))?;
    match url.scheme() {
        "cloudflare" => Err(
            "The cloudflare: protocol is reserved and cannot be used in module bundles".to_string(),
        ),
        "workerd" => Err(
            "The workerd: protocol is reserved and cannot be used in module bundles".to_string(),
        ),
        "data" => Err("The data: protocol cannot be used in module bundles".to_string()),
        "file" => {
            if url.host_str().is_some_and(|host| !host.is_empty()) {
                return Err(format!("Invalid module name: {name}"));
            }
            let path = url.path();
            if path == "/bundle/" {
                return Err("Invalid empty module name".to_string());
            }
            if path.starts_with("/bundle/") {
                return Ok(());
            }
            let stripped = path.trim_start_matches('/');
            if stripped.is_empty() {
                return Err("Invalid empty module name".to_string());
            }
            let resolved = BUNDLE_BASE_URL
                .join(stripped)
                .map_err(|_| format!("Invalid module name: {name}"))?;
            if resolved.path().starts_with("/bundle/") && resolved.path() != "/bundle/" {
                Ok(())
            } else {
                Err(format!("Invalid module name: {name}"))
            }
        }
        _ => Ok(()),
    }
}

/// Compile a module whose stack frames must name `source_url`. V8's
/// synchronous embedder compile has no source-URL option in 15.2; the
/// streaming/async compilation API does (`SetUrl`), and its resolution
/// callback is posted to the isolate's foreground task queue. Pumping that
/// queue here preserves synchronous module registration while V8 runs the
/// compile on its platform worker pool.
fn compile_wasm_with_url<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
    source_url: &str,
) -> Result<v8::Global<v8::WasmModuleObject>, String> {
    type Outcome = Result<v8::Global<v8::WasmModuleObject>, v8::Global<v8::Value>>;
    let mut compilation = v8::WasmModuleCompilation::new();
    compilation.set_url(source_url);
    compilation.on_bytes_received(bytes);
    let outcome: std::rc::Rc<std::cell::RefCell<Option<Outcome>>> =
        std::rc::Rc::new(std::cell::RefCell::new(None));
    let slot = std::rc::Rc::clone(&outcome);
    compilation.finish(scope, None, move |isolate, result| {
        let recorded = match result {
            Ok(module) => Ok(v8::Global::new(isolate, module)),
            Err(error) => Err(v8::Global::new(isolate, error)),
        };
        *slot.borrow_mut() = Some(recorded);
    });
    let platform = v8::V8::get_current_platform();
    while outcome.borrow().is_none() {
        v8::Platform::pump_message_loop(&platform, scope, true);
    }
    let recorded = outcome
        .borrow_mut()
        .take()
        .expect("wasm compilation result");
    match recorded {
        Ok(module) => Ok(module),
        Err(error) => {
            let message = v8::Local::new(scope, &error).to_rust_string_lossy(scope);
            // V8's async compilation API uses its own embedder name in the
            // CompileError prefix; the sync WasmModuleObject::Compile() path
            // uses the public API name, which is what workerd surfaces.
            let normalized = match message.split_once(": WasmModuleCompilation: ") {
                Some((name, rest)) => {
                    format!("{name}: WasmModuleObject::Compile(): {rest}")
                }
                None => message,
            };
            Err(normalized)
        }
    }
}

/// Compile wasm bytes behind a TryCatch (so invalid bytes cannot leave a
/// pending exception dangling over the rest of the load) and record the
/// compiled module in the shared cache for later isolates. The compile runs
/// outside the cache lock; only the insert takes it.
fn compile_wasm<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
    key: CompiledWasmKey,
    cache: &Mutex<CompiledWasmCache>,
) -> Result<v8::Local<'s, v8::WasmModuleObject>, String> {
    let module = match key.1.as_deref() {
        Some(source_url) => compile_wasm_with_url(scope, bytes, source_url)?,
        None => {
            let tc = std::pin::pin!(v8::TryCatch::new(scope));
            let tcs = &mut tc.init();
            match v8::WasmModuleObject::compile(tcs, bytes) {
                Some(module) => v8::Global::new(tcs, module),
                None => return Err(exc!(tcs)),
            }
        }
    };
    let module = v8::Local::new(scope, &module);
    cache
        .lock()
        .unwrap()
        .insert(key, module.get_compiled_module());
    Ok(module)
}

/// Fresh `ArrayBuffer` for a `data` module evaluation. The bytes live in the
/// isolate registry keyed by the module's canonical id; each evaluation gets
/// its own copy/backing store, matching workerd's `newDataModuleHandler`.
fn op_data_module_for(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).to_rust_string_lossy(scope);
    let bytes = modreg(scope).data_entries.lock().unwrap().get(&id).cloned();
    let Some(bytes) = bytes else {
        return;
    };
    let store = match super::host_backing_store(scope, bytes.to_vec()) {
        Ok(store) => store,
        Err(refusal) => {
            let exception = super::host_store_error(scope, &refusal);
            scope.throw_exception(exception);
            return;
        }
    };
    let buffer = v8::ArrayBuffer::with_backing_store(scope, &store);
    rv.set(buffer.into());
}

/// Parse a `json` module's serialized text with V8's own JSON parser, so the
/// default export is unaffected by a worker's `JSON.parse`.
fn op_json_module(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let payload = args.get(0).to_rust_string_lossy(scope);
    let Some(text) = v8::String::new(scope, &payload) else {
        return;
    };
    if let Some(value) = v8::json::parse(scope, text) {
        rv.set(value);
    }
}

#[derive(Debug)]
enum CjsRequireError {
    Pending,
    Error(String),
    TypeError(String),
}

fn cjs_module_metadata(
    url: &str,
    id: &str,
    new_registry: bool,
) -> (String, String, String, String) {
    if new_registry {
        if let Ok(parsed) = url::Url::parse(url) {
            let filename = parsed.path().to_string();
            let dirname = match filename.rfind('/') {
                Some(0) => "/".to_string(),
                Some(index) => filename[..index].to_string(),
                None => filename.clone(),
            };
            return (filename, dirname, url.to_string(), url.to_string());
        }
        let filename = url::Url::parse(id)
            .map(|parsed| parsed.path().to_string())
            .unwrap_or_else(|_| id.to_string());
        let dirname = match filename.rfind('/') {
            Some(0) => "/".to_string(),
            Some(index) => filename[..index].to_string(),
            None => filename.clone(),
        };
        return (filename, dirname, id.to_string(), url.to_string());
    }
    let normalized = id.trim_start_matches('/');
    let normalized = normalized.strip_prefix("./").unwrap_or(normalized);
    let filename = format!("/{normalized}");
    let dirname = match filename.rfind('/') {
        Some(0) => "/".to_string(),
        Some(index) => filename[..index].to_string(),
        None => "/".to_string(),
    };
    (filename.clone(), dirname, filename, id.to_string())
}

fn resolve_legacy_require_target(referrer: &str, spec: &str) -> Option<String> {
    if spec.starts_with("node:") || spec.starts_with("cloudflare:") || spec.starts_with("workerd:")
    {
        return Some(spec.to_string());
    }
    let mut segments: Vec<&str> = referrer
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    segments.pop();
    for part in spec.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                segments.pop()?;
            }
            _ => segments.push(part),
        }
    }
    let target = segments.join("/");
    (!target.is_empty()).then_some(target)
}

fn cjs_exports_for_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    module: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Value>> {
    let module_global = {
        let registry = modreg(scope);
        let instances = registry.cjs_instances.lock().unwrap();
        instances.iter().find_map(|(registered, instance)| {
            (v8::Local::new(scope, registered) == module).then(|| instance.module.clone())
        })
    }?;
    let module_object = v8::Local::new(scope, &module_global);
    let key = v8::String::new(scope, "exports")?;
    module_object.get(scope, key.into())
}

fn evaluate_required_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    module: v8::Local<'s, v8::Module>,
    id: &str,
    kind: Option<BundleModuleKind>,
    external: bool,
    new_registry: bool,
) -> Result<v8::Local<'s, v8::Value>, CjsRequireError> {
    let status = module.get_status();
    if status == v8::ModuleStatus::Errored {
        let exception = module.get_exception();
        scope.throw_exception(exception);
        return Err(CjsRequireError::Pending);
    }
    if matches!(
        status,
        v8::ModuleStatus::Evaluating | v8::ModuleStatus::Instantiating
    ) {
        // CJS circular dependencies observe the partially built
        // `module.exports`; workerd returns the current exports object while
        // the synthetic module is evaluating.
        if let Some(exports) = cjs_exports_for_module(scope, module) {
            return Ok(exports);
        }
        return Err(CjsRequireError::Error(format!(
            "Circular dependency when resolving module: {id}"
        )));
    }
    if new_registry {
        // The new registry always rejects top-level await in require(),
        // independent of the legacy noTopLevelAwaitInRequire flag.
        if status == v8::ModuleStatus::Evaluated {
            if module.is_graph_async() {
                return Err(CjsRequireError::Error(format!(
                    "Top-level await is not supported in this context for module: {id}"
                )));
            }
            let namespace = module.get_module_namespace();
            return require_unwrap(scope, module, namespace, kind, external, true);
        }
        if status == v8::ModuleStatus::Uninstantiated {
            match module.instantiate_module(scope, resolve_external) {
                Some(true) => {}
                _ => return Err(CjsRequireError::Pending),
            }
        }
        if module.is_graph_async() {
            return Err(CjsRequireError::Error(format!(
                "Top-level await is not supported in this context for module: {id}"
            )));
        }
        let Some(value) = module.evaluate(scope) else {
            return Err(CjsRequireError::Pending);
        };
        let Ok(promise) = value.try_cast::<v8::Promise>() else {
            let namespace = module.get_module_namespace();
            return require_unwrap(scope, module, namespace, kind, external, true);
        };
        return match promise.state() {
            v8::PromiseState::Fulfilled => {
                let namespace = module.get_module_namespace();
                require_unwrap(scope, module, namespace, kind, external, true)
            }
            v8::PromiseState::Rejected => {
                let exception = promise.result(scope);
                scope.throw_exception(exception);
                Err(CjsRequireError::Pending)
            }
            v8::PromiseState::Pending => Err(CjsRequireError::Error(format!(
                "Top-level await is not supported in this context for module: {id}"
            ))),
        };
    }
    // Legacy registry.
    let no_tla = modreg(scope).no_top_level_await_in_require;
    if status == v8::ModuleStatus::Evaluated {
        if no_tla && module.is_graph_async() {
            return Err(CjsRequireError::Error(
                "Top-level await in module is not permitted at this time.".to_string(),
            ));
        }
        let namespace = module.get_module_namespace();
        return require_unwrap(scope, module, namespace, kind, external, false);
    }
    if status == v8::ModuleStatus::Uninstantiated {
        match module.instantiate_module(scope, resolve_external) {
            Some(true) => {}
            _ => return Err(CjsRequireError::Pending),
        }
    }
    let Some(value) = module.evaluate(scope) else {
        return Err(CjsRequireError::Pending);
    };
    let Ok(promise) = value.try_cast::<v8::Promise>() else {
        let namespace = module.get_module_namespace();
        return require_unwrap(scope, module, namespace, kind, external, false);
    };
    match promise.state() {
        v8::PromiseState::Fulfilled => {
            if no_tla && module.is_graph_async() {
                return Err(CjsRequireError::Error(
                    "Top-level await in module is not permitted at this time.".to_string(),
                ));
            }
            let namespace = module.get_module_namespace();
            require_unwrap(scope, module, namespace, kind, external, false)
        }
        v8::PromiseState::Rejected => {
            let exception = promise.result(scope);
            scope.throw_exception(exception);
            Err(CjsRequireError::Pending)
        }
        v8::PromiseState::Pending => {
            if no_tla && module.is_graph_async() {
                Err(CjsRequireError::Error(
                    "Top-level await in module is not permitted at this time.".to_string(),
                ))
            } else {
                Err(CjsRequireError::Error(
                    "Top-level await in module is unsettled.".to_string(),
                ))
            }
        }
    }
}

fn namespace_has(scope: &mut v8::PinScope, object: v8::Local<v8::Object>, name: &str) -> bool {
    let key = v8::String::new(scope, name).unwrap();
    object.has(scope, key.into()).unwrap_or(false)
}

fn namespace_get<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<v8::Object>,
    name: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let key = v8::String::new(scope, name).unwrap();
    object.get(scope, key.into())
}

fn mutable_namespace_copy<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    module: v8::Local<'s, v8::Module>,
    namespace: v8::Local<'s, v8::Object>,
) -> Result<v8::Local<'s, v8::Value>, CjsRequireError> {
    {
        let registry = modreg(scope);
        let cached = registry
            .mutable_exports
            .lock()
            .unwrap()
            .iter()
            .find(|(registered, _)| v8::Local::new(scope, registered) == module)
            .map(|(_, value)| v8::Local::new(scope, value));
        if let Some(cached) = cached {
            return Ok(cached.into());
        }
    }
    let copy = v8::Object::new(scope);
    let _ = copy.set_prototype(scope, v8::null(scope).into());
    if let Some(names) = namespace.get_own_property_names(scope, Default::default()) {
        for index in 0..names.length() {
            let Some(key) = names.get_index(scope, index) else {
                continue;
            };
            if let Some(value) = namespace.get(scope, key) {
                let _ = copy.set(scope, key, value);
            }
        }
    }
    let registry = modreg(scope);
    registry
        .mutable_exports
        .lock()
        .unwrap()
        .push((v8::Global::new(scope, module), v8::Global::new(scope, copy)));
    Ok(copy.into())
}

fn require_unwrap<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    module: v8::Local<'s, v8::Module>,
    namespace: v8::Local<'s, v8::Value>,
    kind: Option<BundleModuleKind>,
    external: bool,
    new_registry: bool,
) -> Result<v8::Local<'s, v8::Value>, CjsRequireError> {
    let object = namespace.to_object(scope).ok_or(CjsRequireError::Pending)?;
    if new_registry {
        if kind.is_some_and(BundleModuleKind::is_synthetic) {
            return namespace_get(scope, object, "default").ok_or(CjsRequireError::Pending);
        }
        if let Some(value) = namespace_get(scope, object, "__cjsUnwrapDefault") {
            if value.boolean_value(scope) {
                return namespace_get(scope, object, "default").ok_or(CjsRequireError::Pending);
            }
        }
        if namespace_has(scope, object, "module.exports") {
            return namespace_get(scope, object, "module.exports").ok_or(CjsRequireError::Pending);
        }
        if external {
            if namespace_has(scope, object, "default") {
                return namespace_get(scope, object, "default").ok_or(CjsRequireError::Pending);
            }
            return Ok(namespace);
        }
        // User ESM in the new registry yields its namespace unless it opts in
        // through `__cjsUnwrapDefault` or `module.exports`.
        return Ok(namespace);
    }
    // Legacy registry: only ESM modules consult the unwrap markers; synthetic
    // modules' value lives in `default` and follows the namespace switches.
    if !kind.is_some_and(BundleModuleKind::is_synthetic) {
        if let Some(value) = namespace_get(scope, object, "__cjsUnwrapDefault") {
            if value.boolean_value(scope) {
                return namespace_get(scope, object, "default").ok_or(CjsRequireError::Pending);
            }
        }
        if namespace_has(scope, object, "module.exports") {
            return namespace_get(scope, object, "module.exports").ok_or(CjsRequireError::Pending);
        }
    }
    let (export_default, require_default) = {
        let registry = modreg(scope);
        (
            registry.export_commonjs_default_namespace,
            registry.require_returns_default_export,
        )
    };
    if export_default {
        return namespace_get(scope, object, "default").ok_or(CjsRequireError::Pending);
    }
    if !require_default {
        return Ok(namespace);
    }
    if namespace_has(scope, object, "default") {
        return namespace_get(scope, object, "default").ok_or(CjsRequireError::Pending);
    }
    mutable_namespace_copy(scope, module, object)
}

fn cjs_require_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    referrer: &str,
    spec: &str,
) -> Result<v8::Local<'s, v8::Value>, CjsRequireError> {
    let registry = modreg(scope);
    let new_registry = registry.new_module_registry;
    let external = registry.external_specifier(spec);
    let mapped = registry.mapped_external(spec);
    if new_registry {
        let resolution_spec = mapped
            .as_deref()
            .map(ModuleRegistry::canonical_builtin_url)
            .unwrap_or_else(|| spec.to_string());
        let resolved = resolve_url_specifier(referrer, &resolution_spec)
            .map_err(|_| CjsRequireError::TypeError(format!("Invalid module specifier: {spec}")))?;
        if let Some(module) = lookup_bundle_module(scope, &registry, &resolved) {
            let kind = registry.module_kind_for_url(&resolved);
            return evaluate_required_module(scope, module, &resolved, kind, false, true);
        }
        if let Some(external) = external {
            let module = dynamic_module(scope, &external).map_err(|_| {
                CjsRequireError::Error(format!("Module not found: {resolution_spec}"))
            })?;
            return evaluate_required_module(scope, module, &external, None, true, true);
        }
        return Err(CjsRequireError::Error(format!(
            "Module not found: {resolution_spec}"
        )));
    }
    if let Some(external) = external {
        let module = dynamic_module(scope, &external)
            .map_err(|_| CjsRequireError::Error(format!("Module not found: {spec}")))?;
        return evaluate_required_module(scope, module, &external, None, true, false);
    }
    if let Some(mapped) = mapped {
        let target = ModuleRegistry::canonical_builtin_url(&mapped);
        return Err(CjsRequireError::Error(format!(
            "No such module \"{target}\"."
        )));
    }
    let target = resolve_legacy_require_target(referrer, spec).ok_or_else(|| {
        CjsRequireError::TypeError(format!("Invalid module specifier \"{spec}\"."))
    })?;
    let module = {
        let modules = registry.modules.lock().unwrap();
        modules
            .get(&target)
            .or_else(|| modules.get(&format!("./{target}")))
            .map(|module| v8::Local::new(scope, module))
    };
    let Some(module) = module else {
        return Err(CjsRequireError::Error(format!(
            "No such module \"{target}\"."
        )));
    };
    let kind = registry.legacy_module_kind(&target);
    evaluate_required_module(scope, module, &target, kind, false, false)
}

fn op_cjs_require(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let referrer = args.data().to_rust_string_lossy(scope);
    let spec = if args.length() == 0 {
        "undefined".to_string()
    } else {
        args.get(0).to_rust_string_lossy(scope)
    };
    match cjs_require_value(scope, &referrer, &spec) {
        Ok(value) => rv.set(value),
        Err(CjsRequireError::Pending) => {}
        Err(CjsRequireError::Error(message)) => throw_error(scope, &message),
        Err(CjsRequireError::TypeError(message)) => throw_type_error(scope, &message),
    }
}

/// Create a synthetic CommonJS module. Its evaluation callback compiles and
/// runs the body with workerd's wrapper globals (`exports`, `require`,
/// `module`, `__filename`, `__dirname`), so there is no wrapper JS frame in
/// stacks captured inside the module and `import.meta`/stack identities use
/// the module's canonical URL.
fn create_cjs_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    body: Arc<str>,
    url: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    let name = v8::String::new(scope, url)?;
    let default = v8::String::new(scope, "default")?;
    let module = v8::Module::create_synthetic_module(scope, name, &[default], evaluate_cjs_module);
    let new_registry = modreg(scope).new_module_registry;
    let (_, _, module_path, _) = cjs_module_metadata(url, url, new_registry);
    let exports = v8::Object::new(scope);
    let module_object = v8::Object::new(scope);
    let exports_key = v8::String::new(scope, "exports")?;
    let path_key = v8::String::new(scope, "path")?;
    module_object.set(scope, exports_key.into(), exports.into());
    module_object.set(
        scope,
        path_key.into(),
        v8::String::new(scope, &module_path)?.into(),
    );
    modreg(scope).cjs_instances.lock().unwrap().push((
        v8::Global::new(scope, module),
        CjsInstance {
            body,
            url: url.to_string(),
            exports: v8::Global::new(scope, exports),
            module: v8::Global::new(scope, module_object),
        },
    ));
    Some(module)
}

fn evaluate_cjs_module<'s>(
    context: v8::Local<'s, v8::Context>,
    module: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Value>> {
    v8::callback_scope!(unsafe scope, context);
    let instance = {
        let registry = modreg(scope);
        let instances = registry.cjs_instances.lock().unwrap();
        instances
            .iter()
            .find(|(registered, _)| v8::Local::new(scope, registered) == module)
            .map(|(_, instance)| instance.clone())
    };
    let instance = instance?;
    let exports = v8::Local::new(scope, &instance.exports);
    let module_object = v8::Local::new(scope, &instance.module);
    let value = evaluate_cjs_body(scope, &instance.body, &instance.url, exports, module_object)?;
    let default = v8::String::new(scope, "default").unwrap();
    module.set_synthetic_module_export(scope, default, value)?;
    synthetic_module_success(scope)
}

fn evaluate_cjs_body<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    body: &str,
    url: &str,
    exports: v8::Local<'s, v8::Object>,
    module: v8::Local<'s, v8::Object>,
) -> Option<v8::Local<'s, v8::Value>> {
    let new_registry = modreg(scope).new_module_registry;
    let (filename, dirname, _, origin_name) = cjs_module_metadata(url, url, new_registry);
    let exports_key = v8::String::new(scope, "exports").unwrap();
    let extension = v8::Object::new(scope);
    let _ = extension.set(
        scope,
        v8::String::new(scope, "module").unwrap().into(),
        module.into(),
    );
    let _ = extension.set(scope, exports_key.into(), exports.into());
    let _ = extension.set(
        scope,
        v8::String::new(scope, "__filename").unwrap().into(),
        v8::String::new(scope, &filename).unwrap().into(),
    );
    let _ = extension.set(
        scope,
        v8::String::new(scope, "__dirname").unwrap().into(),
        v8::String::new(scope, &dirname).unwrap().into(),
    );
    let referrer = v8::String::new(scope, url).unwrap();
    let require = v8::Function::builder(op_cjs_require)
        .data(referrer.into())
        .build(scope)?;
    let _ = extension.set(
        scope,
        v8::String::new(scope, "require").unwrap().into(),
        require.into(),
    );
    let source = v8::String::new(scope, body)?;
    let origin_name = v8::String::new(scope, &origin_name)?;
    let origin = v8::ScriptOrigin::new(
        scope,
        origin_name.into(),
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
    let mut source = v8::script_compiler::Source::new(source, Some(&origin));
    let function = v8::script_compiler::compile_function(
        scope,
        &mut source,
        &[],
        &[extension],
        v8::script_compiler::CompileOptions::NoCompileOptions,
        v8::script_compiler::NoCacheReason::NoReason,
    )?;
    let global = scope.get_current_context().global(scope);
    function.call(scope, global.into(), &[])?;
    module.get(scope, exports_key.into())
}

/// Capture a fresh `WebAssembly.Module` wrapper sharing the compiled code
/// cached for `name`. Each evaluation of a Wasm stub (the canonical module or
/// a query/fragment variant) gets its own object, as workerd's synthetic Wasm
/// module handler does, while the compiled code is never recompiled.
fn op_wasm_module_for(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let name = args.get(0).to_rust_string_lossy(scope);
    let global = modreg(scope)
        .wasm_modules
        .lock()
        .unwrap()
        .get(&name)
        .cloned();
    let Some(global) = global else {
        return;
    };
    let module = v8::Local::new(scope, &global);
    let compiled = module.get_compiled_module();
    if let Some(fresh) = v8::WasmModuleObject::from_compiled_module(scope, &compiled) {
        rv.set(fresh.into());
    }
}

/// Register each sibling wasm module under its name and `./name` as a stub
/// whose default export is the compiled `WebAssembly.Module` — the shape
/// workerd gives a `CompiledWasm` module import, which is what
/// wasm-bindgen/workers-rs bundles expect from `import x from "./x.wasm"`.
/// Each stub asks the isolate's Wasm factory for a fresh wrapper over the
/// shared compiled module, so every instance (including query/fragment
/// variants) exports a usable `WebAssembly.Module` and never consumes the
/// module out from under another variant.
pub(super) fn register_wasm_modules(
    scope: &mut v8::PinScope,
    modules: &[(String, StoredModuleSource)],
    compat: Compat,
) -> Result<(), String> {
    let wasm = modules.iter().filter_map(|(name, source)| match source {
        StoredModuleSource::Wasm(bytes) => Some((name, bytes)),
        _ => None,
    });
    let cache = &*COMPILED_WASM;
    for (name, bytes) in wasm {
        if let Some(builtin) = crate::wasm_builtins::builtin_import(bytes) {
            return Err(format!(
                "wasm module {name:?} imports builtin namespace {builtin:?}, which cello \
                 cannot compile (compatibility flag `wasm_esm_integration_builtins`)"
            ));
        }
        use sha2::Digest;
        let hash: [u8; 32] = sha2::Sha256::digest(bytes).into();
        let source_url = compat.wasm_source_url_support.then(|| {
            if compat.new_module_registry_enabled() {
                bundle_module_url(name)
            } else {
                name.to_string()
            }
        });
        let key = (hash, source_url);
        let cached = {
            let mut cache = cache.lock().unwrap();
            cache
                .get(&key)
                .and_then(|compiled| v8::WasmModuleObject::from_compiled_module(scope, compiled))
        };
        let compiled = match cached {
            Some(module) => Ok(module),
            None => compile_wasm(scope, bytes, key.clone(), cache),
        };
        let quoted = serde_json::to_string(name).unwrap();
        let source: Arc<str> = match compiled {
            Ok(module) => {
                let registry = modreg(scope);
                registry
                    .wasm_modules
                    .lock()
                    .unwrap()
                    .insert(name.clone(), v8::Global::new(scope, module));
                let internals = internals(scope);
                let factory_key = v8::String::new(scope, "__wasmModuleFor").unwrap();
                if internals
                    .get(scope, factory_key.into())
                    .is_none_or(|value| value.is_undefined())
                {
                    let factory = v8::Function::new(scope, op_wasm_module_for).unwrap();
                    internals.set(scope, factory_key.into(), factory.into());
                }
                let mut source = internals_import();
                source.push_str(&format!(
                    "export default __cello.__wasmModuleFor({quoted});"
                ));
                Arc::from(source)
            }
            // The importing module reports the failure, matching the eager
            // `new WebAssembly.Module(bytes)` stub this replaces.
            Err(error) => {
                tracing::warn!(%name, %error, "wasm module failed to compile");
                let message =
                    serde_json::to_string(&format!("{name} failed to compile: {error}")).unwrap();
                Arc::from(format!("throw new WebAssembly.CompileError({message});"))
            }
        };
        register_sibling_module(scope, name, &source, true, BundleModuleKind::Wasm);
    }
    Ok(())
}

/// Register a loaded worker's sibling JS modules (Worker Loader multi-module
/// bundles), in addition to the builtins `register_stubs` already added for the
/// main module. Each module is registered under its own name and `./name` so
/// both bare and relative sibling imports resolve; the whole graph links when
/// the main module instantiates. Any builtin a sibling imports (and the main
/// module did not) is stubbed too.
pub(super) fn register_loader_modules(
    scope: &mut v8::PinScope,
    config: &WorkerConfig,
    main: v8::Local<v8::Module>,
) {
    // Each external stub serves every module that imports the specifier, so
    // build it from the union of the names the main module and all siblings
    // import. The main module's stub alone would cut off a name only a
    // sibling imports (upstream #304): the sibling would link against a
    // module that does not export it.
    let mut union: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
        config.main_imports.clone();
    for (_name, _source, imports) in config.es_modules() {
        for (spec, names) in imports {
            union
                .entry(spec.clone())
                .or_default()
                .extend(names.iter().cloned());
        }
    }
    for (spec, names) in &union {
        if !node_stub_allowed(&config.compat, spec) {
            continue;
        }
        let already = config
            .main_imports
            .get(spec)
            .is_some_and(|main| main == names);
        if already && modreg(scope).modules.lock().unwrap().contains_key(spec) {
            continue;
        }
        install_lazy_module(scope, spec);
        let s = if names.contains("*") {
            full_surface_source(scope, spec, names).unwrap_or_else(|| stub_source(spec, names))
        } else {
            stub_source(spec, names)
        };
        register_internal_stub(scope, spec, &s);
    }
    modreg(scope).set_main_id(&config.main_module_name);
    register_named_module(
        scope,
        &config.main_module_name,
        main,
        config.main_source(),
        false,
        BundleModuleKind::EsModule,
    );
    for (name, source, _imports) in config.es_modules() {
        register_sibling_module(scope, name, source, false, BundleModuleKind::EsModule);
    }
}

/// Module resolve callback: serve a registered stub for `cloudflare:*`/`node:*`.
/// Cello bundles are single-file, so anything else is genuinely unresolvable.
pub(super) fn resolve_external<'s>(
    context: v8::Local<'s, v8::Context>,
    specifier: v8::Local<'s, v8::String>,
    _a: v8::Local<'s, v8::FixedArray>,
    referrer: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Module>> {
    v8::callback_scope!(unsafe scope, context);
    let spec = specifier.to_rust_string_lossy(scope);
    let registry = modreg(scope);
    if spec == INTERNALS_SPECIFIER {
        if registry.trusts(scope, referrer) {
            return Some(internals_module(scope));
        }
        // A user module named the stubs' private specifier. Refuse with a
        // message: the bare miss below reports no exception, and a link
        // error that says nothing sends the author looking for a typo.
        let message = v8::String::new(scope, "cello:internals is not importable").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return None;
    }
    let external = registry.external_specifier(&spec);
    let mapped = registry.mapped_external(&spec);
    if registry.new_module_registry {
        // Bundle modules resolve first, even under a name such as `node:util`,
        // so a Worker Loader module can shadow a builtin; then node/cloudflare
        // builtins resolve if the node compatibility gate allows them.
        let resolution_spec = mapped
            .as_deref()
            .map(ModuleRegistry::canonical_builtin_url)
            .unwrap_or_else(|| spec.clone());
        let referrer = registry.source_name(scope, referrer).unwrap_or_default();
        let resolved = match resolve_url_specifier(&referrer, &resolution_spec) {
            Ok(url) => url,
            Err(()) => {
                let message =
                    v8::String::new(scope, &format!("Invalid module specifier: {spec}")).unwrap();
                let exception = v8::Exception::type_error(scope, message);
                scope.throw_exception(exception);
                return None;
            }
        };
        if let Some(module) = lookup_bundle_module(scope, &registry, &resolved) {
            return Some(module);
        }
        if let Some(external) = &external {
            let m = registry
                .modules
                .lock()
                .unwrap()
                .get(external)
                .map(|module| v8::Local::new(scope, module));
            if let Some(m) = m {
                return Some(m);
            }
            tracing::warn!(spec, "resolve: no stub for specifier");
        }
        let message = v8::String::new(scope, &format!("Module not found: {resolved}")).unwrap();
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
        return None;
    }
    let resolved = if external.is_none() && mapped.is_none() {
        registry
            .source_name(scope, referrer)
            .and_then(|referrer| resolve_relative_specifier(&referrer, &spec))
    } else {
        None
    };
    let mapped_canonical = mapped.as_deref().map(ModuleRegistry::canonical_builtin_url);
    let key = external
        .as_deref()
        .or(mapped_canonical.as_deref())
        .or(resolved.as_deref())
        .unwrap_or(&spec);
    let m = registry
        .modules
        .lock()
        .unwrap()
        .get(key)
        .map(|module| v8::Local::new(scope, module));
    if m.is_none() {
        tracing::warn!(%spec, resolved = key, "resolve: no stub for specifier");
        // Workerd's legacy registry raises the missing-module error from its
        // resolve callback with the importing module's name attached.
        let referrer_name = registry.source_name(scope, referrer).unwrap_or_default();
        let message = format!("No such module \"{key}\".\n  imported from \"{referrer_name}\"");
        let message = v8::String::new(scope, &message).unwrap();
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    }
    m
}

/// Resolve a specifier against a module URL the way workerd's new registry
/// does: relative references (including bare paths) join the referrer URL,
/// while absolute URLs keep their own origin. A referrer that is not a URL
/// falls back to the bundle base, as workerd does for scripts outside the
/// module registry.
fn resolve_url_specifier(referrer: &str, spec: &str) -> Result<String, ()> {
    let base = if referrer.is_empty() {
        (*BUNDLE_BASE_URL).clone()
    } else {
        url::Url::parse(referrer).unwrap_or_else(|_| (*BUNDLE_BASE_URL).clone())
    };
    base.join(spec).map(String::from).map_err(|_| ())
}

/// Drop the query and fragment from a module URL, keeping its canonical
/// definition id.
fn strip_url_query_and_fragment(href: &str) -> String {
    match url::Url::parse(href) {
        Ok(mut url) => {
            url.set_query(None);
            url.set_fragment(None);
            url.into()
        }
        Err(_) => href.to_string(),
    }
}

fn lookup_registered<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    key: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    modreg(scope)
        .modules
        .lock()
        .unwrap()
        .get(key)
        .map(|module| v8::Local::new(scope, module))
}

/// Resolve a module from the bundle definitions (`definitions`), not from the
/// builtin stub table. Mirrors workerd's resolve order: bundle modules win
/// over builtins with the same URL, and query/fragment variants instantiate a
/// fresh module from the canonical definition.
fn lookup_bundle_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    registry: &Arc<ModuleRegistry>,
    url: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    let definition_id = strip_url_query_and_fragment(url);
    if !registry
        .definitions
        .lock()
        .unwrap()
        .contains_key(&definition_id)
    {
        return None;
    }
    lookup_registered(scope, url).or_else(|| instantiate_module_variant(scope, registry, url))
}

/// Instantiate a bundle module under a specifier URL that was not registered
/// at load time, e.g. `./module.js?query` or `./module.js#fragment`. Workerd
/// resolves the query-free definition and instantiates it under the full URL,
/// so its `import.meta.url` carries the query while its script origin remains
/// the canonical definition URL.
fn instantiate_module_variant<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    registry: &Arc<ModuleRegistry>,
    full_url: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    let definition_id = strip_url_query_and_fragment(full_url);
    let definition = registry
        .definitions
        .lock()
        .unwrap()
        .get(&definition_id)
        .cloned()?;
    let module = match definition.kind {
        // A query/fragment variant of a CommonJS module is a fresh synthetic
        // module, but its path/filename/stack origin stays the canonical
        // query-free definition URL (workerd's query-cjs probe).
        BundleModuleKind::CommonJs => {
            create_cjs_module(scope, Arc::clone(&definition.source), &definition_id)?
        }
        _ => compile_module_arc(scope, &definition_id, &definition.source)?,
    };
    let global = v8::Global::new(scope, module);
    if definition.trusted {
        registry.trusted.lock().unwrap().push(global.clone());
    }
    registry
        .source_names
        .lock()
        .unwrap()
        .push((global.clone(), full_url.to_string()));
    let mut modules = registry.modules.lock().unwrap();
    modules.insert(full_url.to_string(), global.clone());
    modules.insert(format!("dyn:{full_url}"), global);
    Some(module)
}

/// Resolve a relative module specifier against the importing module's name.
/// Module names use URL-style `/` separators even on Windows, so filesystem
/// path utilities would give platform-dependent answers here.
fn resolve_relative_specifier(referrer: &str, spec: &str) -> Option<String> {
    if !spec.starts_with("./") && !spec.starts_with("../") {
        return None;
    }
    let absolute = referrer.starts_with('/');
    let mut segments: Vec<&str> = referrer
        .rsplit_once('/')
        .map_or("", |(parent, _)| parent)
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    for segment in spec.split('/') {
        match segment {
            "" | "." => {}
            ".." if segments.last().is_some_and(|segment| *segment != "..") => {
                segments.pop();
            }
            ".." if !absolute => segments.push(segment),
            ".." => {}
            _ => segments.push(segment),
        }
    }
    let path = segments.join("/");
    Some(if absolute { format!("/{path}") } else { path })
}

/// The backing-object expression for a builtin specifier, or `None` if `spec`
/// is not one. A lazy module is materialized from its external source first.
fn builtin_source(scope: &mut v8::PinScope, spec: &str) -> Option<String> {
    let normalized = external_specifier(spec).unwrap_or_else(|| spec.to_string());
    let spec = normalized.as_str();
    if spec == "cloudflare:workers" {
        return Some("__cello.__cf".into());
    }
    if spec == "cloudflare:sockets" {
        return Some("__cello.__cfSockets".into());
    }
    if spec == "cloudflare:workflows" {
        return Some("__cello.__cfWorkflows".into());
    }
    if spec == PYTHON_HOST_SPECIFIER {
        return Some("__cello.__pythonHost".into());
    }
    if let Some(module) = install_lazy_module(scope, spec) {
        return Some(format!("__cello.{}", module.global));
    }
    if let Some(global) = eager_module_global(spec) {
        return Some(format!("__cello.{global}"));
    }
    is_external(spec).then(|| {
        format!(
            "__cello.__nodeStubFor({})",
            serde_json::to_string(spec).unwrap()
        )
    })
}

/// Full-surface module source for a builtin: run the (guarded) setup, probe
/// the backing object's enumerable keys, and re-export each one. Serves both
/// `import * as x` stubs and dynamic import(). `extra` adds statically
/// scanned names the probe may have missed, so mixed named + namespace
/// imports still link. String export names sidestep identifier restrictions.
fn full_surface_source(
    scope: &mut v8::PinScope,
    spec: &str,
    extra: &std::collections::BTreeSet<String>,
) -> Option<String> {
    let normalized = external_specifier(spec).unwrap_or_else(|| spec.to_string());
    let spec = normalized.as_str();
    let expr = builtin_source(scope, spec)?;
    let probe = format!("return JSON.stringify(Object.keys(Object({expr})));");
    let keys = run_internal_snippet(scope, &probe)?.to_rust_string_lossy(scope);
    let mut names: Vec<String> = serde_json::from_str(&keys).unwrap_or_default();
    for name in extra {
        if name != "*" && !names.contains(name) {
            names.push(name.clone());
        }
    }
    let mut src = internals_import();
    src.push_str(&format!("const __b = {expr};\nexport default __b;\n"));
    for (i, name) in names.iter().enumerate() {
        if name == "default" {
            continue;
        }
        let name = serde_json::to_string(name).unwrap();
        src.push_str(&format!(
            "const __e{i} = __b[{name}]; export {{ __e{i} as {name} }};\n"
        ));
    }
    Some(src)
}

/// `process.getBuiltinModule(id)`: the builtin's backing object, or
/// undefined for anything that is not a node builtin. Workerd's
/// `ProcessModule::getBuiltinModule` maps bare Node names unconditionally
/// (regardless of `nodejs_compat_v2`), then resolves the module through the
/// public builtin bundle and its compatibility gates.
pub(super) fn op_builtin_module(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let spec = args.get(0).to_rust_string_lossy(scope);
    if spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER {
        return; // not a node builtin
    }
    let Some(external) = external_specifier(&spec) else {
        return;
    };
    let canonical = if external.starts_with("node:") {
        external.clone()
    } else {
        format!("node:{external}")
    };
    if !modreg(scope).compat.node_module_allowed(&canonical) {
        return;
    }
    let Some(expr) = builtin_source(scope, &external) else {
        return;
    };
    if let Some(value) = run_internal_snippet(scope, &format!("return {expr};")) {
        rv.set(value);
    }
}

/// Internal seam for host scripts that need Buffer even when the user-facing
/// `Buffer` global is hidden (`nodejs_compat_v2` off): materialize the
/// backing buffer source and return its `Buffer` constructor.
pub(super) fn op_ensure_buffer(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if install_lazy_module(scope, "node:buffer").is_none() {
        return;
    }
    let Some(buffer) = internal_value(scope, "__buffer") else {
        return;
    };
    let Some(object) = buffer.to_object(scope) else {
        return;
    };
    let key = v8::String::new(scope, "Buffer").unwrap();
    if let Some(value) = object.get(scope, key.into()) {
        rv.set(value);
    }
}

/// Return a registered sibling, or compile a full-namespace builtin once per
/// isolate. A `dyn:` key distinguishes both from a narrow static builtin stub.
fn dynamic_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    spec: &str,
) -> Result<v8::Local<'s, v8::Module>> {
    let normalized = external_specifier(spec).unwrap_or_else(|| spec.to_string());
    let spec = normalized.as_str();
    let key = format!("dyn:{spec}");
    let registry = modreg(scope);
    let cached = registry
        .modules
        .lock()
        .unwrap()
        .get(&key)
        .map(|module| v8::Local::new(scope, module));
    Ok(match cached {
        Some(module) => module,
        None => {
            let src = full_surface_source(scope, spec, &Default::default())
                .ok_or_else(|| anyhow!("dynamic import of \"{spec}\" is not supported"))?;
            let module = compile_module(scope, spec, &src)
                .ok_or_else(|| anyhow!("dynamic module for {spec} did not compile"))?;
            modreg(scope).register(scope, [key], module, true, None);
            module
        }
    })
}

fn return_callback_data(
    _scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(args.data());
}

/// Instantiate and evaluate a dynamic module, translating V8's evaluation
/// promise into the namespace promise that import() requires.
fn evaluate_dynamic_module_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    label: &str,
    module: v8::Local<'s, v8::Module>,
) -> Result<v8::Local<'s, v8::Promise>> {
    if module.get_status() == v8::ModuleStatus::Uninstantiated {
        module
            .instantiate_module(scope, resolve_external)
            .filter(|linked| *linked)
            .ok_or_else(|| anyhow!("dynamic module for {label} did not link"))?;
    }
    let value = module
        .evaluate(scope)
        .ok_or_else(|| anyhow!("dynamic module for {label} threw"))?;
    let namespace = module.get_module_namespace();
    let Ok(evaluated) = value.try_cast::<v8::Promise>() else {
        // Synthetic modules (CommonJS, text, data, JSON, Wasm) evaluate
        // synchronously and V8 may hand back the completion value instead of
        // an evaluation promise; resolve to the namespace immediately.
        let resolver = v8::PromiseResolver::new(scope)
            .ok_or_else(|| anyhow!("dynamic module for {label} created no resolver"))?;
        resolver
            .resolve(scope, namespace)
            .ok_or_else(|| anyhow!("dynamic module for {label} did not resolve"))?;
        return Ok(resolver.get_promise(scope));
    };
    let return_namespace = v8::Function::builder(return_callback_data)
        .data(namespace)
        .build(scope)
        .ok_or_else(|| anyhow!("dynamic module for {label} created no namespace callback"))?;
    evaluated
        .then(scope, return_namespace)
        .ok_or_else(|| anyhow!("dynamic module for {label} created no namespace promise"))
}

/// Evaluate a dynamic module by specifier for the legacy registry (which
/// resolves siblings and builtins by their bare names). The chain preserves a
/// top-level await delay and forwards its rejection.
fn evaluate_dynamic_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    spec: &str,
) -> Result<v8::Local<'s, v8::Promise>> {
    let module = dynamic_module(scope, spec)?;
    evaluate_dynamic_module_value(scope, spec, module)
}

/// Dynamic `import()` host hook. A loaded Worker's registered siblings resolve
/// before builtins, so the lookup cannot escape into another Worker registry.
/// Anything absent from both sources rejects.
pub(super) fn host_import_module_dynamically<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    _host_defined_options: v8::Local<'s, v8::Data>,
    resource_name: v8::Local<'s, v8::Value>,
    specifier: v8::Local<'s, v8::String>,
    _import_attributes: v8::Local<'s, v8::FixedArray>,
) -> Option<v8::Local<'s, v8::Promise>> {
    let resolver = v8::PromiseResolver::new(scope)?;
    let promise = resolver.get_promise(scope);
    let spec = specifier.to_rust_string_lossy(scope);
    if spec == INTERNALS_SPECIFIER {
        // The internals module is trusted host plumbing, never dynamically
        // importable. Report it as a missing module (workerd has no such
        // builtin) while the static-link refusal stays a TypeError.
        let message = v8::String::new(scope, "Module not found: cello:internals").unwrap();
        let exception = v8::Exception::error(scope, message);
        resolver.reject(scope, exception);
        return Some(promise);
    }
    let referrer = resource_name.to_rust_string_lossy(scope);
    let registry = modreg(scope);
    let external = registry.external_specifier(&spec);
    let mapped = registry.mapped_external(&spec);
    let new_registry = registry.new_module_registry;
    if new_registry {
        let resolution_spec = mapped
            .as_deref()
            .map(ModuleRegistry::canonical_builtin_url)
            .unwrap_or_else(|| spec.clone());
        let resolved = match resolve_url_specifier(&referrer, &resolution_spec) {
            Ok(url) => url,
            Err(()) => {
                let message =
                    v8::String::new(scope, &format!("Invalid module specifier: {spec}")).unwrap();
                let exception = v8::Exception::type_error(scope, message);
                resolver.reject(scope, exception);
                return Some(promise);
            }
        };
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tc = &mut tc.init();
        let module = lookup_bundle_module(tc, &registry, &resolved).or_else(|| {
            external
                .as_deref()
                .and_then(|external| dynamic_module(tc, external).ok())
        });
        let outcome = match module {
            Some(module) => evaluate_dynamic_module_value(tc, &resolved, module),
            None => {
                let caught = tc.exception();
                if caught.is_some() {
                    tc.reset();
                }
                Err(anyhow!("Module not found: {resolved}"))
            }
        };
        match outcome {
            Ok(import) => return Some(import),
            Err(error) => {
                let caught = tc.exception();
                tc.reset();
                let exception = caught.unwrap_or_else(|| {
                    let message = v8::String::new(tc, &error.to_string()).unwrap();
                    v8::Exception::error(tc, message)
                });
                resolver.reject(tc, exception);
            }
        }
        return Some(promise);
    }
    if external.is_none() {
        if let Some(mapped) = &mapped {
            let target = ModuleRegistry::canonical_builtin_url(mapped);
            let message = v8::String::new(scope, &format!("No such module \"{target}\".")).unwrap();
            let exception = v8::Exception::error(scope, message);
            resolver.reject(scope, exception);
            return Some(promise);
        }
    }
    let spec = external.as_deref().unwrap_or(&spec);
    let resolved = resolve_relative_specifier(&referrer, spec);
    let spec = resolved.as_deref().unwrap_or(spec);
    if external.is_none() {
        let exists = {
            let registry = modreg(scope);
            let modules = registry.modules.lock().unwrap();
            modules.contains_key(spec)
                || modules.contains_key(&format!("./{spec}"))
                || modules.contains_key(&format!("dyn:{spec}"))
                || modules.contains_key(&format!("dyn:./{spec}"))
        };
        if !exists {
            let message = v8::String::new(scope, &format!("No such module \"{spec}\".")).unwrap();
            let exception = v8::Exception::error(scope, message);
            resolver.reject(scope, exception);
            return Some(promise);
        }
    }
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    match evaluate_dynamic_module(tc, spec) {
        Ok(import) => return Some(import),
        Err(error) => {
            let caught = tc.exception();
            tc.reset();
            let exception = caught.unwrap_or_else(|| {
                let message = v8::String::new(tc, &error.to_string()).unwrap();
                v8::Exception::error(tc, message)
            });
            resolver.reject(tc, exception);
        }
    }
    Some(promise)
}

fn throw_error(scope: &mut v8::PinScope, message: &str) {
    let message = v8::String::new(scope, message).unwrap();
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}

fn throw_type_error(scope: &mut v8::PinScope, message: &str) {
    let message = v8::String::new(scope, message).unwrap();
    let exception = v8::Exception::type_error(scope, message);
    scope.throw_exception(exception);
}

/// `import.meta.resolve(specifier)` for the new registry: equivalent to
/// `new URL(specifier, import.meta.url).href`, with bare Node builtin names
/// mapped to their canonical `node:` URL as workerd's node compat does.
fn import_meta_resolve(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if args.length() < 1 {
        throw_type_error(scope, "import.meta.resolve requires a specifier argument");
        return;
    }
    let original = args.get(0).to_rust_string_lossy(scope);
    let node_compat = modreg(scope).compat.nodejs_compat_v2;
    let spec = if node_compat && (original == "sys" || original == "node:sys") {
        "node:util".to_string()
    } else if node_compat && original.starts_with("node:") {
        original.clone()
    } else if node_compat && !original.contains(':') && is_external(&original) {
        format!("node:{original}")
    } else {
        original.clone()
    };
    let href = args.data().to_rust_string_lossy(scope);
    let Ok(base) = url::Url::parse(&href) else {
        throw_type_error(scope, &format!("Invalid module specifier: {spec}"));
        return;
    };
    match base.join(&spec) {
        Ok(resolved) => {
            let value = v8::String::new(scope, resolved.as_str()).unwrap();
            rv.set(value.into());
        }
        Err(_) => throw_type_error(scope, &format!("Invalid module specifier: {spec}")),
    }
}

fn set_meta_property(
    scope: &mut v8::PinScope<'_, '_>,
    meta: v8::Local<v8::Object>,
    name: &str,
    value: v8::Local<v8::Value>,
) {
    let key = v8::String::new(scope, name).unwrap();
    let _ = meta.create_data_property(scope, key.into(), value);
}

/// Host callback that populates `import.meta` for the new module registry.
/// Workerd exposes `url`, `main`, and `resolve` (plus `filename`/`dirname`
/// for `file:` URLs); the legacy registry leaves `import.meta` empty, which
/// V8's default behavior already matches.
pub(super) extern "C" fn initialize_import_meta(
    context: v8::Local<v8::Context>,
    module: v8::Local<v8::Module>,
    meta: v8::Local<v8::Object>,
) {
    v8::callback_scope!(unsafe scope, context);
    let registry = modreg(scope);
    if !registry.new_module_registry {
        return;
    }
    let Some(href) = registry.source_name(scope, module) else {
        return;
    };
    let Ok(url) = url::Url::parse(&href) else {
        return;
    };
    let is_main = registry.is_main_id(&href);
    let main_value: v8::Local<v8::Value> = v8::Boolean::new(scope, is_main).into();
    set_meta_property(scope, meta, "main", main_value);
    let url_value = v8::String::new(scope, &href).unwrap();
    set_meta_property(scope, meta, "url", url_value.into());
    if url.scheme() == "file" {
        let pathname = url.path().to_string();
        let filename = v8::String::new(scope, &pathname).unwrap();
        set_meta_property(scope, meta, "filename", filename.into());
        let dirname = match pathname.rfind('/') {
            Some(0) => "/".to_string(),
            Some(index) => pathname[..index].to_string(),
            None => pathname,
        };
        let dirname = v8::String::new(scope, &dirname).unwrap();
        set_meta_property(scope, meta, "dirname", dirname.into());
    }
    let data = v8::String::new(scope, &href).unwrap();
    if let Some(resolve) = v8::Function::builder(import_meta_resolve)
        .data(data.into())
        .build(scope)
    {
        set_meta_property(scope, meta, "resolve", resolve.into());
    }
}

#[cfg(test)]
mod stub_injection_tests {
    use super::{is_valid_export_name, scan_external_imports, stub_source};
    use std::collections::BTreeSet;

    /// The Finding-1 PoC: a comment-shaped import carries `leak=__cello//`
    /// while the real import binds `leak`. The scan must drop the
    /// comment's attacker text, and the stub must not alias the internals
    /// object to the bound name.
    #[test]
    fn comment_shaped_import_cannot_alias_internals() {
        let src = "/* import { leak=__cello// } from \"cloudflare:workers\" */\n\
                   import { leak } from \"cloudflare:workers\";\n\
                   export default { fetch() { return new Response(\"hi\"); } };\n";
        let imports = scan_external_imports(src);
        let names = imports
            .get("cloudflare:workers")
            .expect("workers import scanned");
        assert!(
            !names.iter().any(|n| n.contains('=') || n.contains('/')),
            "attacker text reached the export set: {names:?}"
        );
        assert!(names.contains("leak"), "real binding dropped: {names:?}");
        let stub = stub_source("cloudflare:workers", names);
        // Every export must go through a quoted member read
        // (`__cello.__cf["leak"]`); a wholesale alias (`= __cello;`,
        // `= __cello.__cf;`) would hand over the internals object itself.
        assert!(
            !stub.contains("= __cello;")
                && !stub.contains("= __cello\n")
                && !stub.contains("=__cello;")
                && !stub.contains("=__cello\n"),
            "stub aliases the internals object: {stub}"
        );
        assert!(
            stub.contains("as \"leak\""),
            "bound name not re-exported by quoted name: {stub}"
        );
    }

    /// Even if a hostile name reached the export set, the stub must emit it
    /// as quoted data, never as spliced code.
    #[test]
    fn hostile_name_is_quoted_never_spliced() {
        let names: BTreeSet<String> = ["leak=__cello//".to_string()].into_iter().collect();
        let stub = stub_source("cloudflare:workers", &names);
        assert!(
            !stub.contains("export const leak"),
            "hostile name spliced as code: {stub}"
        );
        assert!(
            stub.contains("as \"leak=__cello//\""),
            "hostile name not contained as quoted data: {stub}"
        );
    }

    #[test]
    fn valid_names_and_default_still_export() {
        assert!(is_valid_export_name("DurableObject"));
        assert!(is_valid_export_name("$x"));
        assert!(is_valid_export_name("_"));
        assert!(!is_valid_export_name(""));
        assert!(!is_valid_export_name("a-b"));
        assert!(!is_valid_export_name("0a"));
        assert!(!is_valid_export_name("leak=__cello//"));
        let names: BTreeSet<String> = ["DurableObject".to_string(), "default".to_string()]
            .into_iter()
            .collect();
        let stub = stub_source("cloudflare:workers", &names);
        assert!(stub.contains("export default "), "{stub}");
        assert!(stub.contains("as \"DurableObject\""), "{stub}");
    }
}

#[cfg(test)]
mod bundle_url_tests {
    use super::{
        bundle_module_url, validate_bundle_module_name, BundleModuleKind, Compat, ModuleRegistry,
    };

    #[test]
    fn legacy_module_kind_lookup_does_not_deadlock() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;
        let registry = Arc::new(ModuleRegistry::new(Compat {
            new_module_registry: false,
            ..Compat::default()
        }));
        registry
            .module_kinds
            .lock()
            .unwrap()
            .insert("./dep.txt".to_string(), BundleModuleKind::Text);
        let (tx, rx) = mpsc::channel();
        let lookup = Arc::clone(&registry);
        std::thread::spawn(move || {
            let _ = tx.send(lookup.legacy_module_kind("dep.txt"));
        });
        let kind = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("legacy module kind lookup deadlocked");
        assert!(matches!(kind, Some(BundleModuleKind::Text)));
    }

    #[test]
    fn bundle_module_url_matches_workerd_new_registry() {
        assert_eq!(bundle_module_url("trap.wasm"), "file:///bundle/trap.wasm");
        assert_eq!(
            bundle_module_url("lib/trap.wasm"),
            "file:///bundle/lib/trap.wasm"
        );
        assert_eq!(
            bundle_module_url("with space.wasm"),
            "file:///bundle/with%20space.wasm"
        );
        assert_eq!(
            bundle_module_url("café.wasm"),
            "file:///bundle/caf%C3%A9.wasm"
        );
        assert_eq!(bundle_module_url("a%20b.wasm"), "file:///bundle/a%20b.wasm");
        assert_eq!(
            bundle_module_url("./lib/../lib/trap.wasm"),
            "file:///bundle/lib/trap.wasm"
        );
        assert_eq!(
            bundle_module_url("/lib/trap.wasm"),
            "file:///bundle/lib/trap.wasm"
        );
        assert_eq!(
            bundle_module_url("  ./lib/trap.wasm  "),
            "file:///bundle/lib/trap.wasm"
        );
        assert_eq!(
            bundle_module_url("https://example.com/mod?x#y"),
            "https://example.com/mod"
        );
        assert!(validate_bundle_module_name("worker.js").is_ok());
        assert!(validate_bundle_module_name("/lib/trap.wasm").is_ok());
        assert!(validate_bundle_module_name("file:///x.js").is_ok());
        assert_eq!(
            validate_bundle_module_name("cloudflare:workers").unwrap_err(),
            "The cloudflare: protocol is reserved and cannot be used in module bundles"
        );
        assert_eq!(
            validate_bundle_module_name("workerd:x").unwrap_err(),
            "The workerd: protocol is reserved and cannot be used in module bundles"
        );
        assert_eq!(
            validate_bundle_module_name("data:text/javascript,0").unwrap_err(),
            "The data: protocol cannot be used in module bundles"
        );
        assert_eq!(
            validate_bundle_module_name("file://host/x.js").unwrap_err(),
            "Invalid module name: file://host/x.js"
        );
        assert_eq!(
            validate_bundle_module_name(".").unwrap_err(),
            "Invalid empty module name"
        );
    }
}
