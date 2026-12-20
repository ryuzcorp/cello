// Modified by Ryuz Corp (Cello): facet adoption drops the restored flag (upstream #292); nodejs process.env population (upstream #296); env.CELLO_NODE node identity (upstream #219).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Isolate bootstrap: what a fresh context needs before user code runs.
//!
//! The prelude and the harness compile once per process and are cached, so a
//! new isolate pays for execution but not for compilation. On top of those go
//! the bindings — `env`, the routing table, the compatibility flags — which
//! differ per worker and are therefore built every time.
use super::*;

/// Per-process compiled-bytecode cache for the fixed bootstrap scripts.
/// Every cell wake pays a fresh isolate, and without this each one re-parses
/// and re-compiles the same ~23k lines of prelude + harness — the single
/// largest slice of cold-wake latency. The first isolate compiles
/// eagerly and publishes the cache; every later isolate consumes it and only
/// executes.
///
/// Keyed by script name alone. Each script compiles as a function whose
/// parameter list is `op_names()`, and V8's cache check does not cover that
/// list, so a cache is only valid while the list is the same for every
/// isolate of the process. `op_names()` is fixed at build time; an op that
/// varies per worker would have to enter the key.
type BootstrapCache = std::collections::HashMap<&'static str, std::sync::Arc<Vec<u8>>>;

macro_rules! static_source {
    ($name:ident, $file:literal) => {
        static $name: v8::OneByteConst = v8::String::create_external_onebyte_const(include_bytes!(
            concat!("../shims/web/", $file)
        ));
    };
}

struct BootstrapSource {
    name: &'static str,
    source: &'static v8::OneByteConst,
}

static_source!(TEXT_ENCODING_SOURCE, "text_encoding.js");
static_source!(URL_SEARCH_PARAMS_SOURCE, "url_search_params.js");
static_source!(URL_SOURCE, "url.js");
static_source!(ATOB_BTOA_SOURCE, "atob_btoa.js");
static_source!(HEADERS_SOURCE, "headers.js");
static_source!(STREAMS_SOURCE, "streams.js");
static_source!(WRITABLE_STREAM_SOURCE, "writable_stream.js");
static_source!(TEXT_ENCODING_STREAMS_SOURCE, "text_encoding_streams.js");
static_source!(MESSAGE_CHANNEL_SOURCE, "message_channel.js");
static_source!(EVENT_SOURCE_SOURCE, "event_source.js");
static_source!(CACHE_SOURCE, "cache.js");
static_source!(SOCKETS_SOURCE, "sockets.js");
static_source!(HTML_REWRITER_SOURCE, "html_rewriter.js");
static_source!(CRYPTO_SOURCE, "crypto.js");
static_source!(FINALIZE_SOURCE, "finalize.js");

static PRELUDE: &[BootstrapSource] = &[
    BootstrapSource {
        name: "text_encoding.js",
        source: &TEXT_ENCODING_SOURCE,
    },
    BootstrapSource {
        name: "url_search_params.js",
        source: &URL_SEARCH_PARAMS_SOURCE,
    },
    BootstrapSource {
        name: "url.js",
        source: &URL_SOURCE,
    },
    BootstrapSource {
        name: "atob_btoa.js",
        source: &ATOB_BTOA_SOURCE,
    },
    BootstrapSource {
        name: "headers.js",
        source: &HEADERS_SOURCE,
    },
    BootstrapSource {
        name: "streams.js",
        source: &STREAMS_SOURCE,
    },
    BootstrapSource {
        name: "writable_stream.js",
        source: &WRITABLE_STREAM_SOURCE,
    },
    BootstrapSource {
        name: "text_encoding_streams.js",
        source: &TEXT_ENCODING_STREAMS_SOURCE,
    },
];

static POST_HARNESS: &[BootstrapSource] = &[
    BootstrapSource {
        name: "message_channel.js",
        source: &MESSAGE_CHANNEL_SOURCE,
    },
    BootstrapSource {
        name: "event_source.js",
        source: &EVENT_SOURCE_SOURCE,
    },
    BootstrapSource {
        name: "cache.js",
        source: &CACHE_SOURCE,
    },
    BootstrapSource {
        name: "sockets.js",
        source: &SOCKETS_SOURCE,
    },
    BootstrapSource {
        name: "html_rewriter.js",
        source: &HTML_REWRITER_SOURCE,
    },
    BootstrapSource {
        name: "crypto.js",
        source: &CRYPTO_SOURCE,
    },
];

/// Runs last: it reads what every other script installed.
static FINALIZE: BootstrapSource = BootstrapSource {
    name: "finalize.js",
    source: &FINALIZE_SOURCE,
};

// The harness is fixed process data, so copying its ~450 KiB source into every
// isolate only gives V8 another owner for the same bytes. `OneByteConst` keeps
// one external buffer in the binary and checks the ASCII requirement at
// compile time. Compiled code and the objects created by the script remain
// isolate-local; this shares only the original source buffer.
static HARNESS_SOURCE: v8::OneByteConst =
    v8::String::create_external_onebyte_const(HARNESS.as_bytes());

/// The harness and the services it shares with the workerd engine, which
/// each end in a function declaration the harness calls.
const HARNESS: &str = concat!(
    include_str!("../shims/harness/01_http_body.js"),
    include_str!("../shims/harness/02_r2_storage.js"),
    include_str!("../shims/harness/03_containers_do_state.js"),
    include_str!("../shims/harness/04_rpc_context.js"),
    include_str!("../shims/harness/05_bindings_cron.js"),
    include_str!("../shims/harness/06_queues_d1.js"),
    include_str!("../shims/harness/07_workflows.js"),
    include_str!("../shims/harness/08_globals_events.js"),
    include_str!("../shims/harness/09_artifacts.js"),
    include_str!("../shims/harness/10_oidc.js"),
    include_str!("../shims/services/kv.js")
);

fn bootstrap_code_cache() -> &'static std::sync::Mutex<BootstrapCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<BootstrapCache>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn run_bootstrap_static_script<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    source: &'static BootstrapSource,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    let code = v8_strings::source(scope, source.source);
    run_internal_script(scope, Some(source.name), code, arguments)?;
    Ok(())
}

/// Compile an internal script as one function whose parameters are the
/// internals object and the host ops, and run it. A script and not a
/// module, because the harness is one scope shared by every prelude file;
/// a function and not a global script, because a global script's top-level
/// declarations become bindings user code can name, and its ops would have
/// to be globals too. Returns what the body `return`s: a lazy global's
/// exports, or undefined.
pub(super) fn run_internal_script<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    cache: Option<&'static str>,
    code: v8::Local<'s, v8::String>,
    arguments: &InternalArguments<'s>,
) -> Result<v8::Local<'s, v8::Value>> {
    run_internal_script_with_mode(scope, cache, true, code, arguments)
}

/// Like [`run_internal_script`], caching bytecode across isolates while
/// keeping V8 lazy function compilation on first compile (used by `LAZY_MODULES`
/// and `LAZY_GLOBALS` where most helpers in a builtin module are never called).
pub(super) fn run_internal_script_lazy_cached<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    cache_key: &'static str,
    code: v8::Local<'s, v8::String>,
    arguments: &InternalArguments<'s>,
) -> Result<v8::Local<'s, v8::Value>> {
    run_internal_script_with_mode(scope, Some(cache_key), false, code, arguments)
}

thread_local! {
    static IN_SNAPSHOT_CREATOR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) struct SnapshotCreatorGuard(bool);

impl Drop for SnapshotCreatorGuard {
    fn drop(&mut self) {
        IN_SNAPSHOT_CREATOR.set(self.0);
    }
}

pub(super) fn enter_snapshot_creator() -> SnapshotCreatorGuard {
    SnapshotCreatorGuard(IN_SNAPSHOT_CREATOR.replace(true))
}

fn run_internal_script_with_mode<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    cache: Option<&'static str>,
    eager: bool,
    code: v8::Local<'s, v8::String>,
    arguments: &InternalArguments<'s>,
) -> Result<v8::Local<'s, v8::Value>> {
    use v8::script_compiler::CompileOptions;
    use v8::script_compiler::NoCacheReason;
    let name = cache.unwrap_or("lazy script");
    // V8 forbids `ScriptCompiler::CreateCodeCacheForFunction` inside a
    // `SnapshotCreator` isolate; the snapshot blob itself captures bytecode
    // via `FunctionCodeHandling::Keep`.
    let cache = if IN_SNAPSHOT_CREATOR.get() {
        None
    } else {
        cache
    };
    let cached = cache.and_then(|name| bootstrap_code_cache().lock().unwrap().get(name).cloned());
    let function = match cached {
        // `CachedData` borrows `bytes`; the Arc binding outlives the Source.
        Some(bytes) => {
            let data = v8::script_compiler::CachedData::new(&bytes);
            let mut source = v8::script_compiler::Source::new_with_cached_data(code, None, data);
            let function = v8::script_compiler::compile_function(
                scope,
                &mut source,
                &arguments.names,
                &[],
                CompileOptions::ConsumeCodeCache,
                NoCacheReason::NoReason,
            )
            .ok_or_else(|| anyhow!("bootstrap compile {name}"))?;
            if source.get_cached_data().is_some_and(|data| data.rejected()) {
                if let Some((name, data)) =
                    cache.and_then(|name| function.create_code_cache().map(|data| (name, data)))
                {
                    bootstrap_code_cache()
                        .lock()
                        .unwrap()
                        .insert(name, std::sync::Arc::new(data.to_vec()));
                }
            }
            function
        }
        None => {
            let mut source = v8::script_compiler::Source::new(code, None);
            let options = if cache.is_some() && eager {
                CompileOptions::EagerCompile
            } else {
                CompileOptions::NoCompileOptions
            };
            let function = v8::script_compiler::compile_function(
                scope,
                &mut source,
                &arguments.names,
                &[],
                options,
                NoCacheReason::NoReason,
            )
            .ok_or_else(|| anyhow!("bootstrap compile {name}"))?;
            if let Some((name, data)) =
                cache.and_then(|name| function.create_code_cache().map(|data| (name, data)))
            {
                bootstrap_code_cache()
                    .lock()
                    .unwrap()
                    .insert(name, std::sync::Arc::new(data.to_vec()));
            }
            function
        }
    };
    // The global receiver keeps top-level `this` what a script had.
    let receiver = scope.get_current_context().global(scope).into();
    // Carry the thrown value into the error: a bootstrap failure otherwise
    // reports only which script it was, not what it hit.
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    match function.call(tc, receiver, &arguments.values) {
        Some(value) => Ok(value),
        None => {
            let thrown = tc
                .exception()
                .map(|value| value.to_rust_string_lossy(&*tc))
                .unwrap_or_else(|| "<none>".into());
            Err(anyhow!("bootstrap run {name}: {thrown}"))
        }
    }
}

fn shipping_harness_source<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::String> {
    v8::String::new_from_onebyte_const(scope, &HARNESS_SOURCE).expect("static harness source")
}

/// WPT-conformant Web APIs: TextEncoder, URL/URLSearchParams, atob/btoa, and
/// Headers. Run once per isolate before the Cells/Cloudflare-specific harness.
pub(super) fn install_prelude<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    for source in PRELUDE {
        run_bootstrap_static_script(scope, source, arguments)?;
    }
    Ok(())
}

pub(super) fn install_harness_scripts<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    {
        let harness = shipping_harness_source(scope);
        run_internal_script(scope, Some("harness.js"), harness, arguments)?;
    }
    // After the harness: both build on its EventTarget, and EventSource
    // uses its fetch and timers.
    for source in POST_HARNESS {
        run_bootstrap_static_script(scope, source, arguments)?;
    }
    // Last: the crypto instance and the globals every earlier script installed
    // get their final shape (see finalize.js).
    run_bootstrap_static_script(scope, &FINALIZE, arguments)
}

pub(super) fn install_harness<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    install_harness_scripts(scope, arguments)?;
    install_performance_observer_property(scope)?;
    install_event_hooks(scope)
}

/// Workerd exposes PerformanceObserver.supportedEntryTypes as a JSG static
/// property: a non-writable, enumerable own property returning a fresh
/// `["mark", "measure"]` array on every read. Install the native accessor
/// directly so there is no JS Proxy to detect and freeze preserves it.
fn performance_observer_supported_entry_types(
    scope: &mut v8::PinScope,
    _name: v8::Local<v8::Name>,
    _args: v8::PropertyCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let mark = v8::String::new(scope, "mark").unwrap();
    let measure = v8::String::new(scope, "measure").unwrap();
    let types = v8::Array::new_with_elements(scope, &[mark.into(), measure.into()]);
    rv.set(types.into());
}

pub(super) fn install_performance_observer_property(scope: &mut v8::PinScope) -> Result<()> {
    let global = scope.get_current_context().global(scope);
    let key = v8::String::new(scope, "PerformanceObserver").unwrap();
    let constructor = global
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("PerformanceObserver global is missing"))?;
    let name = v8::String::new(scope, "supportedEntryTypes").unwrap();
    let installed = constructor
        .set_accessor_with_configuration(
            scope,
            name.into(),
            v8::AccessorConfiguration::new(performance_observer_supported_entry_types)
                .property_attribute(v8::PropertyAttribute::READ_ONLY),
        )
        .unwrap_or(false);
    if !installed {
        return Err(anyhow!(
            "failed to install PerformanceObserver.supportedEntryTypes"
        ));
    }
    Ok(())
}

/// Resolve the per-event harness hooks once and hold them for the isolate.
pub(super) fn install_event_hooks(scope: &mut v8::PinScope) -> Result<()> {
    static PROCESS_STUB_PREFIX: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    static NEXT_STUB_ISOLATE_ID: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    let prefix = PROCESS_STUB_PREFIX.get_or_init(|| {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("OS CSPRNG for stub isolate prefix");
        let mut out = String::with_capacity(32);
        for b in bytes {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    });
    let set_stub_isolate = internal_function(scope, "__setStubIsolate")?;
    let stub_id = format!(
        "{prefix}-i{}",
        NEXT_STUB_ISOLATE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let stub_id = v8::String::new(scope, &stub_id).unwrap();
    let recv = v8::undefined(scope).into();
    set_stub_isolate
        .call(scope, recv, &[stub_id.into()])
        .ok_or_else(|| anyhow!("__setStubIsolate threw"))?;
    let finalize_temporal = internal_function(scope, "__finalizeTemporal")?;
    finalize_temporal
        .call(scope, recv, &[])
        .ok_or_else(|| anyhow!("__finalizeTemporal threw"))?;
    let cell = cell_state(scope)?;
    let release_key = v8::String::new(scope, "release").unwrap();
    let cell_release: v8::Local<v8::Function> = cell
        .get(scope, release_key.into())
        .ok_or_else(|| anyhow!("no __cell.release"))?
        .try_into()
        .map_err(|_| anyhow!("__cell.release is not a function"))?;
    let hooks = EventHooks {
        begin_event: internal_global(scope, "__beginEvent")?,
        end_event: internal_global(scope, "__endEvent")?,
        advance_io_time: internal_global(scope, "__advanceIoTime")?,
        abort_incoming_request: internal_global(scope, "__abortIncomingRequest")?,
        read_response: internal_global(scope, "__readResponse")?,
        make_incoming_request: internal_global(scope, "__makeIncomingRequest")?,
        make_request: internal_global(scope, "__makeRequest")?,
        dispatch_to: internal_global(scope, "__dispatchTo")?,
        dispatch_default_fetch: internal_global(scope, "__dispatchDefaultFetch")?,
        cell_release: v8::Global::new(scope, cell_release),
    };
    actor_runtime_state(scope)
        .event_hooks
        .set(hooks)
        .map_err(|_| anyhow!("event hooks were already installed"))
}

fn internal_global(scope: &mut v8::PinScope, name: &str) -> Result<v8::Global<v8::Function>> {
    let function = internal_function(scope, name)?;
    Ok(v8::Global::new(scope, function))
}

pub(super) fn register_class(
    scope: &mut v8::PinScope,
    name: &str,
    cls: v8::Local<v8::Value>,
) -> Result<()> {
    let cell = cell_state(scope)?;
    let clk = v8::String::new(scope, "classes").unwrap();
    let classes = cell
        .get(scope, clk.into())
        .unwrap()
        .to_object(scope)
        .unwrap();
    let nk = v8::String::new(scope, name).unwrap();
    classes.set(scope, nk.into(), cls);
    Ok(())
}

/// Populate `cloudflare:workers` `exports` with the worker module's own exports:
/// a Durable Object class is exposed as its namespace (idFromName/get/RPC), any
/// other export by value. `default` is omitted (it is the fetch entrypoint, not
/// an importable export). Mirrors Workerd's `import { exports }` surface.
pub(super) fn populate_cf_exports(
    scope: &mut v8::PinScope,
    ns: v8::Local<v8::Object>,
    do_classes: &[String],
) -> Result<()> {
    let cf = internal_object(scope, "__cf")?;
    let exports = cf
        .get(scope, v8::String::new(scope, "exports").unwrap().into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing __cf.exports"))?;
    let cell = cell_state(scope)?;
    let make_ns: v8::Local<v8::Function> = cell
        .get(
            scope,
            v8::String::new(scope, "makeNamespace").unwrap().into(),
        )
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| anyhow!("missing __cell.makeNamespace"))?;
    let do_set: std::collections::HashSet<&str> = do_classes.iter().map(String::as_str).collect();
    let names = ns
        .get_own_property_names(scope, Default::default())
        .ok_or_else(|| anyhow!("no module export names"))?;
    for index in 0..names.length() {
        let name_value = names.get_index(scope, index).unwrap();
        let name = name_value.to_rust_string_lossy(scope);
        if name == "default" {
            continue;
        }
        let export_value = if do_set.contains(name.as_str()) {
            let arg = v8::String::new(scope, &name).unwrap().into();
            make_ns
                .call(scope, cell.into(), &[arg])
                .ok_or_else(|| anyhow!("makeNamespace({name}) failed"))?
        } else {
            ns.get(scope, name_value)
                .ok_or_else(|| anyhow!("export {name}"))?
        };
        let key = v8::String::new(scope, &name).unwrap();
        exports.set(scope, key.into(), export_value);
    }
    Ok(())
}

pub(super) fn inject_namespace_keys(
    scope: &mut v8::PinScope,
    script_name: &str,
    do_classes: &[String],
) -> Result<()> {
    let cell = cell_state(scope)?;
    let keys_key = v8::String::new(scope, "namespaceKeys").unwrap();
    let keys = cell
        .get(scope, keys_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object namespace registry"))?;
    let script_key = v8::String::new(scope, "script").unwrap();
    let script_value = v8::String::new(scope, script_name).unwrap();
    cell.set(scope, script_key.into(), script_value.into());
    for class_name in do_classes {
        let class_key = v8::String::new(scope, class_name).unwrap();
        let namespace_key = super::namespace_key(script_name, class_name);
        let namespace_key = v8::String::new(scope, &namespace_key).unwrap();
        if !keys
            .set(scope, class_key.into(), namespace_key.into())
            .unwrap_or(false)
        {
            anyhow::bail!("could not register namespace key for {class_name}");
        }
    }
    Ok(())
}

/// `__cell.crons`: the deployment's cron trigger expressions, verbatim as the
/// developer wrote them. The reserved cron cell reads them at each activation,
/// so a schedule change arrives with the deployment and needs no migration of
/// an alarm the previous deployment armed. Absent `triggers.crons`, the list
/// is empty and the cron cell retires itself.
pub(super) fn inject_crons(scope: &mut v8::PinScope, crons: &[String]) -> Result<()> {
    let cell = cell_state(scope)?;
    let list = v8::Array::new(scope, crons.len() as i32);
    for (index, cron) in crons.iter().enumerate() {
        let value = v8::String::new(scope, cron).ok_or_else(|| anyhow!("cron expression"))?;
        list.set_index(scope, index as u32, value.into());
    }
    let key = v8::String::new(scope, "crons").unwrap();
    cell.set(scope, key.into(), list.into());
    Ok(())
}

/// `__cell.workflows`: the deployment's workflow-name → class-name map. The
/// reserved workflow cell resolves the user class from it at each replay, so
/// a redeploy that renames the class takes effect on the next activation and
/// nothing about a running instance's ledger has to move.
pub(super) fn inject_workflows(
    scope: &mut v8::PinScope,
    script_name: &str,
    workflow_bindings: &[WorkflowBinding],
) -> Result<()> {
    let cell = cell_state(scope)?;
    let map = v8::Object::new(scope);
    for binding in workflow_bindings {
        let key =
            v8::String::new(scope, &binding.workflow).ok_or_else(|| anyhow!("workflow name"))?;
        let value =
            v8::String::new(scope, &binding.class).ok_or_else(|| anyhow!("workflow class"))?;
        map.set(scope, key.into(), value.into());
    }
    let key = v8::String::new(scope, "workflows").unwrap();
    cell.set(scope, key.into(), map.into());
    // Only when the deployment declares a workflow. The harness registers
    // `__WorkflowCell` in every isolate, so aliasing unconditionally would put
    // a class in the registry that this deployment never declared. It would be
    // inert -- `cell_configs` is built from the manifest's `do_classes` and
    // would not name it -- but "the harness registers what the deployment
    // declares" is worth keeping true rather than nearly true.
    if !workflow_bindings.is_empty() {
        alias_workflow_class(scope, cell, script_name)?;
    }
    Ok(())
}

/// `__cell.reservedClasses`: every class name the runtime supplies in this
/// isolate, so the harness's `ctx.exports` filter asks `deploy::is_reserved_class`
/// its own question instead of keeping a second copy of the answer.
///
/// The filter cannot be "skip a name beginning with `__`": a Worker may export
/// `__Helper`, and workerd lists it. Its own list is exacter: the four fleet
/// classes, plus this script's workflow class when the deployment declares a
/// workflow -- that alias is reserved by shape (`is_workflow_class`), and its
/// concrete name is only known here.
pub(super) fn inject_reserved_classes(
    scope: &mut v8::PinScope,
    script_name: &str,
    has_workflows: bool,
) -> Result<()> {
    let mut names: Vec<String> = crate::deploy::RESERVED_CLASSES
        .iter()
        .map(|name| (*name).to_string())
        .collect();
    if has_workflows {
        names.push(crate::deploy::workflow_class(script_name));
    }
    let cell = cell_state(scope)?;
    let list = v8::Array::new(scope, names.len() as i32);
    for (index, name) in names.iter().enumerate() {
        let value = v8::String::new(scope, name).ok_or_else(|| anyhow!("reserved class name"))?;
        list.set_index(scope, index as u32, value.into());
    }
    let key = v8::String::new(scope, "reservedClasses").unwrap();
    cell.set(scope, key.into(), list.into());
    Ok(())
}

/// `__cell.containers`: the classes whose objects get a `ctx.container`.
/// A class outside this map gets none, which is what the
/// `@cloudflare/containers` constructor checks.
pub(super) fn inject_containers(
    scope: &mut v8::PinScope,
    containers: &[crate::container::ContainerSpec],
) -> Result<()> {
    let cell = cell_state(scope)?;
    let map = v8::Object::new(scope);
    for spec in containers {
        let key =
            v8::String::new(scope, &spec.class_name).ok_or_else(|| anyhow!("container class"))?;
        let value = v8::Boolean::new(scope, true);
        map.set(scope, key.into(), value.into());
    }
    let key = v8::String::new(scope, "containers").unwrap();
    cell.set(scope, key.into(), map.into());
    Ok(())
}

/// Register the workflow cell class under its script-scoped name.
///
/// `harness.js` registers `__WorkflowCell` under the bare `__Workflow` at
/// install time, which is before `__cell.script` exists, so the script-scoped
/// name cannot be built there. This copies the registration across once the
/// script is known.
///
/// The bare entry stays behind and is inert: `cell_configs` is built from the
/// manifest's `do_classes`, which carries only the scoped name, so no cell can
/// start under it. Removing it would buy nothing and would leave the harness
/// and this function disagreeing about who owns the registration. Done through the V8 object API rather than a compiled
/// snippet, because this runs on every isolate load and a `Script::compile`
/// here cost ~100us per worker.
fn alias_workflow_class(
    scope: &mut v8::PinScope,
    cell: v8::Local<v8::Object>,
    script_name: &str,
) -> Result<()> {
    let alias = crate::deploy::workflow_class(script_name);
    let alias = v8::String::new(scope, &alias).ok_or_else(|| anyhow!("workflow class name"))?;
    let base = v8::String::new(scope, crate::deploy::WORKFLOW_CLASS).unwrap();
    for registry in ["classes", "doExports"] {
        let key = v8::String::new(scope, registry).unwrap();
        let table = cell
            .get(scope, key.into())
            .and_then(|value| value.to_object(scope))
            .ok_or_else(|| anyhow!("missing __cell.{registry}"))?;
        let value = table
            .get(scope, base.into())
            .ok_or_else(|| anyhow!("harness registered no {registry} entry for a workflow"))?;
        table.set(scope, alias.into(), value);
    }
    Ok(())
}

/// `__cell.kvLimits`: every bound `cello_logic::kv` declares, as data.
///
/// Injected rather than written in `harness.js` so the binding, `cello kv` and
/// deploy-time validation cannot disagree about what a valid key is. No host
/// op: a limit is data rather than a decision, so shipping the values is
/// enough, and D1 set the bar at one op with Workflows coming in under it.
///
/// Built through the V8 object API rather than by compiling a snippet, because
/// this runs on every isolate load.
pub(super) fn inject_kv_limits(scope: &mut v8::PinScope) -> Result<()> {
    let cell = cell_state(scope)?;
    let limits = v8::Object::new(scope);
    let entries = crate::kv_blob::limits();
    for (name, value) in entries.as_object().expect("kv limits are an object") {
        let key = v8::String::new(scope, name).unwrap();
        let value: v8::Local<v8::Value> = match value {
            serde_json::Value::Bool(flag) => v8::Boolean::new(scope, *flag).into(),
            other => v8::Number::new(scope, other.as_f64().expect("kv limit")).into(),
        };
        limits.set(scope, key.into(), value);
    }
    let key = v8::String::new(scope, "kvLimits").unwrap();
    cell.set(scope, key.into(), limits.into());
    Ok(())
}

/// `globalThis.Cloudflare.compatibilityFlags`. Only flags Cells actually
/// honours are listed; a flag Cells does not model is absent (falsy) rather
/// than reported as enabled.
///
/// Built through the V8 object API rather than by compiling a snippet: this
/// runs on every isolate load, and a separate `Script::compile` there cost
/// ~100us per worker.
pub(super) fn inject_compatibility_flags(scope: &mut v8::PinScope, compat: Compat) -> Result<()> {
    let context = scope.get_current_context();
    let global = context.global(scope);
    let flags = v8::Object::new(scope);
    let set_flag = |scope: &mut v8::PinScope, name: &str, value: bool| {
        let key = v8::String::new(scope, name).unwrap();
        let value = v8::Boolean::new(scope, value);
        flags.set(scope, key.into(), value.into());
    };
    set_flag(scope, "upper_case_all_http_methods", true);
    // Cells' async stream/pipe methods return rejected promises
    // rather than throwing synchronously, which is exactly the
    // behavior this flag names.
    set_flag(scope, "capture_async_api_throws", true);
    set_flag(
        scope,
        "delete_all_deletes_alarm",
        compat.delete_all_deletes_alarm,
    );
    set_flag(scope, "js_rpc", compat.js_rpc);
    set_flag(scope, "enable_request_signal", compat.request_signal);
    set_flag(
        scope,
        "pipe_to_backward_propagation",
        compat.pipe_to_backward_propagation,
    );
    set_flag(scope, "offpeak_location_hint", compat.offpeak_location_hint);
    set_flag(scope, "sqlite_vec", compat.sqlite_vec);
    set_flag(scope, "fetch_redirect_error", compat.fetch_redirect_error);
    set_flag(
        scope,
        "fetch_invalid_response_type_error",
        compat.fetch_invalid_response_type_error,
    );
    set_flag(scope, "temporal", compat.temporal);
    set_flag(
        scope,
        "nodejs_process_version_24",
        compat.nodejs_process_version_24,
    );
    set_flag(
        scope,
        "wasm_source_url_support",
        compat.wasm_source_url_support,
    );
    set_flag(scope, "new_module_registry", compat.new_module_registry);
    set_flag(scope, "nodejs_compat", compat.nodejs_compat);
    set_flag(scope, "nodejs_compat_v2", compat.nodejs_compat_v2);
    set_flag(
        scope,
        "web_socket_auto_reply_to_close",
        compat.websocket_auto_reply_to_close,
    );
    set_flag(
        scope,
        "webcrypto_modern_algorithms",
        compat.webcrypto_modern_algorithms,
    );
    set_flag(
        scope,
        "fetcher_no_get_put_delete",
        !compat.fetcher_get_put_delete,
    );
    set_flag(
        scope,
        "rpc_dispose_cancels_call",
        compat.rpc_dispose_cancels_call,
    );
    set_flag(
        scope,
        "service_binding_extra_handlers",
        compat.service_binding_extra_handlers,
    );
    set_flag(
        scope,
        "webcrypto_ed25519_spec_verify",
        compat.webcrypto_ed25519_spec_verify,
    );
    let cloudflare = v8::Object::new(scope);
    let key = v8::String::new(scope, "compatibilityFlags").unwrap();
    cloudflare.set(scope, key.into(), flags.into());
    let key = v8::String::new(scope, "Cloudflare").unwrap();
    global.set(scope, key.into(), cloudflare.into());
    Ok(())
}

/// Copy the worker's string vars into `globalThis.process.env`, in place.
///
/// Runs before the user module evaluates, so module-scope reads see the
/// same values the handler's `env` argument carries. Only string entries
/// cross: bindings are objects, and `process.env` is string-to-string.
/// Gated on the `nodejs_compat` (or explicit populate) flag — without it
/// `process.env` stays empty, as before. The object is mutated, never
/// replaced, so a `node:process` named import bound at link time stays live.
pub(super) fn populate_process_env(scope: &mut v8::PinScope, config: &WorkerConfig) -> Result<()> {
    if !config.compat.nodejs_process_env || config.vars.is_empty() {
        return Ok(());
    }
    let mut lines = String::from(
        "const __pe = __cello.__processGlobal && __cello.__processGlobal.env;\n\
         if (__pe) {\n",
    );
    for (name, value) in config.vars.as_slice() {
        // `__proto__` would run the prototype setter on `process.env`
        // instead of installing a variable; `constructor`/`prototype` would
        // shadow the inherited members. None of them is a real variable, so
        // they never cross, the same skip the loader copy applies
        // (denoland/celld#296).
        if name == "__proto__" || name == "constructor" || name == "prototype" {
            continue;
        }
        lines.push_str(&format!("__pe[{name:?}] = {value:?};\n"));
    }
    lines.push_str("}\n");
    run_internal_snippet(scope, &lines).ok_or_else(|| anyhow!("process.env install failed"))?;
    Ok(())
}

/// Copy the loader-supplied strings into `globalThis.process.env` before the
/// user module evaluates.
///
/// A loaded worker's `vars` are always empty, so `populate_process_env`
/// above copies nothing for it; its strings arrive through `loader_env`
/// instead, which `build_env` installs only after evaluation. Without this
/// step a module-scope `process.env` read misses what the handler's `env`
/// argument carries. Same gate, same string-only rule, same reserved-name
/// skip as the post-evaluation `__installLoaderEnv` copy, which stays the
/// handler-time path (denoland/celld#296).
pub(super) fn populate_loader_process_env(
    scope: &mut v8::PinScope,
    config: &WorkerConfig,
) -> Result<()> {
    let Some(env) = &config.loader_env else {
        return Ok(());
    };
    if !config.compat.nodejs_process_env {
        return Ok(());
    }
    let installer = internal_function(scope, "__installLoaderProcessEnv")?;
    let bytes = super::bytes_value(scope, env.bytes.clone())?;
    let reserved = v8::String::new(scope, crate::deploy::NODE_IDENTITY_ENV).unwrap();
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    let receiver = v8::undefined(tc).into();
    installer
        .call(tc, receiver, &[bytes, reserved.into()])
        .ok_or_else(|| anyhow!("loader process.env install: {}", exc!(tc)))?;
    Ok(())
}

pub(super) fn build_env(scope: &mut v8::PinScope, config: &WorkerConfig) -> Result<()> {
    let script_name = config.script_name.as_str();
    let bindings = config.bindings.as_slice();
    let r2_bindings = config.r2_bindings.as_slice();
    let d1_bindings = config.d1_bindings.as_slice();
    let kv_bindings = config.kv_bindings.as_slice();
    let artifacts_bindings = config.artifacts_bindings.as_slice();
    let queue_bindings = config.queue_bindings.as_slice();
    let workflow_bindings = config.workflow_bindings.as_slice();
    let vars = config.vars.as_slice();
    let services = config.services.as_slice();
    let asset_binding = config.asset_binding.as_deref();
    // call the harness: for each binding, env[bindingName] = makeNamespace(className)
    let src = {
        let mut lines = String::from("const e = __cello.__cell.env;\n");
        for (bname, cname) in bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__cell.makeNamespace({:?});\n",
                bname, cname
            ));
        }
        for (name, bucket) in r2_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeR2Bucket({:?}, {:?});\n",
                name, name, bucket
            ));
        }
        for (binding, id) in kv_bindings {
            // The cell name comes from `cello_logic::kv::cell_name`, never from
            // the harness. It carries the shard, and while there is one shard
            // that is a constant the binding must not be trusted to reproduce:
            // the name is hashed into the cell scope, so a formatting
            // disagreement would silently address a second, empty namespace
            // rather than fail. When shards outnumber one, this becomes a name
            // per shard and the choice moves here too.
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeKvNamespace({:?}, {:?});\n",
                binding,
                id,
                cello_logic::kv::cell_name(id, 0),
            ));
        }
        for binding in queue_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeQueue({:?}, {:?}, {});\n",
                binding.environment,
                binding.queue,
                cello_logic::queue::cell_name(&binding.queue),
                binding.delivery_delay,
            ));
        }
        for (name, database) in d1_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeD1Database({:?});\n",
                name, database
            ));
        }
        for (binding, namespace) in artifacts_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeArtifactsBinding({:?});\n",
                binding, namespace
            ));
        }
        for binding in workflow_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeWorkflow({:?});\n",
                binding.environment, binding.workflow
            ));
        }
        if let Some((binding, service)) = &config.ai_binding {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeAiBinding({:?});\n",
                binding, service
            ));
        }
        for binding in &config.send_email_bindings {
            let options = serde_json::json!({
                "service": binding.service,
                "destinationAddress": binding.destination_address,
                "allowedDestinationAddresses": binding.allowed_destination_addresses,
                "allowedSenderAddresses": binding.allowed_sender_addresses,
            });
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeSendEmailBinding({});\n",
                binding.environment, options
            ));
        }
        if let Some(meta) = &config.version_metadata {
            let options = serde_json::json!({
                "id": meta.id,
                "tag": meta.tag,
                "timestamp": meta.timestamp,
            });
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeVersionMetadataBinding({});\n",
                meta.environment, options
            ));
        }
        for binding in &config.oidc_tokens {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeOidcTokenBinding({:?});\n",
                binding.environment, binding.environment
            ));
        }
        for binding in &config.federated_credentials {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeFederatedCredentialBinding({:?});\n",
                binding.environment, binding.environment
            ));
        }
        for (binding, script, entrypoint) in services {
            // Empty binding names are internal service targets (an `ai` or
            // `send_email` backend) that the runtime co-hosts but does not
            // expose as an `env` binding.
            if binding.is_empty() {
                continue;
            }
            let entrypoint = match entrypoint {
                Some(name) => format!("{name:?}"),
                None => "null".to_string(),
            };
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeServiceBinding({:?}, {});\n",
                binding, script, entrypoint
            ));
        }
        for (name, value) in vars {
            lines.push_str(&format!("e[{:?}] = {:?};\n", name, value));
        }
        // The node's own identity, after every deployment binding: the one
        // per-node value a bundle may learn, read-only (denoland/celld#219).
        // Deployments cannot bind this name (see the reservation in
        // `read_project`), so the host value never shadows a binding and no
        // binding shadows it. A bundle that only needs to refuse a
        // credential minted for another region reads this, not placement:
        // every cell scope still routes through the host. Dynamically loaded
        // Workers carry no node in their config, so they get no injection:
        // their loader's props pass through as before, and
        // `__installLoaderEnv` only re-asserts the host value where the
        // isolate has one of its own.
        if !config.node.is_empty() {
            lines.push_str(&format!(
                "e[{:?}] = {:?};\n",
                crate::deploy::NODE_IDENTITY_ENV,
                config.node
            ));
        }
        if let Some(name) = asset_binding {
            lines.push_str(&format!(
                "e[{:?}] = __cello.__makeAssetsBinding({:?});\n",
                name, script_name
            ));
        }
        // One `__makeLoader()` call for each binding. Each call builds its own
        // `byName` cache, so two loaders are two namespaces, as they are in
        // workerd. Sharing one loader object between the names would merge the
        // caches and return one Worker for two different `get()` calls.
        for name in &config.loader_bindings {
            lines.push_str(&format!("e[{:?}] = __cello.__makeLoader();\n", name));
        }
        // The reserved name, for `__installLoaderEnv`'s host-wins
        // re-assertion below. One source of truth: the Rust reservation.
        lines.push_str(&format!(
            "__cello.__nodeIdentityEnv = {:?};\n",
            crate::deploy::NODE_IDENTITY_ENV,
        ));
        lines
    };
    run_internal_snippet(scope, &src).ok_or_else(|| anyhow!("env install failed"))?;
    if let Some(env) = &config.loader_env {
        let installer = internal_function(scope, "__installLoaderEnv")?;
        // A flat [script, entrypoint, props, ...] array avoids one V8 array
        // allocation for every capability that the parent transfers.
        let routes = v8::Array::new(scope, env.routes.len().saturating_mul(3) as i32);
        for (index, route) in env.routes.iter().enumerate() {
            let offset = (index * 3) as u32;
            let script = v8::String::new(scope, &route.script).unwrap();
            routes.set_index(scope, offset, script.into());
            let entrypoint: v8::Local<v8::Value> = match &route.entrypoint {
                Some(name) => v8::String::new(scope, name).unwrap().into(),
                None => v8::null(scope).into(),
            };
            routes.set_index(scope, offset + 1, entrypoint);
            let props = super::bytes_value(scope, route.props.clone())?;
            routes.set_index(scope, offset + 2, props);
        }
        let bytes = super::bytes_value(scope, env.bytes.clone())?;
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tc = &mut tc.init();
        let receiver = v8::undefined(tc).into();
        installer
            .call(tc, receiver, &[bytes, routes.into()])
            .ok_or_else(|| anyhow!("loader env install: {}", exc!(tc)))?;
    }
    Ok(())
}

/// Install the deployment-wide Queue consumer catalog and lease budget.
///
/// Every co-hosted config gets the same catalog before an isolate starts, so a
/// shared `__Queue` class cannot dispatch according to whichever producer
/// registered the class first.
pub(super) fn inject_queue_config(scope: &mut v8::PinScope, config: &WorkerConfig) -> Result<()> {
    let queue = crate::queue_policy::consumer_config(config)?;
    let source = format!(
        "const q = {queue};\n\
         const c = __cello.__cell;\n\
         c.queueConsumers = q.consumers;\n\
         c.queueLeaseDurationMs = q.leaseDurationMs;\n\
         c.queueLimits = q.limits;"
    );
    run_internal_snippet(scope, &source).ok_or_else(|| anyhow!("queue config install failed"))?;
    Ok(())
}

/// Record every exported class deriving from `WorkerEntrypoint` in
/// `__cell.entrypoints`, so a service binding with `entrypoint = "Name"` can
/// resolve it, and every export deriving from `DurableObject` in
/// `__cell.doExports`, so misrouting a DO class as a stateless entrypoint is
/// reported as such (Workerd getExportedHandler()). Every class export that
/// is not an entrypoint or a workflow also lands in `__cell.classes`, so a
/// facet can start it. Runs once per load; the check is a prototype walk, not a
/// call into user code.
pub(super) fn register_entrypoints(
    scope: &mut v8::PinScope,
    ns: v8::Local<v8::Object>,
) -> Result<()> {
    let cell = cell_state(scope)?;
    let key = v8::String::new(scope, "entrypoints").unwrap();
    let entrypoints = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing entrypoint registry"))?;
    let key = v8::String::new(scope, "objectEntrypoints").unwrap();
    let object_entrypoints = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing object-entrypoint registry"))?;
    let key = v8::String::new(scope, "doExports").unwrap();
    let do_exports = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing doExports registry"))?;
    let key = v8::String::new(scope, "classes").unwrap();
    let classes = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object class registry"))?;
    let cf = internal_object(scope, "__cf")?;
    let key = v8::String::new(scope, "WorkerEntrypoint").unwrap();
    let entrypoint_base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing WorkerEntrypoint base"))?;
    let key = v8::String::new(scope, "DurableObject").unwrap();
    let durable_base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing DurableObject base"))?;
    let key = v8::String::new(scope, "WorkflowEntrypoint").unwrap();
    let workflow_base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing WorkflowEntrypoint base"))?;
    let Some(names) = ns.get_own_property_names(scope, Default::default()) else {
        return Ok(());
    };
    let yes = v8::Boolean::new(scope, true);
    let extends = compile_fn(scope, EXTENDS_SRC)?;
    for index in 0..names.length() {
        let Some(name) = names.get_index(scope, index) else {
            continue;
        };
        let Some(value) = ns.get(scope, name) else {
            continue;
        };
        if !value.is_function() {
            // A plain-object export is Workerd's non-class entrypoint; its
            // handler functions dispatch as fn(arg, env, ctx).
            if value.is_object() {
                object_entrypoints.set(scope, name, value);
            }
            continue;
        }
        // Walk the prototype chain rather than calling anything. The walk
        // runs in JS: Reflect.getPrototypeOf honors Proxy exports (SDK shims
        // like workers-rs wrap their classes), which the host-side
        // Object::GetPrototype does not.
        if call_extends(scope, extends, value, entrypoint_base)? {
            entrypoints.set(scope, name, value);
        } else if call_extends(scope, extends, value, durable_base)? {
            do_exports.set(scope, name, yes.into());
            classes.set(scope, name, value);
        } else if !call_extends(scope, extends, value, workflow_base)? {
            // Workerd processEntrypointClass(): a class that extends none of
            // the runtime bases is a Durable Object class (missingSuperclass).
            // A loaded Worker's facet class reaches `_instance` only through
            // this registry, so without it a plain class fails with "no DO
            // class". It stays out of `doExports`: that entry grants RPC
            // without the js_rpc flag, which workerd gives only a subclass.
            classes.set(scope, name, value);
        }
    }
    Ok(())
}

/// Validate the deployment's workflow classes at load: each configured
/// `class_name` must be a module export that extends `WorkflowEntrypoint`
/// from `cloudflare:workers`, so a wrong class fails the load loudly,
/// exactly as a Durable Object export does. The per-replay resolution off
/// `__cell.workflows` and `__cf.exports` is unchanged; this checks the same
/// names once, up front, instead of erroring the first instance at run time.
pub(super) fn validate_workflow_classes(
    scope: &mut v8::PinScope,
    ns: v8::Local<v8::Object>,
    workflow_bindings: &[WorkflowBinding],
) -> Result<()> {
    if workflow_bindings.is_empty() {
        return Ok(());
    }
    let cf = internal_object(scope, "__cf")?;
    let key = v8::String::new(scope, "WorkflowEntrypoint").unwrap();
    let base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing WorkflowEntrypoint base"))?;
    let extends = compile_fn(scope, EXTENDS_SRC)?;
    for binding in workflow_bindings {
        let class_name = binding.class.as_str();
        let key = v8::String::new(scope, class_name).unwrap();
        let class = ns
            .get(scope, key.into())
            .filter(|value| !value.is_undefined())
            .ok_or_else(|| {
                anyhow!("workflow class {class_name} is not exported by the Worker module")
            })?;
        if !class.is_function() || !call_extends(scope, extends, class, base)? {
            anyhow::bail!(
                "workflow class {class_name} must extend WorkflowEntrypoint \
                 from cloudflare:workers"
            );
        }
    }
    Ok(())
}

/// `(cls, base) => base is on cls's prototype chain`, via Reflect so Proxy
/// wrappers report the prototype their handler exposes. A getPrototypeOf trap
/// also makes the chain user-controlled (a cycle, or a fresh Proxy per hop,
/// is spec-legal on an extensible target), so track visited links and cap the
/// walk rather than let it hang the load.
const EXTENDS_SRC: &str = "((cls, base) => { \
    const seen = new Set(); \
    for (let p = Reflect.getPrototypeOf(cls); p; p = Reflect.getPrototypeOf(p)) { \
        if (p === base) return true; \
        if (seen.has(p) || seen.size >= 1000) return false; \
        seen.add(p); \
    } \
    return false; })";

/// The walk crosses into user code when an export is a Proxy, so it can throw
/// (a revoked Proxy, a throwing getPrototypeOf trap). Pin a TryCatch and
/// surface that as a load error rather than misclassifying the export.
fn call_extends(
    scope: &mut v8::PinScope,
    extends: v8::Local<v8::Function>,
    class: v8::Local<v8::Value>,
    base: v8::Local<v8::Value>,
) -> Result<bool> {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let scope = &mut tc.init();
    let recv = v8::undefined(scope).into();
    match extends.call(scope, recv, &[class, base]) {
        Some(result) => Ok(result.is_true()),
        None => Err(anyhow!("inspect export prototype chain: {}", exc!(scope))),
    }
}

/// Record the node id. Every cell scope routes through the host, whichever node
/// owns it.
pub(super) fn inject_routing(scope: &mut v8::PinScope, node: &str) -> Result<()> {
    let src = format!("__cello.__cell.node = {node:?};");
    run_internal_snippet(scope, &src).ok_or_else(|| anyhow!("routing install failed"))?;
    Ok(())
}

/// Release a cell's instance and restore its id name.
///
/// The isolate-side half of taking a cell in or giving it back: taking it opens
/// the cell's storage, giving it back releases what the isolate holds and closes
/// the database, so state cannot span two epochs.
pub(super) fn adopt_cell(
    tc: &mut v8::PinScope,
    cell: &str,
    cell_storage: Option<CellStorage<'_>>,
    compat: Compat,
) -> Result<Option<i64>> {
    let owned = cell_storage.is_some();
    if let Some(cell_storage) = cell_storage {
        storage::open_at_epoch(
            cell,
            cell_storage.path,
            cell_storage.epoch,
            cell_storage.activation,
            cell_storage.replicated_wake,
            cell_storage.vfs,
            compat,
        )
        .context("cell storage open failed")?;
    }
    finish_cell_adoption(tc, cell, owned)
}

pub(super) struct EmbeddedStartup {
    pub id_sc: Vec<u8>,
    pub props_sc: Vec<u8>,
    pub path: std::path::PathBuf,
}

pub(super) fn adopt_embedded_cell(
    tc: &mut v8::PinScope,
    cell: &str,
    parent: &storage::StorageIdentity,
    name: &str,
    startup: EmbeddedStartup,
    compat: Compat,
) -> Result<Option<i64>> {
    storage::open_embedded(cell, parent, name, &startup.path, compat)
        .context("facet storage open failed")?;
    let alarm = finish_cell_adoption(tc, cell, true)?;
    let depth = parent.facet_path.len() + 1;
    // Decode in the loaded isolate and install the value directly. A JSON
    // source string flattened structured-clone types before the constructor
    // could read them, and it represented absent props as an explicit null.
    let cell_state = cell_state(tc)?;
    let configs_key = v8::String::new(tc, "facetConfigs").unwrap();
    let configs = cell_state
        .get(tc, configs_key.into())
        .and_then(|value| value.to_object(tc))
        .ok_or_else(|| anyhow!("missing facet config registry"))?;
    let config = v8::Object::new(tc);
    let id_key = v8::String::new(tc, "id").unwrap();
    let id_value =
        storage_ops::deserialize_storage_value(tc, storage::StoredValue::V8(startup.id_sc))
            .ok_or_else(|| anyhow!("decode facet identity"))?;
    config.set(tc, id_key.into(), id_value);
    let props = if startup.props_sc.is_empty() {
        v8::undefined(tc).into()
    } else {
        storage_ops::deserialize_storage_value(tc, storage::StoredValue::V8(startup.props_sc))
            .ok_or_else(|| anyhow!("decode facet props"))?
    };
    let props_key = v8::String::new(tc, "props").unwrap();
    config.set(tc, props_key.into(), props);
    let depth_key = v8::String::new(tc, "depth").unwrap();
    let depth_value = v8::Integer::new(tc, depth as i32);
    config.set(tc, depth_key.into(), depth_value.into());
    let cell_key = v8::String::new(tc, cell).unwrap();
    configs.set(tc, cell_key.into(), config.into());
    Ok(alarm)
}

fn finish_cell_adoption(tc: &mut v8::PinScope, cell: &str, owned: bool) -> Result<Option<i64>> {
    // Every cell dispatch goes out through the host and arrives as an ordinary
    // reentrant `CellJob::Fetch`. There is no same-isolate shortcut, and there
    // will not be one.
    //
    // A dispatch that ran the callee's handler inside the caller's execution
    // would skip the callee's IoContext, its input gate, and its request
    // accounting: a `blockConcurrencyWhile` held by the callee would not hold
    // off such a call. That is a different semantic, not an optimisation. The
    // nesting deadlock that first disabled the shortcut -- A calls B, B calls
    // back into A, and the stack never unwinds -- was the symptom of crossing
    // that boundary rather than the reason to avoid it.
    //
    // The script releases everything the isolate holds for this cell's
    // residency, on both edges: the give-back frees what the application left
    // behind — memory the node cannot shed, because the cell has left
    // residency — and the take-in stops state spanning two epochs, which
    // corrupts rather than leaks. `__cell.release` lives in the harness
    // because what a residency owns is decided by the maps that hold it; this
    // side only says when.
    //
    // The release loses nothing the cell needs back: `register_actor_name`
    // persists the id name before writing it here, so the take-in below reads
    // it back.
    // Call cached `__cello.__cell.release(cell)` directly instead of compiling
    // a fresh V8 script on every cell adoption and release.
    let call_cell_release = |tc: &mut v8::PinScope, target: &str| -> Result<()> {
        let release = event_hook(tc, |h| &h.cell_release)?;
        let cell_obj = cell_state(tc)?;
        let arg = v8::String::new(tc, target).unwrap();
        release
            .call(tc, cell_obj.into(), &[arg.into()])
            .ok_or_else(|| anyhow!("cell release threw"))?;
        Ok(())
    };
    call_cell_release(tc, cell).map_err(|_| anyhow!("adopt failed"))?;
    if !owned {
        // A facet of the root's own class lives in this isolate, and nothing
        // else releases it: its realm and connection would outlive the root.
        for facet in storage::embedded_facets(cell) {
            call_cell_release(tc, &facet).map_err(|_| anyhow!("release failed"))?;
            storage::close(&facet);
            crate::ws_registry::ws_close_facet(&facet, "the parent Durable Object was released");
        }
        storage::close(cell);
        return Ok(None);
    }
    let name = storage::get_actor_name(cell).context("read actor name")?;
    register_actor_name(tc, cell, name.as_deref())?;
    Ok(storage::get_alarm(cell))
}

pub(super) fn inject_storage_compatibility_with<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    internals: v8::Local<'s, v8::Object>,
    compat: Compat,
) -> Result<()> {
    let cell_key = v8::String::new(scope, "__cell").unwrap();
    let cell = internals
        .get(scope, cell_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("compatibility install failed: missing __cell"))?;
    let compat_key = v8::String::new(scope, "compat").unwrap();
    let compat_obj = cell
        .get(scope, compat_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("compatibility install failed: missing __cell.compat"))?;
    let set_bool =
        |scope: &mut v8::PinScope, obj: v8::Local<v8::Object>, name: &str, value: bool| {
            let key = v8::String::new(scope, name).unwrap();
            let val = v8::Boolean::new(scope, value);
            obj.set(scope, key.into(), val.into());
        };
    set_bool(
        scope,
        cell,
        "deleteAllDeletesAlarm",
        compat.delete_all_deletes_alarm,
    );
    let ws_max_key = v8::String::new(scope, "wsMaxMessageBytes").unwrap();
    let ws_max_val = v8::Number::new(scope, crate::ws_message::WS_MAX_MESSAGE_BYTES as f64);
    cell.set(scope, ws_max_key.into(), ws_max_val.into());

    set_bool(scope, compat_obj, "jsRpc", compat.js_rpc);
    set_bool(
        scope,
        compat_obj,
        "fetcherGetPutDelete",
        compat.fetcher_get_put_delete,
    );
    set_bool(
        scope,
        compat_obj,
        "websocketStandardBinaryType",
        compat.websocket_standard_binary_type,
    );
    set_bool(
        scope,
        compat_obj,
        "websocketStandardUrlAndExtensions",
        compat.websocket_standard_url_and_extensions,
    );
    set_bool(
        scope,
        compat_obj,
        "websocketAutoReplyToClose",
        compat.websocket_auto_reply_to_close,
    );
    set_bool(
        scope,
        compat_obj,
        "queueJsonMessages",
        compat.queue_json_messages,
    );
    set_bool(
        scope,
        compat_obj,
        "nodejsProcessEnv",
        compat.nodejs_process_env,
    );
    set_bool(
        scope,
        compat_obj,
        "pipeToBackwardPropagation",
        compat.pipe_to_backward_propagation,
    );
    set_bool(
        scope,
        compat_obj,
        "fetchRedirectError",
        compat.fetch_redirect_error,
    );
    set_bool(
        scope,
        compat_obj,
        "rpcDisposeCancelsCall",
        compat.rpc_dispose_cancels_call,
    );
    set_bool(
        scope,
        compat_obj,
        "serviceBindingExtraHandlers",
        compat.service_binding_extra_handlers,
    );
    set_bool(
        scope,
        compat_obj,
        "offpeakLocationHint",
        compat.offpeak_location_hint,
    );
    set_bool(
        scope,
        compat_obj,
        "webcryptoEd25519SpecVerify",
        compat.webcrypto_ed25519_spec_verify,
    );
    Ok(())
}

pub(super) fn inject_storage_compatibility(scope: &mut v8::PinScope, compat: Compat) -> Result<()> {
    let internals = internals(scope);
    inject_storage_compatibility_with(scope, internals, compat)
}

/// `__cell.env`, the bindings object every handler receives as its second
/// argument.
///
/// This runs per request, so both keys come from the constant table. The
/// *value* stays a live lookup: unlike the event hooks, `env` is an ordinary
/// data property that a worker's own code can replace, and holding the object
/// this returns would make the host ignore that. The saving there is one
/// property read, so the correctness question decides it.
pub(super) fn harness_env<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Value>> {
    let cell = cell_state(scope)?;
    let ek = static_key(scope, &v8_strings::ENV);
    Ok(cell.get(scope, ek.into()).unwrap())
}

pub(super) fn begin_event_context<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Value>> {
    let function = event_hook(scope, |hooks| &hooks.begin_event)?;
    let recv = v8::undefined(scope).into();
    function
        .call(scope, recv, &[])
        .ok_or_else(|| anyhow!("__beginEvent threw"))
}

pub(super) fn end_event_context<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<Option<v8::Local<'s, v8::Promise>>> {
    let function = event_hook(scope, |hooks| &hooks.end_event)?;
    let recv = v8::undefined(scope).into();
    let value = function
        .call(scope, recv, &[])
        .ok_or_else(|| anyhow!("__endEvent threw"))?;
    if value.is_null_or_undefined() {
        Ok(None)
    } else {
        Ok(Some(value.try_into().map_err(|_| {
            anyhow!("__endEvent did not return a promise")
        })?))
    }
}

// ---- module compilation + request/response marshalling ----
