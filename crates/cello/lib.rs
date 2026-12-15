// Modified by Ryuz Corp (Cello): cross-isolate RPC stubs and streams; operator token for the internal listener; per-node Workers Cache API; tenant egress policy; the full build version for --version; staged invoke modules; the hardening module; nodejs process.env population flag (upstream #296); shared TLS roots module (upstream #230).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

#![warn(clippy::disallowed_methods, clippy::disallowed_types)]

//! Effect adapters for the clean-sheet core.
//!
//! The executable owns one serial actor which is the only caller of
//! `cello_logic::on_event`. Adapter futures never borrow core state; they send
//! versioned completion events back through its mailbox.

/// Print one diagnostic line to stderr as a single write.
///
/// These lines share the stream with the tracing subscriber, and `eprintln!`
/// emits each format fragment through its own lock acquisition: a concurrent
/// tracing event can land in the middle of one, so the line an operator (or a
/// test) reads is two half messages. Holding the stderr lock across the whole
/// line keeps the two writers from interleaving inside a message.
#[macro_export]
macro_rules! diagnostic {
    ($($arg:tt)*) => {{
        let line = format!("{}\n", format_args!($($arg)*));
        let mut stderr = std::io::stderr().lock();
        let _ = std::io::Write::write_all(&mut stderr, line.as_bytes());
    }};
}

mod tokio_select;
#[doc(hidden)]
pub use tokio_select::__asyncrt_select_support;

pub mod actor;
#[cfg(all(test, cello_internal_tests))]
mod conformance_core_loop_tests {
    include!(env!("CELLO_CONFORMANCE_CORE_LOOP_TESTS"));
}
#[cfg(all(test, cello_internal_tests))]
mod conformance_facet_failure_tests {
    include!(env!("CELLO_CONFORMANCE_FACET_FAILURE_TESTS"));
}
pub mod assets;
#[cfg(not(cello_internal_tests))]
pub mod asyncrt;
// The internal test flag alone selects the simulated asyncrt, so an external
// test harness built with the flag sees the same simulated world the
// in-crate suites see. `test` must not be part of the gate:
// a dependency never has it, and the harness binary builds unflagged,
// so the shipped and harness builds keep the real asyncrt.
#[cfg(cello_internal_tests)]
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
pub mod asyncrt {
    include!(env!("CELLO_INTERNAL_ASYNCRT"));
}
#[cfg(all(test, cello_internal_tests))]
mod asyncrt_contract_tests {
    include!(env!("CELLO_INTERNAL_ASYNCRT_TESTS"));
}
pub mod bucket;
pub mod cell_cli;
pub mod cell_dispatch;
mod cell_host;
pub mod cell_runtime;
pub mod clean_reload;
pub mod cli_options;
pub mod cli_output;
pub mod container;
pub mod control_plane;
pub mod d1_cli;
pub mod dead_node_gc;
pub mod deploy;
pub mod dev;
pub mod docker;
pub mod drain_token;
pub mod egress;
pub mod engine_api;
pub mod env_vars;
#[cfg(cello_internal_tests)]
#[allow(clippy::disallowed_methods)]
#[doc(hidden)]
pub mod fault {
    include!(env!("CELLO_INTERNAL_SQLITE_FAULT"));
}
pub(crate) mod facet_streams;
pub mod fleet;
pub mod generation;
pub mod hardening;
pub mod header_bytes;
pub mod host_channels;
pub mod host_services;
pub mod http_streams;
pub mod invoke_cli;
pub mod isolate_pipe;
pub mod js;
pub mod kv_blob;
pub mod kv_cli;
pub(crate) mod local_store;
pub mod ltx_repl;
pub mod ltx_replication;
pub mod machine;
pub mod memory;
pub mod node_log;
pub(crate) mod operator_cell;
pub mod operator_token;
#[doc(hidden)]
pub mod otlp;
pub mod ownership_store;
pub mod peer_auth;
pub mod peer_failure;
pub mod peer_probe;
pub mod pool;
pub mod protocol;
pub(crate) mod queue_batching;
pub mod queue_cli;
pub mod queue_policy;
pub mod r2_cli;
pub(crate) mod r2_store;
pub mod replication;
pub mod runtime;
pub mod staged_invoke;
pub mod startup;
pub mod storage;
pub mod stub_table;
pub mod telemetry;
pub mod tls_roots;
pub mod upload_table;
pub mod version;
pub mod wake;
pub mod wake_entry;
pub mod wake_format;
pub(crate) mod wasm_builtins;
pub mod worker_cache;
pub mod ws_client;
pub mod ws_message;
pub mod ws_registry;

#[cfg(all(test, cello_internal_tests))]
mod composed_simulation {
    include!(env!("CELLO_INTERNAL_COMPOSED_SIMULATION"));
}

#[cfg(all(test, cello_internal_tests))]
mod simulation_reproduction {
    include!(env!("CELLO_INTERNAL_SIMULATION_REPRODUCTION"));
}

#[cfg(all(test, cello_internal_tests))]
mod token_lifecycle_tests {
    include!(env!("CELLO_INTERNAL_TOKEN_PROBE"));
}

#[cfg(all(test, cello_internal_tests))]
mod conformance_world_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s2_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_S2_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_o3_oracle {
    include!(env!("CELLO_CONFORMANCE_O3_ORACLE_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s5a_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_S5A_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s5c_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_S5C_TESTS"));
}

#[cfg(cello_internal_tests)]
#[allow(clippy::disallowed_methods)]
#[doc(hidden)]
pub mod conformance_sim_store {
    include!(env!("CELLO_CONFORMANCE_SIM_STORE_TESTS"));
}

#[cfg(cello_internal_tests)]
#[allow(clippy::disallowed_methods)]
#[doc(hidden)]
pub mod conformance_sim_cell_host {
    include!(env!("CELLO_CONFORMANCE_SIM_CELL_HOST_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
pub(crate) mod conformance_world_s1_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_S1_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
pub(crate) mod conformance_world_coverage {
    include!(env!("CELLO_CONFORMANCE_WORLD_COVERAGE_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s3_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_S3_TESTS"));
}

#[cfg(all(test, cello_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s5b_tests {
    include!(env!("CELLO_CONFORMANCE_WORLD_S5B_TESTS"));
}

/// Completion token for a resident-isolate reservation made by the decision
/// core. Dropping the queued/running job reports that the cell is idle again;
/// the token contains no selection or lifecycle policy of its own.
pub struct CellActivityGuard {
    finish: Option<Box<dyn FnOnce() + Send>>,
}

impl CellActivityGuard {
    pub fn new(finish: impl FnOnce() + Send + 'static) -> Self {
        Self {
            finish: Some(Box::new(finish)),
        }
    }
}

impl Drop for CellActivityGuard {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish();
        }
    }
}

/// A stateless entrypoint selected for one fetch request.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerFetchEntrypoint {
    pub name: String,
    /// The caller's `ctx.props` as V8 structured-clone bytes. An empty vector
    /// represents an omitted or `undefined` props value.
    pub props: Vec<u8>,
}

/// Resource limits selected by a Worker Loader stub for one invocation.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerInvocationLimits {
    pub cpu_ms: Option<u32>,
    pub sub_requests: Option<u32>,
}

/// One operation on a Worker entrypoint. A property read has no arguments,
/// while a call owns its complete receiver path and structured-clone payload.
pub enum WorkerRpcOperation {
    Get { path: Vec<String> },
    Call { path: Vec<String>, args: Vec<u8> },
}

pub enum WorkerJob {
    Fetch {
        queued_at: std::time::Instant,
        /// An entrypoint dispatcher target, or the direct default export when
        /// absent.
        entrypoint: Option<WorkerFetchEntrypoint>,
        invocation_limits: Option<WorkerInvocationLimits>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        request_id: Option<js::RequestId>,
        /// Receives one completed invocation report for Dynamic Worker tails.
        /// Ordinary fetches leave this empty.
        tail_report: Option<tokio::sync::oneshot::Sender<String>>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::HttpResponse>>,
    },
    Rpc {
        /// The callee request's identity, so disposing the caller's RPC
        /// promise can publish an explicit abort that ends its pending I/O.
        request_id: Option<js::RequestId>,
        entrypoint: String,
        operation: WorkerRpcOperation,
        /// The caller's `ctx.props` as V8 structured-clone bytes, the same
        /// encoding as `args`. It is empty when the caller sent none, which no
        /// encoded value can be. A Worker Loader entrypoint or a transferred
        /// Service Binding can set it.
        props: Vec<u8>,
        invocation_limits: Option<WorkerInvocationLimits>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
    Queue {
        queued_at: std::time::Instant,
        batch: js::QueueBatch,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::QueueDispatchResult>>,
    },
}

/// Temporary host seam required by the verbatim JS adapter. The runtime
/// adapter will construct the real shared Worker queue; lifecycle policy does
/// not move into this type.
/// Compatibility switches copied with the JS adapter. These are runtime
/// semantics, not lifecycle decisions.
pub fn worker_compat(metadata: &serde_json::Value) -> js::Compat {
    let flags = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array);
    let has_flag = |name: &str| {
        flags.is_some_and(|flags| {
            flags
                .iter()
                .any(|flag| flag.as_str().is_some_and(|flag| flag == name))
        })
    };
    let date = metadata
        .get("compatibility_date")
        .and_then(serde_json::Value::as_str);
    let switch = |enable: &str, disable: &str, since: &str| {
        if has_flag(enable) {
            return true;
        }
        if has_flag(disable) {
            return false;
        }
        date.is_some_and(|date| date >= since)
    };
    // Newer surface switches: an absent compatibility_date behaves as
    // workerd's newest default, so the date gate is on unless a date older
    // than `since` or the opt-out flag disables it.
    let switch_newest = |enable: &str, disable: &str, since: &str| {
        if has_flag(enable) {
            return true;
        }
        if has_flag(disable) {
            return false;
        }
        date.is_none_or(|date| date >= since)
    };
    // Workerd's nodeJsCompat / nodeJsCompatV2 pair: node builtins and bare
    // node specifier mapping are enabled by either one. An absent date uses
    // the newest date (nodeJsCompatV2's own 2026-08-04 default), while an
    // explicit no_nodejs_compat only clears nodeJsCompat unless
    // no_nodejs_compat_v2 also opts out.
    let node_js_compat = switch_newest("nodejs_compat", "no_nodejs_compat", "2026-08-04");
    let node_js_compat_v2 = if has_flag("no_nodejs_compat_v2") {
        false
    } else if has_flag("nodejs_compat_v2")
        || (node_js_compat && date.is_none_or(|date| date >= "2024-09-23"))
    {
        true
    } else {
        date.is_none_or(|date| date >= "2026-08-04")
    };
    // `$impliedByAfterDate(name = "nodeJsCompat", ...)` gates these on the
    // legacy `nodeJsCompat` field itself, not on the V2 derivative.
    let node_module_switch = |enable: &str, disable: &str, since: &str| {
        if has_flag(enable) {
            true
        } else if has_flag(disable) {
            false
        } else {
            node_js_compat && date.is_none_or(|date| date >= since)
        }
    };
    let nodejs_als = has_flag("nodejs_als") && !has_flag("no_nodejs_als");
    let enable_nodejs_fs_module = node_module_switch(
        "enable_nodejs_fs_module",
        "disable_nodejs_fs_module",
        "2025-09-15",
    );
    let enable_nodejs_os_module = node_module_switch(
        "enable_nodejs_os_module",
        "disable_nodejs_os_module",
        "2025-09-15",
    );
    js::Compat {
        offpeak_location_hint: has_flag("offpeak_location_hint") || has_flag("experimental"),
        // No compatibility_date behaves as workerd's default (the newest
        // date), so the spec behavior is on unless a date or flag opts out.
        webcrypto_ed25519_spec_verify: if has_flag("no_webcrypto_ed25519_spec_verify") {
            false
        } else if has_flag("webcrypto_ed25519_spec_verify") {
            true
        } else {
            date.is_none_or(|date| date >= "2027-01-12")
        },
        delete_all_deletes_alarm: switch(
            "delete_all_deletes_alarm",
            "delete_all_preserves_alarm",
            "2026-02-24",
        ),
        js_rpc: has_flag("js_rpc"),
        fetcher_get_put_delete: !switch(
            "fetcher_no_get_put_delete",
            "fetcher_has_get_put_delete",
            "2024-03-26",
        ),
        sqlite_vec: has_flag("sqlite_vec"),
        // A deployment with no compatibility_date behaves as workerd's
        // default (the newest date), so it gets the standard "blob" default;
        // only a date older than the implied one keeps ArrayBuffer. The
        // explicit opt-out wins either way.
        websocket_standard_binary_type: if has_flag("no_websocket_standard_binary_type") {
            false
        } else if has_flag("websocket_standard_binary_type") {
            true
        } else {
            date.is_none_or(|date| date >= "2026-03-17")
        },
        // No enable date: the standard URL/extension behavior is opt-in, and
        // the explicit legacy flag disables it.
        websocket_standard_url_and_extensions: if has_flag("websocket_legacy_url_and_extensions") {
            false
        } else {
            has_flag("websocket_standard_url_and_extensions")
        },
        websocket_auto_reply_to_close: if has_flag("web_socket_manual_reply_to_close") {
            false
        } else if has_flag("web_socket_auto_reply_to_close") {
            true
        } else {
            date.is_none_or(|date| date >= "2026-04-07")
        },
        queue_json_messages: switch("queue_json_messages", "queue_v8_messages", "2024-03-18"),
        // The release date of 0.3.0, the first version that can store the
        // text type. Workerd has no flag or date for this — it always binds
        // text — so Cello picks the date it starts matching workerd rather
        // than inventing an upstream one. A deployment with no
        // `compatibility_date` keeps INTEGER: unlike `binaryType`'s WHATWG
        // default, this type is data already in the database, so an
        // unversioned deployment must not start rewriting it.
        sql_boolean_text: switch("sql_boolean_text", "no_sql_boolean_text", "2026-11-24"),
        // The opt-out wins over both the implicit `nodejs_compat`
        // population and the explicit populate flag, matching Cloudflare's
        // `nodejs_compat_do_not_populate_process_env` (denoland/celld#296).
        nodejs_process_env: (has_flag("nodejs_compat")
            || has_flag("nodejs_compat_populate_process_env"))
            && !has_flag("nodejs_compat_do_not_populate_process_env"),
        // No compatibility_date behaves as workerd's default (the newest
        // date), so the signal fires; only an older date or the explicit
        // opt-out silences it. Upstream names: `enable_request_signal` /
        // `disable_request_signal`, default on for dates >= 2026-11-17.
        request_signal: if has_flag("disable_request_signal") {
            false
        } else if has_flag("enable_request_signal") {
            true
        } else {
            date.is_none_or(|date| date >= "2026-11-17")
        },
        // Upstream pipeToBackwardPropagation (`pipe_to_backward_propagation`
        // / `no_pipe_to_backward_propagation`), default on for dates >=
        // 2026-11-17; no compatibility_date behaves as workerd's newest date.
        pipe_to_backward_propagation: if has_flag("no_pipe_to_backward_propagation") {
            false
        } else if has_flag("pipe_to_backward_propagation") {
            true
        } else {
            date.is_none_or(|date| date >= "2026-11-17")
        },
        // Upstream names: `fetch_redirect_error` / `no_fetch_redirect_error`,
        // default on for dates >= 2026-12-22.
        fetch_redirect_error: switch(
            "fetch_redirect_error",
            "no_fetch_redirect_error",
            "2026-12-22",
        ),
        // Upstream names: `fetch_invalid_response_type_error` /
        // `fetch_invalid_response_legacy_error`. The feature has no enable date.
        fetch_invalid_response_type_error: if has_flag("fetch_invalid_response_legacy_error") {
            false
        } else {
            has_flag("fetch_invalid_response_type_error")
        },
        // Upstream `temporal` / `no_temporal`, default on for dates >=
        // 2026-12-01. Cello's V8 build already contains Temporal; exposing or
        // deleting it is the whole switch.
        temporal: switch_newest("temporal", "no_temporal", "2026-12-01"),
        // Upstream `nodejs_process_version_24` / `no_nodejs_process_version_24`,
        // default on for dates >= 2026-11-24.
        nodejs_process_version_24: switch_newest(
            "nodejs_process_version_24",
            "no_nodejs_process_version_24",
            "2026-11-24",
        ),
        nodejs_compat: node_js_compat || node_js_compat_v2,
        nodejs_compat_v2: node_js_compat_v2,
        nodejs_als,
        enable_nodejs_fs_module,
        enable_nodejs_os_module,
        // Workerd's legacy registry require() switches. `export_commonjs_default`
        // is the enable spelling, `export_commonjs_namespace` the opt-out;
        // `require_returns_default_export` / `require_returns_namespace`
        // control the no-default mutable namespace copy.
        export_commonjs_default_namespace: switch_newest(
            "export_commonjs_default",
            "export_commonjs_namespace",
            "2022-10-31",
        ),
        require_returns_default_export: switch_newest(
            "require_returns_default_export",
            "require_returns_namespace",
            "2026-01-22",
        ),
        // Workerd's legacy `noTopLevelAwaitInRequire` (enabled flag
        // `disable_top_level_await_in_require`, disable flag
        // `enable_top_level_await_in_require`), default on from 2024-12-02.
        no_top_level_await_in_require: switch_newest(
            "disable_top_level_await_in_require",
            "enable_top_level_await_in_require",
            "2024-12-02",
        ),
        // Upstream `wasm_source_url_support` / `no_wasm_source_url_support`,
        // default on for dates >= 2026-12-01.
        wasm_source_url_support: switch_newest(
            "wasm_source_url_support",
            "no_wasm_source_url_support",
            "2026-12-01",
        ),
        // Upstream `new_module_registry` / `legacy_module_registry`, default
        // on for dates >= 2026-11-17 (and an absent date). `python_workers`
        // disables the new registry at runtime (workerd io/features.h), while
        // the reported flag still reflects the configured value.
        new_module_registry: switch_newest(
            "new_module_registry",
            "legacy_module_registry",
            "2026-11-17",
        ),
        python_workers: has_flag("python_workers"),
        // Workerd's `webcrypto_modern_algorithms` has no enable date and is
        // not part of the `experimental` catch-all.
        webcrypto_modern_algorithms: has_flag("webcrypto_modern_algorithms"),
        // Upstream `rpc_dispose_cancels_call` / `no_rpc_dispose_cancels_call`,
        // default on from 2027-01-12 (Workerd compatibility-date.capnp). A
        // worker with no compatibility_date gets the newest date, like
        // workerd; the explicit opt-out wins.
        rpc_dispose_cancels_call: if has_flag("no_rpc_dispose_cancels_call") {
            false
        } else if has_flag("rpc_dispose_cancels_call") {
            true
        } else {
            date.is_none_or(|date| date >= "2027-01-12")
        },
        service_binding_extra_handlers: has_flag("service_binding_extra_handlers"),
    }
}

/// Explicit compatibility flags Cello cannot honour. They are refused at
/// deploy and worker-loader load, where the caller asked for a feature Cello
/// cannot deliver. Stored manifests are served with them inert (fleet load
/// warns) so upgrading does not brick existing deployments. A date-implied
/// flag is not refused here: workerd's gates leave these features inert for
/// Workers that never use them (for example `udp_ingress` on a fetch/DO-only
/// Worker), and refusing the date would break ordinary deploys today.
/// `wasm_esm_integration_builtins` is accepted as a flag; its unsupported
/// builtins fail at Wasm compile/link only when a module imports `wasm:*`.
const UNSUPPORTED_COMPAT_FLAGS: &[(&str, &str)] = &[
    (
        "import_defer",
        "cello does not implement deferred module evaluation",
    ),
    (
        "connect_handler_starttls",
        "cello has no inbound `connect()` handler",
    ),
    (
        "connect_handler_immediate_tls",
        "cello has no inbound `connect()` handler",
    ),
    (
        "udp_ingress",
        "cello has no inbound `connect()` handler or UDP ingress",
    ),
];

/// The explicitly listed compatibility flags Cello cannot honour.
pub fn unsupported_compat_flags(flags: &[&str]) -> Vec<(&'static str, &'static str)> {
    UNSUPPORTED_COMPAT_FLAGS
        .iter()
        .copied()
        .filter(|(name, _)| flags.contains(name))
        .collect()
}

/// Explicitly listed unsupported flags from metadata, for boot warnings.
pub fn unsupported_compat_flags_metadata(
    metadata: &serde_json::Value,
) -> Vec<(&'static str, &'static str)> {
    let flags: Vec<&str> = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array)
        .map(|flags| flags.iter().filter_map(serde_json::Value::as_str).collect())
        .unwrap_or_default();
    unsupported_compat_flags(&flags)
}

/// Refuse explicitly listed compatibility flags Cello cannot honour instead of
/// accepting them as no-ops. The date is accepted for metadata callers but
/// does not imply a refusal: date-implied behaviour is inert in Cello.
pub fn reject_unsupported_compat(_date: Option<&str>, flags: &[&str]) -> anyhow::Result<()> {
    let has_flag = |name: &str| flags.contains(&name);
    for (enable, disable) in [
        ("udp_ingress", "no_udp_ingress"),
        (
            "webcrypto_ed25519_spec_verify",
            "no_webcrypto_ed25519_spec_verify",
        ),
        (
            "websocket_standard_binary_type",
            "no_websocket_standard_binary_type",
        ),
        (
            "websocket_standard_url_and_extensions",
            "websocket_legacy_url_and_extensions",
        ),
        (
            "web_socket_auto_reply_to_close",
            "web_socket_manual_reply_to_close",
        ),
        ("sql_boolean_text", "no_sql_boolean_text"),
        (
            "pipe_to_backward_propagation",
            "no_pipe_to_backward_propagation",
        ),
        ("fetch_redirect_error", "no_fetch_redirect_error"),
        (
            "fetch_invalid_response_type_error",
            "fetch_invalid_response_legacy_error",
        ),
        ("temporal", "no_temporal"),
        ("nodejs_process_version_24", "no_nodejs_process_version_24"),
        ("wasm_source_url_support", "no_wasm_source_url_support"),
        ("new_module_registry", "legacy_module_registry"),
    ] {
        if has_flag(enable) && has_flag(disable) {
            anyhow::bail!("Compatibility flags are mutually contradictory: {enable} vs {disable}");
        }
    }
    if let Some((name, reason)) = unsupported_compat_flags(flags).first() {
        anyhow::bail!("compatibility flag `{name}` is not supported by cello: {reason}");
    }
    Ok(())
}

/// Metadata-shaped wrapper for [`reject_unsupported_compat`].
pub fn reject_unsupported_compat_metadata(metadata: &serde_json::Value) -> anyhow::Result<()> {
    let flags: Vec<&str> = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array)
        .map(|flags| flags.iter().filter_map(serde_json::Value::as_str).collect())
        .unwrap_or_default();
    let date = metadata
        .get("compatibility_date")
        .and_then(serde_json::Value::as_str);
    reject_unsupported_compat(date, &flags)
}

#[cfg(test)]
mod compat_tests {
    use super::*;

    fn metadata(date: Option<&str>, flags: &[&str]) -> serde_json::Value {
        let mut metadata = serde_json::Map::new();
        if let Some(date) = date {
            metadata.insert("compatibility_date".into(), serde_json::json!(date));
        }
        if !flags.is_empty() {
            metadata.insert("compatibility_flags".into(), serde_json::json!(flags));
        }
        serde_json::Value::Object(metadata)
    }

    #[test]
    fn binary_type_default_follows_date_flags_and_absence() {
        let binary_type = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).websocket_standard_binary_type
        };
        // The implied date is exclusive: the day before keeps ArrayBuffer.
        assert!(!binary_type(Some("2026-03-16"), &[]));
        assert!(binary_type(Some("2026-03-17"), &[]));
        // No compatibility_date behaves as workerd's default (the newest).
        assert!(binary_type(None, &[]));
        // Explicit flags win in both directions, and the opt-out wins even
        // when the date would imply the flag.
        assert!(binary_type(
            Some("2026-01-01"),
            &["websocket_standard_binary_type"]
        ));
        assert!(!binary_type(
            Some("2026-11-01"),
            &["no_websocket_standard_binary_type"]
        ));
        assert!(!binary_type(None, &["no_websocket_standard_binary_type"]));
    }

    #[test]
    fn websocket_auto_reply_follows_date_flags_and_absence() {
        let auto = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).websocket_auto_reply_to_close
        };
        // The date gate is inclusive from workerd's 2026-04-07 enable date.
        assert!(!auto(Some("2026-04-06"), &[]));
        assert!(auto(Some("2026-04-07"), &[]));
        assert!(auto(None, &[]));
        // Explicit flags win in both directions.
        assert!(auto(
            Some("2025-01-01"),
            &["web_socket_auto_reply_to_close"]
        ));
        assert!(!auto(
            Some("2026-11-01"),
            &["web_socket_manual_reply_to_close"]
        ));
    }

    #[test]
    fn websocket_standard_url_flag_is_opt_in_with_legacy_disable() {
        let standard = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).websocket_standard_url_and_extensions
        };
        assert!(standard(
            Some("2026-11-01"),
            &["websocket_standard_url_and_extensions"]
        ));
        assert!(standard(None, &["websocket_standard_url_and_extensions"]));
        assert!(!standard(Some("2026-11-01"), &[]));
        assert!(!standard(Some("2027-01-01"), &[]));
        assert!(!standard(None, &[]));
        assert!(!standard(
            Some("2026-11-01"),
            &["websocket_legacy_url_and_extensions"]
        ));
        assert!(!standard(
            Some("2027-01-01"),
            &[
                "websocket_standard_url_and_extensions",
                "websocket_legacy_url_and_extensions"
            ]
        ));
    }

    #[test]
    fn sql_boolean_text_follows_date_flags_and_absence() {
        let boolean_text = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).sql_boolean_text
        };
        // The gate's date is inclusive: the day before keeps INTEGER.
        assert!(!boolean_text(Some("2026-11-23"), &[]));
        assert!(boolean_text(Some("2026-11-24"), &[]));
        assert!(boolean_text(Some("2027-01-01"), &[]));
        // No compatibility_date keeps INTEGER: existing rows hold 1/0, so an
        // unversioned deployment must not change the type it writes.
        assert!(!boolean_text(None, &[]));
        // Either explicit flag wins over the date, in both directions.
        assert!(boolean_text(Some("2026-11-01"), &["sql_boolean_text"]));
        assert!(!boolean_text(Some("2027-01-01"), &["no_sql_boolean_text"]));
        assert!(!boolean_text(None, &["no_sql_boolean_text"]));
    }

    #[test]
    fn pipe_to_backward_propagation_follows_date_flags_and_absence() {
        let backward = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).pipe_to_backward_propagation
        };
        assert!(!backward(Some("2026-11-16"), &[]));
        assert!(backward(Some("2026-11-17"), &[]));
        assert!(backward(Some("2027-01-01"), &[]));
        assert!(backward(None, &[]));
        assert!(backward(
            Some("2026-11-01"),
            &["pipe_to_backward_propagation"]
        ));
        assert!(!backward(
            Some("2027-01-01"),
            &["no_pipe_to_backward_propagation"]
        ));
        assert!(!backward(None, &["no_pipe_to_backward_propagation"]));
    }

    #[test]
    fn fetch_redirect_error_follows_date_flags_and_absence() {
        let redirect = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).fetch_redirect_error
        };
        assert!(!redirect(Some("2026-12-21"), &[]));
        assert!(redirect(Some("2026-12-22"), &[]));
        assert!(redirect(Some("2027-01-01"), &[]));
        // No compatibility date keeps the legacy rejection.
        assert!(!redirect(None, &[]));
        assert!(redirect(Some("2026-11-01"), &["fetch_redirect_error"]));
        assert!(!redirect(Some("2027-01-01"), &["no_fetch_redirect_error"]));
        assert!(!redirect(None, &["no_fetch_redirect_error"]));
    }

    #[test]
    fn fetch_invalid_response_type_error_follows_flags() {
        let type_error = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).fetch_invalid_response_type_error
        };
        assert!(!type_error(Some("2027-01-01"), &[]));
        assert!(!type_error(None, &[]));
        assert!(type_error(
            Some("2026-11-01"),
            &["fetch_invalid_response_type_error"]
        ));
        assert!(!type_error(
            None,
            &[
                "fetch_invalid_response_type_error",
                "fetch_invalid_response_legacy_error"
            ]
        ));
    }

    #[test]
    fn request_signal_follows_date_flags_and_absence() {
        let signal = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).request_signal
        };
        // Upstream `enable_request_signal`, default on for dates >=
        // 2026-11-17: the day before stays silent.
        assert!(!signal(Some("2026-11-16"), &[]));
        assert!(signal(Some("2026-11-17"), &[]));
        assert!(signal(Some("2027-01-01"), &[]));
        // No compatibility_date behaves as workerd's default (the newest
        // date), so the signal fires.
        assert!(signal(None, &[]));
        // Either explicit flag wins over the date, in both directions.
        assert!(signal(Some("2026-11-01"), &["enable_request_signal"]));
        assert!(!signal(Some("2027-01-01"), &["disable_request_signal"]));
        assert!(!signal(None, &["disable_request_signal"]));
    }

    #[test]
    fn temporal_follows_date_flags_and_absence() {
        let temporal =
            |date: Option<&str>, flags: &[&str]| worker_compat(&metadata(date, flags)).temporal;
        assert!(!temporal(Some("2026-11-30"), &[]));
        assert!(temporal(Some("2026-12-01"), &[]));
        assert!(temporal(Some("2027-01-01"), &[]));
        assert!(temporal(None, &[]));
        assert!(temporal(Some("2026-11-01"), &["temporal"]));
        assert!(!temporal(Some("2027-01-01"), &["no_temporal"]));
        assert!(!temporal(None, &["no_temporal"]));
    }

    #[test]
    fn process_version_24_follows_date_flags_and_absence() {
        let node24 = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).nodejs_process_version_24
        };
        assert!(!node24(Some("2026-11-23"), &[]));
        assert!(node24(Some("2026-11-24"), &[]));
        assert!(node24(Some("2027-01-01"), &[]));
        assert!(node24(None, &[]));
        assert!(node24(Some("2026-11-01"), &["nodejs_process_version_24"]));
        assert!(!node24(
            Some("2027-01-01"),
            &["no_nodejs_process_version_24"]
        ));
        assert!(!node24(None, &["no_nodejs_process_version_24"]));
    }

    #[test]
    fn wasm_source_url_follows_date_flags_and_absence() {
        let wasm_url = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).wasm_source_url_support
        };
        assert!(!wasm_url(Some("2026-11-30"), &[]));
        assert!(wasm_url(Some("2026-12-01"), &[]));
        assert!(wasm_url(Some("2027-01-01"), &[]));
        assert!(wasm_url(None, &[]));
        assert!(wasm_url(Some("2026-11-01"), &["wasm_source_url_support"]));
        assert!(!wasm_url(
            Some("2027-01-01"),
            &["no_wasm_source_url_support"]
        ));
        assert!(!wasm_url(None, &["no_wasm_source_url_support"]));
    }

    #[test]
    fn new_module_registry_follows_date_flags_and_absence() {
        let new_registry = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).new_module_registry
        };
        assert!(!new_registry(Some("2026-11-16"), &[]));
        assert!(new_registry(Some("2026-11-17"), &[]));
        assert!(new_registry(Some("2027-01-01"), &[]));
        assert!(new_registry(None, &[]));
        assert!(new_registry(Some("2026-11-01"), &["new_module_registry"]));
        assert!(!new_registry(
            Some("2027-01-01"),
            &["legacy_module_registry"]
        ));
        assert!(!new_registry(None, &["legacy_module_registry"]));

        let python = worker_compat(&metadata(Some("2026-12-14"), &["python_workers"]));
        assert!(python.new_module_registry);
        assert!(!python.new_module_registry_enabled());
        let enabled = worker_compat(&metadata(Some("2026-12-14"), &[]));
        assert!(enabled.new_module_registry);
        assert!(enabled.new_module_registry_enabled());
    }

    #[test]
    fn node_compat_and_legacy_require_switches_follow_workerd() {
        let compat = |date: Option<&str>, flags: &[&str]| worker_compat(&metadata(date, flags));
        assert!(compat(Some("2026-12-14"), &[]).nodejs_compat);
        assert!(compat(None, &[]).nodejs_compat);
        assert!(!compat(Some("2026-08-03"), &[]).nodejs_compat);
        assert!(compat(Some("2026-08-03"), &["nodejs_compat"]).nodejs_compat);
        assert!(compat(Some("2026-12-14"), &["no_nodejs_compat"]).nodejs_compat);
        assert!(
            !compat(
                Some("2026-12-14"),
                &["no_nodejs_compat", "no_nodejs_compat_v2"]
            )
            .nodejs_compat
        );
        // nodeJsCompatV2 is implied by nodeJsCompat from 2024-09-23 and is
        // on by date from 2026-08-04; nodejs_als is its own gate.
        let compat_2024 = compat(Some("2024-01-01"), &["nodejs_compat"]);
        assert!(compat_2024.nodejs_compat);
        assert!(!compat_2024.nodejs_compat_v2);
        assert!(!compat_2024.enable_nodejs_fs_module);
        assert!(!compat_2024.enable_nodejs_os_module);
        let compat_2024_09_22 = compat(Some("2024-09-22"), &["nodejs_compat"]);
        assert!(!compat_2024_09_22.nodejs_compat_v2);
        let compat_2024_09_23 = compat(Some("2024-09-23"), &["nodejs_compat"]);
        assert!(compat_2024_09_23.nodejs_compat_v2);
        assert!(!compat_2024_09_23.enable_nodejs_fs_module);
        assert!(!compat_2024_09_23.enable_nodejs_os_module);
        let fs_flag = compat(
            Some("2024-01-01"),
            &["nodejs_compat", "enable_nodejs_fs_module"],
        );
        assert!(fs_flag.enable_nodejs_fs_module);
        assert!(!fs_flag.enable_nodejs_os_module);
        let compat_2025_09_14 = compat(Some("2025-09-14"), &["nodejs_compat"]);
        assert!(!compat_2025_09_14.enable_nodejs_fs_module);
        assert!(!compat_2025_09_14.enable_nodejs_os_module);
        let compat_2025_09_15 = compat(Some("2025-09-15"), &["nodejs_compat"]);
        assert!(compat_2025_09_15.enable_nodejs_fs_module);
        assert!(compat_2025_09_15.enable_nodejs_os_module);
        let v2_only = compat(Some("2025-09-15"), &["nodejs_compat_v2"]);
        assert!(v2_only.nodejs_compat_v2);
        assert!(!v2_only.enable_nodejs_fs_module);
        assert!(!v2_only.enable_nodejs_os_module);
        let fs_disabled = compat(Some("2026-12-14"), &["disable_nodejs_fs_module"]);
        assert!(!fs_disabled.enable_nodejs_fs_module);
        assert!(fs_disabled.enable_nodejs_os_module);
        let als = compat(Some("2024-01-01"), &["nodejs_als"]);
        assert!(als.nodejs_als);
        assert!(!als.nodejs_compat);
        assert!(!als.nodejs_compat_v2);
        assert!(!compat(Some("2024-01-01"), &["nodejs_als", "no_nodejs_als"]).nodejs_als);
        assert!(compat_2024_09_23.node_module_allowed("node:util"));
        assert!(!compat_2024_09_23.node_module_allowed("node:fs"));
        assert!(fs_flag.node_module_allowed("node:fs"));
        assert!(fs_flag.node_module_allowed("node:fs/promises"));
        assert!(als.node_module_allowed("node:async_hooks"));
        assert!(!als.node_module_allowed("node:util"));
        assert!(compat(Some("2024-01-01"), &[]).node_module_allowed("node:process"));
        assert!(!compat_2024_09_23.node_module_allowed("node:os"));

        let require_flags = compat(
            Some("2026-12-14"),
            &["export_commonjs_namespace", "require_returns_namespace"],
        );
        assert!(!require_flags.export_commonjs_default_namespace);
        assert!(!require_flags.require_returns_default_export);
        assert!(compat(Some("2026-01-01"), &[]).export_commonjs_default_namespace);
        assert!(compat(Some("2026-01-21"), &[]).export_commonjs_default_namespace);
        assert!(!compat(Some("2026-01-21"), &[]).require_returns_default_export);
        assert!(compat(Some("2026-01-22"), &[]).require_returns_default_export);

        assert!(!compat(Some("2024-12-01"), &[]).no_top_level_await_in_require);
        assert!(compat(Some("2024-12-02"), &[]).no_top_level_await_in_require);
        assert!(
            !compat(Some("2026-12-14"), &["enable_top_level_await_in_require"])
                .no_top_level_await_in_require
        );
    }

    #[test]
    fn service_binding_extra_handlers_is_explicit_and_default_off() {
        let extra = |flags: &[&str]| {
            worker_compat(&metadata(Some("2027-02-01"), flags)).service_binding_extra_handlers
        };
        assert!(!extra(&[]));
        assert!(!extra(&["rpc_dispose_cancels_call"]));
        assert!(extra(&["service_binding_extra_handlers"]));
    }

    #[test]
    fn rpc_dispose_cancels_call_follows_date_flags_and_absence() {
        let cancels = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).rpc_dispose_cancels_call
        };
        assert!(!cancels(Some("2027-01-11"), &[]));
        assert!(cancels(Some("2027-01-12"), &[]));
        assert!(cancels(Some("2027-02-01"), &[]));
        // No compatibility_date behaves as workerd's default (the newest),
        // so the flag is off only explicitly or on an older date.
        assert!(cancels(None, &[]));
        assert!(cancels(Some("2026-12-14"), &["rpc_dispose_cancels_call"]));
        assert!(!cancels(
            Some("2027-02-01"),
            &["no_rpc_dispose_cancels_call"]
        ));
        assert!(!cancels(None, &["no_rpc_dispose_cancels_call"]));
    }

    #[test]
    fn offpeak_location_hint_and_ed25519_spec_verify_follow_flags_and_date() {
        let compat = worker_compat(&metadata(None, &["offpeak_location_hint"]));
        assert!(compat.offpeak_location_hint);
        assert!(worker_compat(&metadata(None, &["experimental"])).offpeak_location_hint);
        assert!(!worker_compat(&metadata(Some("2026-12-11"), &[])).offpeak_location_hint);
        let spec = |date: Option<&str>, flags: &[&str]| {
            worker_compat(&metadata(date, flags)).webcrypto_ed25519_spec_verify
        };
        assert!(!spec(Some("2027-01-11"), &[]));
        assert!(spec(Some("2027-01-12"), &[]));
        assert!(spec(Some("2026-12-11"), &["webcrypto_ed25519_spec_verify"]));
        assert!(!spec(
            Some("2027-01-12"),
            &["no_webcrypto_ed25519_spec_verify"]
        ));
        // No compatibility_date is the newest date, so the spec path is on.
        assert!(spec(None, &[]));
        assert!(!spec(None, &["no_webcrypto_ed25519_spec_verify"]));
    }

    #[test]
    fn unsupported_compat_flags_are_refused() {
        for flag in [
            "import_defer",
            "connect_handler_starttls",
            "connect_handler_immediate_tls",
            "udp_ingress",
        ] {
            let error = reject_unsupported_compat(None, &[flag])
                .expect_err("unsupported flag must be refused");
            assert!(
                error.to_string().contains(flag) && error.to_string().contains("not supported"),
                "{error}"
            );
        }
        // Date-implied and omitted-date flags are inert, not refused: the
        // date gate must not break ordinary fetch/DO Workers (P0).
        reject_unsupported_compat(None, &[]).expect("dateless Workers are accepted");
        reject_unsupported_compat(Some("2026-12-16"), &[])
            .expect("the udp_ingress enable date is accepted when implied");
        reject_unsupported_compat(Some("2026-12-16"), &["no_udp_ingress"])
            .expect("the explicit opt-out is accepted");
        reject_unsupported_compat(
            Some("2027-01-12"),
            &[
                "webcrypto_ed25519_spec_verify",
                "offpeak_location_hint",
                "wasm_esm_integration_builtins",
            ],
        )
        .expect("implemented and opt-in flags are accepted");
        let error = reject_unsupported_compat(None, &["temporal", "no_temporal"])
            .expect_err("contradictory flags are refused on the metadata path too");
        assert!(
            error.to_string().contains("mutually contradictory"),
            "{error}"
        );
        let error = reject_unsupported_compat(None, &["udp_ingress", "no_udp_ingress"])
            .expect_err("contradictory udp flags are refused");
        assert!(
            error.to_string().contains("mutually contradictory"),
            "{error}"
        );
        let error = reject_unsupported_compat(
            None,
            &[
                "webcrypto_ed25519_spec_verify",
                "no_webcrypto_ed25519_spec_verify",
            ],
        )
        .expect_err("contradictory flags are refused");
        assert!(
            error.to_string().contains("mutually contradictory"),
            "{error}"
        );
    }
}
