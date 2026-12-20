// Modified by Ryuz Corp (Cello): D1 export operator-ingress marker; ported from meln1k/cello: report wake coverage after maintenance (e6cb9a3); shared-cell compat union; WebSocket join tokens; post-response background budget (upstream #275); nodejs process.env population flag (upstream #296).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Engine-neutral types and helpers that the cell runtimes and the host
//! share. Nothing here touches V8; `crate::js`, `crate::runtime` and
//! `crate::pool` re-export every item at its old path.
use crate::ws_registry::WorkerWebSocket;
use anyhow::Result;
use cello_logic::isolate::Refusal;
use std::cell::RefCell;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

/// Bare Node builtin specifiers that the bundler leaves for the runtime.
/// Root entries also match subpaths in esbuild and in module resolution.
pub(crate) const BARE_NODE_BUILTINS: &[&str] = &[
    "assert",
    "async_hooks",
    "buffer",
    "child_process",
    "cluster",
    "constants",
    "crypto",
    "dgram",
    "diagnostics_channel",
    "dns",
    "events",
    "fs",
    "fs/promises",
    "http",
    "http2",
    "https",
    "inspector",
    "module",
    "net",
    "os",
    "path",
    "perf_hooks",
    "process",
    "punycode",
    "querystring",
    "readline",
    "sqlite",
    "stream",
    "string_decoder",
    "timers",
    "tls",
    "tty",
    "url",
    "util",
    "util/types",
    "v8",
    "vm",
    "worker_threads",
    "zlib",
];

pub type RequestId = u128;

/// Allocate an id for an ingress or service-binding request so it can be
/// aborted mid-flight.
pub fn next_request_id() -> RequestId {
    next_do_request_id()
}

static NEXT_DO_REQUEST_ID: AtomicU64 = AtomicU64::new(1);
static DO_REQUEST_PROCESS_PREFIX: OnceLock<u64> = OnceLock::new();

#[doc(hidden)]
pub fn next_do_request_id() -> RequestId {
    let prefix = *DO_REQUEST_PROCESS_PREFIX.get_or_init(|| {
        let mut bytes = [0; 8];
        getrandom::fill(&mut bytes).expect("OS random source unavailable");
        u64::from_ne_bytes(bytes)
    });
    let sequence = NEXT_DO_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
    (u128::from(prefix) << 64) | u128::from(sequence)
}

pub fn request_id_string(request_id: RequestId) -> String {
    format!("{request_id:032x}")
}

pub fn parse_request_id(value: &str) -> Option<RequestId> {
    u128::from_str_radix(value, 16).ok()
}

/// An RPC payload crossing the host boundary. JS stubs marshal by V8
/// structured clone (`V8`), and legacy callers use the JSON envelope (`Json`).
/// `__dispatchRpc` answers in the flavor it was asked in.
pub enum RpcData {
    Json(String),
    V8(bytes::Bytes),
}

pub type HttpChunkStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<Vec<u8>, String>> + Send>>;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WsTarget {
    pub id: u64,
    pub scope: String,
    /// A parked tunneled 101 on the calling node (`peer_tunnel::splice`).
    /// The id is meaningful only in the process that parked it, but it must
    /// survive the isolate round trip, so it serializes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel: Option<u64>,
    /// The single-use token that proves the holder may join this target:
    /// minted by the host when a 101 carrying it is serialized for a caller,
    /// consumed by the join (or by the next serialization). Absent on targets
    /// the responder accepted itself, which ownership alone proves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind: Option<u64>,
}

pub enum HttpResponseWebSocket {
    Cell(WsTarget),
    Worker(WorkerWebSocket),
}

pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
    /// A response body forwarded without materializing it in memory.
    pub stream: Option<HttpChunkStream>,
    pub headers: Vec<(String, String)>,
    /// The one WebSocket target that owns this response, if it is an upgrade.
    pub websocket: Option<HttpResponseWebSocket>,
    /// The cell's committed-write position after the handler ran, for a local
    /// Durable Object request. The shell gates the response on durability when
    /// this advanced past the cell's last seen position. `None` for responses
    /// with no cell storage (Worker, asset, or proxied remote).
    pub write_position: Option<u64>,
    /// The position the answer observed above the cell's published baseline
    /// when the handler did not write, so the shell can hold a read-only
    /// response behind the proof of another handler's commit. `None` when the
    /// cell holds no handler write, or the response has no cell storage.
    pub observed_position: Option<u64>,
}

/// The encoding that the queue producer selected for one message body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueContentType {
    Text,
    Bytes,
    Json,
    V8,
}

impl QueueContentType {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Bytes => "bytes",
            Self::Json => "json",
            Self::V8 => "v8",
        }
    }
}

/// One message handed from a queue cell to a consumer isolate.
pub struct QueueMessage {
    pub id: String,
    pub timestamp_ms: i64,
    pub body: Vec<u8>,
    pub content_type: QueueContentType,
    pub attempts: u16,
}

/// The queue state observed when a cell leases a batch.
pub struct QueueMetrics {
    pub backlog_count: f64,
    pub backlog_bytes: f64,
    pub oldest_message_timestamp_ms: Option<i64>,
}

/// One leased batch handed to the stateless isolate pool.
pub struct QueueBatch {
    pub queue: String,
    pub messages: Vec<QueueMessage>,
    pub metrics: QueueMetrics,
}

/// The batch-wide retry decision made by a queue handler.
#[derive(Debug, Eq, PartialEq)]
pub struct QueueRetryBatch {
    pub retry: bool,
    pub delay_seconds: Option<i32>,
}

/// An explicit retry decision made for one message.
#[derive(Debug, Eq, PartialEq)]
pub struct QueueRetryMessage {
    pub msg_id: String,
    pub delay_seconds: Option<i32>,
}

/// How the queue handler itself completed. Infrastructure failures still use
/// the outer `Result`, so a handler exception can preserve earlier acks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueOutcome {
    Ok,
    Exception,
}

/// The handler outcome and the settlement instructions it made before return.
#[derive(Debug, Eq, PartialEq)]
pub struct QueueDispatchResult {
    pub outcome: QueueOutcome,
    pub error: Option<String>,
    pub ack_all: bool,
    pub retry_batch: QueueRetryBatch,
    pub explicit_acks: Vec<String>,
    pub retry_messages: Vec<QueueRetryMessage>,
}

/// A cell event that the runtime refuses before application code starts.
///
/// The type survives the Rust RPC path. Its display text also survives the V8
/// promise boundary, so the public ingress can restore the HTTP overload
/// contract after a Worker forwards the refusal.
#[doc(hidden)]
#[derive(Debug)]
pub struct CellOverloaded;

/// The V8 promise boundary preserves only an error string. Keep the public
/// overload phrase so a Worker can classify a caught Queue producer refusal.
/// Also include an opaque marker so unrelated application text cannot restore
/// an HTTP overload response, and keep the producer and ingress checks on one
/// value. The marker crosses nodes inside peer-forwarded errors, so its
/// spelling is frozen at the new value: every node of a fleet runs the
/// same binary, and a mixed celld/cello fleet is unsupported. Upgrading
/// means stopping all celld nodes, then starting cello on the same
/// bucket. See `docs/compatibility.md`.
#[doc(hidden)]
pub const CELL_OVERLOAD_ERROR_MARKER: &str =
    "cello-internal-cell-overload-7ec38c64-12d7-4ddc-9e77-b63f9dc14130";

impl std::fmt::Display for CellOverloaded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "cell overload: admission refused ({CELL_OVERLOAD_ERROR_MARKER})"
        )
    }
}

impl std::error::Error for CellOverloaded {}

/// Per-worker compatibility switches, derived from the manifest's
/// compatibility date and flags (Workerd compatibility-date.capnp). `Default`
/// leaves the newer gates off, except the Node compatibility switches, which
/// preserve the baseline used by unit tests; production derives real values
/// in `main`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Compat {
    pub delete_all_deletes_alarm: bool,
    /// `js_rpc`: RPC on a Durable Object class that does not extend
    /// `DurableObject` (Workerd worker-rpc.c++ getTargetInfo()).
    pub js_rpc: bool,
    /// `fetcher_has_get_put_delete` (off = `fetcher_no_get_put_delete`,
    /// default on for dates >= 2024-03-26): the deprecated `get()`/`put()`/
    /// `delete()` HTTP helpers on stubs (Workerd http.c++ Fetcher).
    pub fetcher_get_put_delete: bool,
    /// `sqlite_vec`: expose the pre-v1 sqlite-vec extension to SQLite-backed
    /// Durable Objects. This switch is explicit and has no date default.
    pub sqlite_vec: bool,
    /// `websocket_standard_binary_type`: `binaryType` defaults to `"blob"` and
    /// a binary message arrives as a `Blob`, per the WHATWG default. Without
    /// it cello keeps the historical `"arraybuffer"`.
    pub websocket_standard_binary_type: bool,
    /// `websocket_standard_url_and_extensions`: the WebSocket constructor
    /// parses its URL with the WHATWG parser, maps `http:`/`https:` to
    /// `ws:`/`wss:`, reports the serialized URL, compares protocols
    /// case-insensitively, and leaves unselected `protocol`/`extensions` as
    /// `""` after open. `websocket_legacy_url_and_extensions` opts out.
    pub websocket_standard_url_and_extensions: bool,
    /// `web_socket_auto_reply_to_close` (default on for dates >= 2026-04-07):
    /// a received Close frame is answered automatically and the close event
    /// sees `readyState` CLOSED. `web_socket_manual_reply_to_close` (or an
    /// earlier date) leaves the socket CLOSING until the application answers
    /// with `close()`. `accept({ allowHalfOpen })` overrides it per socket.
    pub websocket_auto_reply_to_close: bool,
    /// `sql_boolean_text`: a `true`/`false` bind into Durable Object SQL is
    /// stored as the TEXT `'true'`/`'false'`, which is what workerd stores.
    /// Without it — a compatibility date before 2026-11-24, or none — the
    /// bind stays INTEGER `1`/`0`, the type Cello wrote before that date.
    pub sql_boolean_text: bool,
    /// Queue bodies default to JSON on compatibility dates after 2024-03-18;
    /// older deployments retain the V8 structured-clone default.
    pub queue_json_messages: bool,
    /// `nodejs_compat` (or the explicit `nodejs_compat_populate_process_env`):
    /// worker vars populate the `node:process` object's `env`. Without it
    /// `process.env` stays empty, as before.
    /// `nodejs_compat_do_not_populate_process_env` opts back out: with it set,
    /// no vars populate `process.env`, whichever enable flag is present.
    pub nodejs_process_env: bool,
    /// `enable_request_signal` (default on for dates >= 2026-11-17):
    /// a client disconnect aborts the incoming request's `signal`, as
    /// workerd aborts it. Without it — a compatibility date before
    /// 2026-11-17 — the signal stays silent while every await still
    /// settles normally. The explicit `disable_request_signal` opts out
    /// whichever date is set.
    pub request_signal: bool,
    /// `pipe_to_backward_propagation` (default on for dates >= 2026-11-17):
    /// `pipeTo()`/`pipeThrough()` reject with the destination's error or
    /// cancel reason, once the source cancel settles, instead of resolving
    /// `done`; a failed source cancel becomes the rejection.
    /// `no_pipe_to_backward_propagation` opts out.
    pub pipe_to_backward_propagation: bool,
    /// `fetch_redirect_error` (default on for dates >= 2026-12-22):
    /// `Request` accepts `redirect: "error"` and `fetch()` rejects a redirect
    /// status with a `TypeError` instead of following it. Without it, and
    /// before the date, constructing such a Request throws. The
    /// `no_fetch_redirect_error` flag opts out whichever date is set.
    pub fetch_redirect_error: bool,
    /// `fetch_invalid_response_type_error`: malformed response heads and
    /// failed connections reject `fetch()` with a `TypeError` instead of an
    /// `Error`. `fetch_invalid_response_legacy_error` opts back out; there is
    /// no enable date.
    pub fetch_invalid_response_type_error: bool,
    /// `temporal` (default on for dates >= 2026-12-01): expose V8's temporal
    /// implementation as the `Temporal` global and
    /// `Date.prototype.toTemporalInstant`. Without it both are deleted before
    /// user code runs, as workerd does.
    pub temporal: bool,
    /// `nodejs_process_version_24` (default on for dates >= 2026-11-24):
    /// `process.version` and `process.versions.node` report workerd's Node.js
    /// 24 identity (`v24.22.2` / `24.22.2`) instead of Node.js 22.
    pub nodejs_process_version_24: bool,
    /// Workerd's effective Node.js compatibility surface (`nodeJsCompat ||
    /// nodeJsCompatV2`): node builtins resolve and bare node specifiers map
    /// to `node:` URLs only when this is on. No compatibility_date behaves as
    /// workerd's newest date.
    pub nodejs_compat: bool,
    /// Workerd's `nodeJsCompatV2` switch (implied by `nodeJsCompat` for dates
    /// on or after 2024-09-23, default on for dates on or after 2026-08-04):
    /// bare Node builtins map to `node:` URLs and the Node globals (`process`,
    /// `Buffer`, `global`, `setImmediate`/`clearImmediate`) are exposed.
    pub nodejs_compat_v2: bool,
    /// `nodejs_als` / `no_nodejs_als`: expose `node:async_hooks` even when
    /// Node compatibility is otherwise off.
    pub nodejs_als: bool,
    /// `enable_nodejs_fs_module` / `disable_nodejs_fs_module` (implied by
    /// `nodeJsCompat` for dates on or after 2025-09-15): whether `node:fs`
    /// itself resolves. `node:fs/promises` does not require this switch.
    pub enable_nodejs_fs_module: bool,
    /// `enable_nodejs_os_module` / `disable_nodejs_os_module` (implied by
    /// `nodeJsCompat` for dates on or after 2025-09-15): whether `node:os`
    /// resolves.
    pub enable_nodejs_os_module: bool,
    /// `export_commonjs_default_namespace` (`export_commonjs_default` on,
    /// `export_commonjs_namespace` off; default on from 2022-10-31): legacy
    /// `require()` of an ES module returns its `default` export instead of
    /// the module namespace. The new registry ignores this flag.
    pub export_commonjs_default_namespace: bool,
    /// `require_returns_default_export` (`require_returns_default_export`
    /// on, `require_returns_namespace` off; default on from 2026-01-22):
    /// when `export_commonjs_default_namespace` is off, legacy `require()`
    /// returns the default export if present, else a mutable namespace copy.
    pub require_returns_default_export: bool,
    /// `no_top_level_await_in_require`
    /// (`disable_top_level_await_in_require` on,
    /// `enable_top_level_await_in_require` off; default on from 2024-12-02):
    /// legacy `require()` rejects modules whose graph uses top-level await.
    /// The new registry always rejects them regardless of this flag.
    pub no_top_level_await_in_require: bool,
    /// `wasm_source_url_support` (default on for dates >= 2026-12-01): compile
    /// bundled Wasm modules with their module name as the source URL, so stack
    /// frames read `<module>:wasm-function[...]` instead of
    /// `wasm://wasm/<hash>`. Runtime compilation stays refused.
    pub wasm_source_url_support: bool,
    /// `new_module_registry` (default on for dates >= 2026-11-17, or no
    /// date; `legacy_module_registry` opts out): bundled modules are
    /// identified by percent-encoded `file:///bundle/...` URLs instead of bare
    /// module names. `python_workers` forces the legacy registry at runtime
    /// while the reported flag still reflects this configured value; use
    /// [`Compat::new_module_registry_enabled`] for behavior.
    pub new_module_registry: bool,
    /// The explicit `python_workers` compatibility flag. Workerd's
    /// `isNewModuleRegistryEnabled` is `newModuleRegistry && !pythonWorkers`.
    pub python_workers: bool,
    /// `webcrypto_modern_algorithms` (or `experimental`): exposes the
    /// WICG Modern Algorithms subset workerd implements behind this flag:
    /// SHA-3, cSHAKE/TurboSHAKE, ChaCha20-Poly1305, ML-KEM, ML-DSA,
    /// MLKEM768-X25519, AKP JWKs, `getPublicKey()`, and
    /// `SubtleCrypto.supports()`.
    pub webcrypto_modern_algorithms: bool,
    /// `rpc_dispose_cancels_call` (default off until 2027-01-12): disposing
    /// an in-flight RPC call promise cancels the call and rejects the promise
    /// with an `AbortError`. Without it disposing a pending promise only
    /// disposes its result once the call completes (Workerd worker-rpc.c++).
    pub rpc_dispose_cancels_call: bool,
    /// `service_binding_extra_handlers` (experimental, default off): install
    /// the Fetcher.scheduled()/queue() handlers on service bindings. Without
    /// it, workerd's binding wildcard exposes those names as ordinary RPC
    /// methods whose promises follow the RPC disposal rules.
    pub service_binding_extra_handlers: bool,
    /// `offpeak_location_hint` (or the `experimental` catch-all):
    /// `DurableObjectNamespace.get()` accepts `locationHint: "offpeak"`.
    /// Without it that hint is refused as unsupported, as workerd does;
    /// placement still belongs to the fleet.
    pub offpeak_location_hint: bool,
    /// `webcrypto_ed25519_spec_verify` (default on for dates >=
    /// 2027-01-12; `no_webcrypto_ed25519_spec_verify` opts out):
    /// Ed25519 `verify()` returns false for wrong-length signatures and
    /// small-order public keys or R points. Without it wrong-length
    /// signatures reject with `OperationError` and small-order points are
    /// accepted, matching workerd's legacy path.
    pub webcrypto_ed25519_spec_verify: bool,
}

impl Default for Compat {
    fn default() -> Self {
        Self {
            delete_all_deletes_alarm: false,
            js_rpc: false,
            fetcher_get_put_delete: false,
            sqlite_vec: false,
            websocket_standard_binary_type: false,
            websocket_standard_url_and_extensions: false,
            websocket_auto_reply_to_close: false,
            sql_boolean_text: false,
            queue_json_messages: false,
            nodejs_process_env: false,
            request_signal: false,
            pipe_to_backward_propagation: false,
            fetch_redirect_error: false,
            fetch_invalid_response_type_error: false,
            temporal: false,
            nodejs_process_version_24: false,
            // Workerd's baseline for an unversioned Worker has node compat on;
            // keeping it on here preserves unit tests that build a legacy
            // WorkerConfig from Default while production gates on the manifest.
            nodejs_compat: true,
            nodejs_compat_v2: true,
            nodejs_als: false,
            enable_nodejs_fs_module: true,
            enable_nodejs_os_module: true,
            export_commonjs_default_namespace: true,
            require_returns_default_export: true,
            no_top_level_await_in_require: true,
            wasm_source_url_support: false,
            new_module_registry: false,
            python_workers: false,
            webcrypto_modern_algorithms: false,
            rpc_dispose_cancels_call: false,
            service_binding_extra_handlers: false,
            offpeak_location_hint: false,
            webcrypto_ed25519_spec_verify: false,
        }
    }
}

impl Compat {
    /// Whether the new module registry actually runs. Workerd's
    /// `isNewModuleRegistryEnabled` disables it for Python workers even when
    /// `new_module_registry` is configured on and reported as true.
    pub fn new_module_registry_enabled(&self) -> bool {
        self.new_module_registry && !self.python_workers
    }

    /// Whether a Node builtin module (given as its canonical `node:` URL) is
    /// available to user code under this compatibility setting. Workerd's
    /// node compat bundle gates `node:fs` and `node:os` on their own flags;
    /// `node:process` is always available, and `node:async_hooks` is also
    /// available under `nodejs_als` alone.
    pub fn node_module_allowed(&self, canonical: &str) -> bool {
        if canonical == "node:process" {
            return true;
        }
        if canonical == "node:async_hooks" {
            return self.nodejs_compat || self.nodejs_compat_v2 || self.nodejs_als;
        }
        if !(self.nodejs_compat || self.nodejs_compat_v2) {
            return false;
        }
        match canonical {
            "node:fs" => self.enable_nodejs_fs_module,
            "node:os" => self.enable_nodejs_os_module,
            _ => true,
        }
    }

    /// The union of two scripts' switches, for the shared runtime cells.
    ///
    /// The runtime isolate pool hosts the shared classes for every script
    /// in the fleet, but each script declares its own compat, so the
    /// runtime config carries the OR over every declaring script's
    /// switches: a capability one declaring script opts into applies to
    /// the shared cells it uses whichever script is primary. Per-field
    /// audit of what the shared cells actually read:
    ///
    /// - `sqlite_vec` is the one behavior-changing field: the host opens
    ///   each shared cell's SQLite with the hosting isolate's flag, and
    ///   the flag loads the sqlite-vec extension. Enabling an extension
    ///   is additive-safe — it adds the `vec0` module and the vector
    ///   functions while every other query runs byte-identical — so the
    ///   union never changes semantics for a script that did not declare
    ///   it.
    /// - `queue_json_messages` is read only in `__queueEncode`, which runs
    ///   in the producer's isolate with the producer's config, so each
    ///   producer keeps its own script's default; delivery decodes from
    ///   the stored per-message content type, never from compat.
    /// - `js_rpc` is already granted for every shared class via
    ///   `doExports`, so shared-cell RPC allows regardless of the flag.
    /// - `delete_all_deletes_alarm` is read only by
    ///   `DurableObjectStorage.deleteAll`, which no shared-cell path
    ///   calls; the shared cells cross to storage through host ops and
    ///   set no alarms.
    /// - `fetcher_get_put_delete` gates helpers on stubs created in the
    ///   isolate; the runtime isolate creates no tenant-reachable stubs,
    ///   and its internal queue stubs call fetch/RPC, never the helpers.
    /// - `websocket_standard_binary_type` and
    ///   `websocket_standard_url_and_extensions` are read only when
    ///   constructing a `WebSocket`; the shared cells construct none.
    /// - `websocket_auto_reply_to_close` is read only by a `WebSocket`'s
    ///   close handshake; the shared cells construct none.
    /// - `pipe_to_backward_propagation` is read only by `pipeTo()` in the
    ///   tenant isolate's stream prelude; the runtime-supplied classes the
    ///   shared cells host never call `pipeTo()`, so the union is unread.
    /// - `sql_boolean_text` is read only by the bind conversion of a
    ///   tenant cell's `sql.exec` (`storage::json_to_sql`), which runs in
    ///   the isolate that owns that cell. The runtime isolate hosts the
    ///   runtime-supplied classes, whose SQL never crosses that op — D1
    ///   binds through its own adapter, and the queue, workflow and wake
    ///   tables bind typed values in Rust — so the union never changes
    ///   the type a script's own rows were written with.
    /// - `temporal`, `nodejs_process_version_24`, `wasm_source_url_support`,
    ///   `new_module_registry`, `python_workers`, `nodejs_compat`,
    ///   `nodejs_compat_v2`, `nodejs_als`, `enable_nodejs_fs_module`,
    ///   `enable_nodejs_os_module`, `export_commonjs_default_namespace`,
    ///   `require_returns_default_export` and `no_top_level_await_in_require`
    ///   shape the isolate's JS surface (globals, `process` identity, module
    ///   resolution and Wasm script names); no tenant code runs in the runtime
    ///   isolate, and shared-cell host ops never read them.
    ///
    /// No tenant code runs in the runtime isolate, so the reflected
    /// `Cloudflare.compatibilityFlags` there is unread too. A future
    /// compat field that would change shared-cell semantics per script
    /// must extend this audit — and refuse the generation on conflict —
    /// instead of silently joining the union.
    pub fn union(self, other: Self) -> Self {
        Self {
            delete_all_deletes_alarm: self.delete_all_deletes_alarm
                || other.delete_all_deletes_alarm,
            js_rpc: self.js_rpc || other.js_rpc,
            fetcher_get_put_delete: self.fetcher_get_put_delete || other.fetcher_get_put_delete,
            sqlite_vec: self.sqlite_vec || other.sqlite_vec,
            websocket_standard_binary_type: self.websocket_standard_binary_type
                || other.websocket_standard_binary_type,
            websocket_standard_url_and_extensions: self.websocket_standard_url_and_extensions
                || other.websocket_standard_url_and_extensions,
            websocket_auto_reply_to_close: self.websocket_auto_reply_to_close
                || other.websocket_auto_reply_to_close,
            sql_boolean_text: self.sql_boolean_text || other.sql_boolean_text,
            queue_json_messages: self.queue_json_messages || other.queue_json_messages,
            nodejs_process_env: self.nodejs_process_env || other.nodejs_process_env,
            request_signal: self.request_signal || other.request_signal,
            pipe_to_backward_propagation: self.pipe_to_backward_propagation
                || other.pipe_to_backward_propagation,
            fetch_redirect_error: self.fetch_redirect_error || other.fetch_redirect_error,
            fetch_invalid_response_type_error: self.fetch_invalid_response_type_error
                || other.fetch_invalid_response_type_error,
            temporal: self.temporal || other.temporal,
            nodejs_process_version_24: self.nodejs_process_version_24
                || other.nodejs_process_version_24,
            nodejs_compat: self.nodejs_compat || other.nodejs_compat,
            nodejs_compat_v2: self.nodejs_compat_v2 || other.nodejs_compat_v2,
            nodejs_als: self.nodejs_als || other.nodejs_als,
            enable_nodejs_fs_module: self.enable_nodejs_fs_module || other.enable_nodejs_fs_module,
            enable_nodejs_os_module: self.enable_nodejs_os_module || other.enable_nodejs_os_module,
            export_commonjs_default_namespace: self.export_commonjs_default_namespace
                || other.export_commonjs_default_namespace,
            require_returns_default_export: self.require_returns_default_export
                || other.require_returns_default_export,
            no_top_level_await_in_require: self.no_top_level_await_in_require
                || other.no_top_level_await_in_require,
            wasm_source_url_support: self.wasm_source_url_support || other.wasm_source_url_support,
            new_module_registry: self.new_module_registry || other.new_module_registry,
            python_workers: self.python_workers || other.python_workers,
            webcrypto_modern_algorithms: self.webcrypto_modern_algorithms
                || other.webcrypto_modern_algorithms,
            rpc_dispose_cancels_call: self.rpc_dispose_cancels_call
                || other.rpc_dispose_cancels_call,
            service_binding_extra_handlers: self.service_binding_extra_handlers
                || other.service_binding_extra_handlers,
            offpeak_location_hint: self.offpeak_location_hint || other.offpeak_location_hint,
            webcrypto_ed25519_spec_verify: self.webcrypto_ed25519_spec_verify
                || other.webcrypto_ed25519_spec_verify,
        }
    }
}

/// A non-main module the worker's main module may import, tagged by how the
/// runtime materializes it.
#[derive(Clone)]
pub enum ModuleSource {
    /// UTF-8 content served as `export default "<content>"` (wrangler's Text
    /// rule), registered under the given specifier verbatim.
    Text(String),
    /// JS source compiled as a sibling ES module (Worker Loader multi-module
    /// bundles), registered under both `name` and `./name`.
    EsModule(String),
    /// Raw bytes served as a fresh `ArrayBuffer` default export (Worker Loader
    /// `data` modules).
    Data(bytes::Bytes),
    /// Serialized JSON text whose parsed value is the default export (Worker
    /// Loader `json` modules).
    Json(String),
    /// CommonJS source compiled as a module whose default export is its
    /// `module.exports` (Worker Loader `cjs` modules).
    CommonJs(String),
    /// Wasm bytes served as a module whose default export is the compiled
    /// `WebAssembly.Module` (Wrangler's `CompiledWasm` rule), registered
    /// under both `name` and `./name`.
    Wasm(bytes::Bytes),
}

/// A Workflow binding keeps the three names distinct across deployment
/// loading, environment construction, and runtime class injection.
pub struct WorkflowBinding {
    pub environment: String,
    pub workflow: String,
    pub class: String,
}

/// One Queue producer binding in a Worker environment.
#[derive(Clone)]
pub struct QueueBinding {
    pub environment: String,
    pub queue: String,
    pub delivery_delay: u32,
}

/// One `send_email` binding: delivery goes to a named service, while the
/// address allow-lists are enforced locally by the binding.
#[derive(Clone)]
pub struct SendEmailBinding {
    pub environment: String,
    pub service: String,
    pub destination_address: Option<String>,
    pub allowed_destination_addresses: Option<Vec<String>>,
    pub allowed_sender_addresses: Option<Vec<String>>,
}

/// One `version_metadata` binding: the deployed version's identity.
#[derive(Clone)]
pub struct VersionMetadataBinding {
    pub environment: String,
    pub id: String,
    pub tag: String,
    pub timestamp: String,
}

pub use crate::oidc::config::{FederatedCredentialBinding, OidcTokenBinding};

pub struct WorkerConfigOptions {
    pub src: String,
    pub script_name: String,
    pub do_classes: Vec<String>,
    pub bindings: Vec<(String, String)>,
    pub r2_bindings: Vec<(String, String)>,
    pub d1_bindings: Vec<(String, String)>,
    pub kv_bindings: Vec<(String, String)>,
    /// `artifacts`: environment name and Artifacts namespace.
    pub artifacts_bindings: Vec<(String, String)>,
    pub queue_bindings: Vec<QueueBinding>,
    pub queue_consumers: Vec<crate::protocol::QueueConsumerConfig>,
    pub workflow_bindings: Vec<WorkflowBinding>,
    /// `ai`: environment name and the service binding that carries calls.
    pub ai_binding: Option<(String, String)>,
    /// `send_email`: one entry per allowed From address.
    pub send_email_bindings: Vec<SendEmailBinding>,
    pub version_metadata: Option<VersionMetadataBinding>,
    /// `oidc_tokens`: one entry per target audience.
    pub oidc_tokens: Vec<OidcTokenBinding>,
    /// `federated_credentials`: provider-authorized fetch bindings.
    pub federated_credentials: Vec<FederatedCredentialBinding>,
    /// The deployment version id stamped into OIDC tokens.
    pub version: String,
    /// `limits`: `cpu_ms` and `subrequests` from the deployed config.
    pub invocation_limits: Option<crate::WorkerInvocationLimits>,
    pub vars: Vec<(String, String)>,
    pub node: String,
    pub modules: Vec<(String, ModuleSource)>,
    pub compat: Compat,
}

/// A handler that failed inside its turn, with the positions that turn
/// sampled from the cell.
///
/// A commit the handler made before it failed is as real as one a successful
/// handler made: it stays in the local database, unproven, and a read-only
/// output that followed would trail no barrier and reveal it while a crash can
/// still lose it. The error answer therefore takes the same write ticket a
/// success takes.
///
/// A handler that committed nothing still reveals what it read, because the
/// message it throws with can quote it — "insufficient funds: balance is 90"
/// is an ordinary shape — and that value can be another event's commit that no
/// proof covers yet. An error answer reveals cell state exactly as a 200 does,
/// so a read-only failure carries the observed position and the gate holds it
/// behind the newest barrier, as it holds a read-only success.
///
/// The failure the handler reported is the source; this wrapper displays its
/// message and continues its chain, so a client and a log see the handler's
/// own words.
#[derive(Debug)]
pub struct FailedInTurn {
    pub(crate) write_position: Option<u64>,
    pub(crate) observed_position: Option<u64>,
    /// The Durable Object handler exception this failure carried, when the
    /// failing event was a cell's and `settle` could read its name. It rides
    /// here because `source()` deliberately hides the wrapped error's type.
    handler: Option<CellHandlerError>,
    /// The failure aborted the cell rather than only its event (#267).
    aborted: bool,
    source: anyhow::Error,
}

impl std::fmt::Display for FailedInTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.source)
    }
}

impl std::error::Error for FailedInTurn {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // The wrapped error's own message is this wrapper's display, so the
        // chain continues below it rather than repeating it. The wrapped
        // error's own type is therefore not in the chain: a `downcast_ref`
        // for it, or a `chain()` walk that looks for it, sees this wrapper
        // instead. A typed handler failure rides in `handler` above and is
        // read through `cell_handler_error`.
        let source: &(dyn std::error::Error + 'static) = self.source.as_ref();
        source.source()
    }
}

/// Which shape a Durable Object handler's thrown value must be rebuilt as in
/// the caller's isolate. Workerd rethrows the original value: an `Error`
/// subclass keeps its class, a `DOMException` is still a `DOMException`, a
/// non-Error object stays an object, and a primitive is wrapped in an
/// `Error` with its text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellHandlerKind {
    Error,
    Dom,
    Object,
    Primitive,
}

impl CellHandlerKind {
    /// The wire spelling the harness switches on.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Dom => "dom",
            Self::Object => "object",
            Self::Primitive => "primitive",
        }
    }
}

/// A Durable Object handler's uncaught exception, carried across the cell
/// boundary with the shape the handler threw. Workerd hands the caller the
/// original value (name, class, message and a caller-side stack), not a
/// re-stringified host message; a cell event's failure keeps the parts apart
/// so the stub call can rebuild exactly that.
#[derive(Clone, Debug)]
pub struct CellHandlerError {
    pub kind: CellHandlerKind,
    pub name: String,
    pub message: String,
    /// A structured clone of a thrown non-Error object, so the caller gets
    /// the object rather than an `Error` around it.
    pub value: Option<Vec<u8>>,
}

impl std::fmt::Display for CellHandlerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for CellHandlerError {}

/// The JSON a stub caller rebuilds into the value the handler threw: the
/// shape `__cellHandlerThrow` reads, plus whether the object was aborted.
/// Fetch and RPC share it, so a thrown `TypeError` crosses both paths with
/// its class intact; the harness decides the `remote` marker per path.
pub fn cell_failure_json(handler: &CellHandlerError, aborted: bool) -> serde_json::Value {
    serde_json::json!({
        "kind": handler.kind.as_str(),
        "name": handler.name,
        "message": handler.message,
        "value": handler.value,
        "aborted": aborted,
    })
}

/// The marker prefix of an RPC reply that carries a handler failure instead
/// of a result. The harness answers `__rpc_call` with structured-clone
/// bytes, which have no envelope for a failure, so the callee prefixes the
/// same JSON the fetch path sends and the caller strips it before decoding.
pub const RPC_FAILURE_PREFIX: &str = "__celloRpcFailure:";

/// An RPC reply body for a handler failure: the marker plus the failure JSON.
/// Uncapped like the fetch path -- truncating the clone here would change
/// the value a big throw carries on RPC but not on fetch.
pub fn rpc_failure_bytes(handler: &CellHandlerError, aborted: bool) -> Vec<u8> {
    let mut body = RPC_FAILURE_PREFIX.as_bytes().to_vec();
    body.extend_from_slice(cell_failure_json(handler, aborted).to_string().as_bytes());
    body
}

/// A cell event that was aborted because a `blockConcurrencyWhile` body threw
/// or its limit expired (#267).
///
/// workerd breaks the event, resets the object and hands the stub caller the
/// value the block threw, exactly as it does for an uncaught handler
/// exception. The cell cannot run its own continuation to produce that answer
/// -- a `catch` around the block must not see it -- so the termination carries
/// the value here and every boundary reads it like any handler exception.
#[derive(Debug)]
pub struct CellAbort(pub CellHandlerError);

impl std::fmt::Display for CellAbort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.message)
    }
}

impl std::error::Error for CellAbort {}

/// The cell handler exception an error carries, when it has one.
///
/// A failure a peer owner reported carries one too: the caller rebuilds it as
/// the value the handler threw instead of a host message (#226).
pub fn cell_handler_error(error: &anyhow::Error) -> Option<&CellHandlerError> {
    if let Some(handler) = error.downcast_ref::<CellHandlerError>() {
        return Some(handler);
    }
    if let Some(abort) = error.downcast_ref::<CellAbort>() {
        return Some(&abort.0);
    }
    if let Some(remote) = error.downcast_ref::<crate::peer_failure::RemoteHandlerFailure>() {
        return Some(&remote.0);
    }
    error
        .downcast_ref::<FailedInTurn>()
        .and_then(|failed| failed.handler.as_ref())
}

/// Whether the failure aborted the cell, so the caller's stub is finished with
/// it -- workerd keeps a handle that observed an aborted object broken for the
/// rest of its life, while an object that merely had a failed event revives.
pub fn cell_aborted(error: &anyhow::Error) -> bool {
    if error.downcast_ref::<CellAbort>().is_some() {
        return true;
    }
    error
        .downcast_ref::<FailedInTurn>()
        .is_some_and(|failed| failed.aborted)
}

/// Attach the positions a failing handler's turn sampled, when it has either.
/// The pair comes from one `gate_positions` call, so an error cannot report a
/// write and an observation that disagree.
pub(crate) fn fail_in_turn_error(
    error: anyhow::Error,
    positions: (Option<u64>, Option<u64>),
) -> anyhow::Error {
    let (write_position, observed_position) = positions;
    if write_position.is_none() && observed_position.is_none() {
        return error;
    }
    let handler = cell_handler_error(&error).cloned();
    let aborted = cell_aborted(&error);
    anyhow::Error::new(FailedInTurn {
        write_position,
        observed_position,
        handler,
        aborted,
        source: error,
    })
}

/// The position a failed handler committed before it failed, when it did.
pub fn failed_write_position(error: &anyhow::Error) -> Option<u64> {
    error
        .downcast_ref::<FailedInTurn>()
        .and_then(|failed| failed.write_position)
}

/// How an incoming request body reaches the isolate.
///
/// A small body crosses as bytes. This costs one copy and no asynchronous
/// operations, so a common request pays nothing for a stream that it does
/// not need. A large body, or a body of unknown length, crosses as a
/// stream id. The peak cost of that body is one chunk, not its length.
///
/// [`RequestBody::Absent`] is distinct from an empty [`RequestBody::Bytes`]:
/// workerd's `request.body` is `null` when the HTTP request carried no body
/// framing, and an empty stream when it carried `Content-Length: 0`. Both
/// reach a Worker, so the host must not collapse them (#142).
pub enum RequestBody {
    Absent,
    Bytes(bytes::Bytes),
    Stream(u64),
}

impl RequestBody {
    /// The bytes already in hand, for the paths that hold a whole body.
    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Absent | Self::Stream(_) => &[],
            Self::Bytes(bytes) => bytes,
        }
    }

    pub fn stream_id(&self) -> Option<u64> {
        match self {
            Self::Absent | Self::Bytes(_) => None,
            Self::Stream(id) => Some(*id),
        }
    }
}

impl From<Vec<u8>> for RequestBody {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes.into())
    }
}

thread_local! {
    static DO_ID_KEYS: RefCell<HashMap<String, [u8; 32]>> = RefCell::new(HashMap::new());
}

pub(crate) fn durable_object_id_key(namespace_key: &str) -> [u8; 32] {
    DO_ID_KEYS.with(|keys| {
        if let Some(key) = keys.borrow().get(namespace_key) {
            return *key;
        }
        use sha2::Digest;
        let key: [u8; 32] = sha2::Sha256::digest(namespace_key.as_bytes()).into();
        keys.borrow_mut().insert(namespace_key.to_string(), key);
        key
    })
}

pub(crate) fn durable_object_id_hmac(key: &[u8; 32], input: &[u8]) -> hmac::Hmac<sha2::Sha256> {
    use hmac::Mac;
    let mut mac = <hmac::Hmac<sha2::Sha256> as hmac::KeyInit>::new_from_slice(key)
        .expect("SHA-256 accepts any HMAC key");
    mac.update(input);
    mac
}

/// Ids already derived on this thread, keyed by namespace and name.
///
/// `getByName` costs two HMAC-SHA256 rounds, and a profile of `/c/hello`
/// found them among the largest terms the stateless path does not have —
/// the same name resolving to the same id, recomputed on every request.
///
/// Per thread and unsynchronised, which is sound because the derivation is
/// a pure function of its inputs: a worker that has not seen a name pays
/// for it once, and no answer can differ between threads. Bounded because
/// names come from the application, and cleared wholesale at the cap rather
/// than evicted one at a time — a cache this cheap to refill does not earn
/// an LRU.
const DO_ID_CACHE_MAX: usize = 4096;

pub(crate) fn durable_object_id_for_name(namespace_key: &str, name: &str) -> [u8; 32] {
    use hmac::Mac;

    thread_local! {
        static IDS: RefCell<HashMap<(String, String), [u8; 32]>> =
            RefCell::new(HashMap::new());
    }
    let cached = IDS.with(|ids| {
        ids.borrow()
            .get(&(namespace_key.to_string(), name.to_string()))
            .copied()
    });
    if let Some(id) = cached {
        return id;
    }

    let key = durable_object_id_key(namespace_key);
    let mut id = [0_u8; 32];
    let digest = durable_object_id_hmac(&key, name.as_bytes())
        .finalize()
        .into_bytes();
    id[..16].copy_from_slice(&digest[..16]);
    let digest = durable_object_id_hmac(&key, &id[..16])
        .finalize()
        .into_bytes();
    id[16..].copy_from_slice(&digest[..16]);

    IDS.with(|ids| {
        let mut ids = ids.borrow_mut();
        if ids.len() >= DO_ID_CACHE_MAX {
            ids.clear();
        }
        ids.insert((namespace_key.to_string(), name.to_string()), id);
    });
    id
}

/// The key a Durable Object namespace derives its IDs from. D1 uses one
/// fleet-wide namespace because the database is a resource that several
/// Workers can bind, and a Worker rename must not rename that database.
pub(crate) const D1_NAMESPACE_KEY: &str = "cells:v1:d1:__D1Database";

/// The same, for a KV namespace, and for the same reason: several Workers can
/// bind one namespace, and they must reach one set of cells.
///
/// Written out rather than derived from the class name, because these two
/// strings are addresses. A scheme that computed them would be free to change,
/// and changing one renames every cell it ever addressed.
pub(crate) const KV_NAMESPACE_KEY: &str = "cells:v1:kv:__KvNamespace";

/// The fleet-wide namespace for Queue broker cells. The queue name is the
/// durable resource identity, so a producer and a consumer in different
/// scripts must derive the same cell id.
pub(crate) const QUEUE_NAMESPACE_KEY: &str = "cells:v1:queue:__Queue";

/// A shared reserved class addresses one set of cells for the whole fleet; every
/// other class, reserved or not, is scoped to the script that exports it.
///
/// The question is asked once, through `deploy::is_shared_reserved_class`, and
/// not as a chain of `==` against class names. A reserved class declared shared
/// there and script-scoped here would silently give each script its own copy of
/// a resource the configuration says they share -- which is what happened to KV
/// between its manifest landing and this line being written.
fn shared_namespace_key(class_name: &str) -> Option<&'static str> {
    match class_name {
        crate::deploy::D1_CLASS => Some(D1_NAMESPACE_KEY),
        crate::deploy::KV_CLASS => Some(KV_NAMESPACE_KEY),
        crate::deploy::QUEUE_CLASS => Some(QUEUE_NAMESPACE_KEY),
        _ => {
            debug_assert!(
                !crate::deploy::is_shared_reserved_class(class_name),
                "a shared reserved class needs a fleet-wide namespace key: {class_name}"
            );
            None
        }
    }
}

pub(crate) fn namespace_key(script_name: &str, class_name: &str) -> String {
    match shared_namespace_key(class_name) {
        Some(shared) => shared.to_string(),
        None => format!("cells:v1:{}:{script_name}:{class_name}", script_name.len()),
    }
}

/// The cell scope a D1 database lives at, for a caller outside any isolate.
/// `cello d1` addresses a database over the operator route, which takes a
/// scope, so this derives what `getByName` derives in the harness, from the
/// same key and the same HMAC.
pub fn d1_cell_scope(database_identity: &str) -> String {
    let id = durable_object_id_for_name(D1_NAMESPACE_KEY, database_identity);
    format!("{}:{}", crate::deploy::D1_CLASS, durable_object_id_hex(&id))
}

/// The cell scope one shard of a KV namespace lives at, for a caller outside
/// any isolate. `cello kv` addresses a namespace over the operator route, and
/// this derives what `getByName` derives in the harness -- from the same key,
/// the same name, and the same HMAC.
///
/// The name comes from `cello_logic::kv::cell_name`, which is also what the
/// binding is handed at `build_env`. Neither side formats it, because a
/// formatting disagreement here does not fail: it silently addresses a second,
/// empty namespace.
pub fn kv_cell_scope(namespace_id: &str, shard: u32) -> String {
    let name = cello_logic::kv::cell_name(namespace_id, shard);
    let id = durable_object_id_for_name(KV_NAMESPACE_KEY, &name);
    format!("{}:{}", crate::deploy::KV_CLASS, durable_object_id_hex(&id))
}

/// The Queue broker scope for callers outside a Worker isolate.
pub fn queue_cell_scope(queue: &str) -> String {
    let name = cello_logic::queue::cell_name(queue);
    let id = durable_object_id_for_name(QUEUE_NAMESPACE_KEY, name);
    format!(
        "{}:{}",
        crate::deploy::QUEUE_CLASS,
        durable_object_id_hex(&id)
    )
}

pub(crate) fn durable_object_id_hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(64);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

pub(crate) fn decode_durable_object_id(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut output = [0_u8; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let nibble = |byte| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        };
        output[index] = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(output)
}
/// Whether a wake entry is known to cover a reported alarm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeCoverage {
    /// A new installation, whose entry may not exist yet.
    Unconfirmed,
    /// Wake maintenance confirmed the entry for this installation.
    Confirmed,
}

/// Reports an alarm installation to the core.
pub type AlarmObserver =
    Arc<dyn Fn(String, cello_logic::wake::AlarmSnapshot, WakeCoverage) + Send + Sync>;

#[derive(Clone)]
pub(crate) enum StopMode {
    /// Prove the final position, then optionally retain a local base.
    ///
    /// `abandon` travels with `preserve_local` because an eviction that could
    /// be abandoned and an eviction that keeps a local base are the same
    /// eviction: the one a live node can change its mind about. A drain and a
    /// fence carry neither.
    Evict {
        preserve_local: bool,
        abandon: Option<Arc<crate::replication::EvictionAbandon>>,
    },
    /// Prove the final position and retain it for the successor epoch.
    Rebase,
    /// Close without a remote write because the caller lacks authority.
    CloseInPlace,
    /// Remove an image whose durability proof failed.
    Discard,
}
/// One pool's isolates by state, as `/state` reports them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PoolCensus {
    /// Isolates that accept placement and work.
    pub live: usize,
    /// Live isolates that house no cell. The next maintenance pass retires
    /// them, so a count that persists across passes means the pass is not
    /// running.
    pub live_empty: usize,
    /// Retiring isolates whose heap is still installed, because a turn, a
    /// request, or a cell holds it.
    pub retiring: usize,
    /// Slots whose heap has been freed.
    pub freed: usize,
    /// Cells housed across the pool.
    pub cells: usize,
    /// Request affiliations across the pool, running or suspended.
    pub requests: usize,
    /// Turns in flight across the pool.
    pub turns: usize,
    /// Physical memory V8 has committed to the heaps of the isolates a turn
    /// did not hold at the sample.
    pub heap_bytes: u64,
    /// External memory those isolates track: array buffer stores and the
    /// like, which live outside the V8 heap.
    pub external_bytes: u64,
}

/// Refused by policy, or the isolate could not be built. Distinct because the
/// first is a 503 the caller may retry elsewhere and the second is a fault.
#[derive(Debug)]
pub enum AdmitError {
    Refused(Refusal),
    Build(anyhow::Error),
}

impl From<Refusal> for AdmitError {
    fn from(refusal: Refusal) -> Self {
        AdmitError::Refused(refusal)
    }
}

impl std::fmt::Display for AdmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AdmitError::Refused(Refusal::NodeFull) => {
                write!(f, "node is at its stateless request limit")
            }
            AdmitError::Refused(Refusal::NodePressured) => write!(f, "node is shedding load"),
            AdmitError::Build(error) => write!(f, "isolate could not be started: {error}"),
        }
    }
}

impl std::error::Error for AdmitError {}

/// Node-level inputs to the cell runtime: everything that outlives an
/// application generation. What a deployment implies goes through
/// `Generation::build` instead.
pub struct RuntimeOptions {
    pub data_dir: std::path::PathBuf,
    pub replication: Option<crate::ltx_repl::Replication>,
    pub wake: Option<Arc<crate::wake::WakeFlusher>>,
    pub alarm_observer: AlarmObserver,
    pub node: String,
    pub region: String,
    /// The fleet bucket, where container images live. `None` for a local
    /// script, which has no bucket and loads images from the engine alone.
    pub bucket: Option<crate::bucket::Bucket>,
}

/// A service-binding fetch crossing from a calling isolate into the router.
pub struct ServiceFetch {
    /// The caller's application generation; the target is resolved in its
    /// deployment graph.
    pub request_id: Option<RequestId>,
    pub generation: crate::generation::GenerationId,
    pub script: String,
    pub entrypoint: Option<crate::WorkerFetchEntrypoint>,
    pub url: String,
    pub method: String,
    pub body: RequestBody,
    pub headers: Vec<(String, String)>,
    /// The caller's redirect mode for a globalOutbound fetch; `"manual"` for
    /// a service-binding call whose harness applies redirect handling.
    pub redirect: String,
    pub cancel: Option<tokio::sync::oneshot::Receiver<()>>,
}

/// Owned HTTP request crossing from the async shell into a cell executor.
pub struct RuntimeFetch {
    pub url: String,
    pub method: String,
    pub body: RequestBody,
    pub headers: Vec<(String, String)>,
    pub request_id: Option<RequestId>,
    /// Where this call sits in its caller's order for this cell.
    pub order: Option<crate::js::CallOrder>,
    /// The dispatching Worker's trace context, so the cell's span joins
    /// the caller's trace instead of rooting a disconnected one.
    pub parent: Option<crate::telemetry::TraceContext>,
    /// Whether the call entered over the authenticated operator route.
    /// Set by the host at ingress, carried across the owner-forwarding
    /// hop, and handed to the isolate with the request.
    pub operator_ingress: bool,
}

/// What a Durable Object RPC method returned, plus the position its writes
/// reached, so the caller can hold the reply behind durability.
pub struct RpcOutcome {
    pub data: RpcData,
    pub write_position: Option<u64>,
    /// As on `HttpResponse`: what a read-only reply observed above the cell's
    /// published baseline.
    pub observed_position: Option<u64>,
}

/// An answer the shell gates: a success reports the position its writes
/// reached, and the position it observed when it wrote nothing, in its own
/// shape.
pub trait GatedAnswer {
    fn write_position(&self) -> Option<u64>;
    fn observed_position(&self) -> Option<u64>;
}

impl GatedAnswer for HttpResponse {
    fn write_position(&self) -> Option<u64> {
        self.write_position
    }

    fn observed_position(&self) -> Option<u64> {
        self.observed_position
    }
}

impl GatedAnswer for RpcOutcome {
    fn write_position(&self) -> Option<u64> {
        self.write_position
    }

    fn observed_position(&self) -> Option<u64> {
        self.observed_position
    }
}

/// The ticket an answer takes through the output gate, or `None` when it
/// takes none.
///
/// A success always takes one: a write ticket when the handler advanced the
/// position, and otherwise a read-only ticket that carries what the answer
/// observed and trails the newest barrier on the cell. A failure raised inside
/// the handler's turn takes the same two shapes, which [`FailedInTurn`]
/// reports, because an error message can carry the cell's state as a body can.
/// A failure raised outside a turn — a budget overrun, a handler waiting on
/// nothing — took no sample and reports the host's own words, so it reveals
/// nothing and takes no ticket. The shell reads both arms through this one
/// function so that no answer site can gate one and forget the other.
pub fn answer_ticket<T: GatedAnswer>(result: &Result<T>) -> Option<crate::actor::GateTicket> {
    match result {
        Ok(answer) => Some(crate::actor::GateTicket::response(
            answer.write_position(),
            answer.observed_position(),
        )),
        Err(error) => error.downcast_ref::<FailedInTurn>().map(|failed| {
            crate::actor::GateTicket::response(failed.write_position, failed.observed_position)
        }),
    }
}

/// Fail the next release of a generation swap, for the black-box matrix.
///
/// A count rather than a latch, so a test can prove the retry reaches
/// success instead of only proving that it never proceeds. `debug_assertions`
/// is the gate `CELLO_TEST_CELL_STARTUP_FAILURE` beside it already uses: the
/// runtime matrix drives the debug binary, which no internal test cfg
/// reaches, and a release build compiles neither.
#[cfg(debug_assertions)]
pub(crate) fn injected_swap_release_failure() -> Option<anyhow::Error> {
    use std::sync::atomic::AtomicI64;
    use std::sync::atomic::Ordering;

    static REMAINING: std::sync::OnceLock<AtomicI64> = std::sync::OnceLock::new();
    let remaining = REMAINING.get_or_init(|| {
        AtomicI64::new(
            std::env::var("CELLO_TEST_SWAP_RELEASE_FAILURES")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        )
    });
    (remaining.fetch_sub(1, Ordering::Relaxed) > 0)
        .then(|| anyhow::anyhow!("injected generation swap release failure"))
}

/// Is `cell` a facet's stream? Only [`facet_cell`] builds a name with this
/// segment; a root cell's scope cannot contain `/`.
pub(crate) fn is_facet_cell(cell: &str) -> bool {
    cell.contains("/facets/")
}

/// The replication stream of a facet: nested under its root's own
/// coordinates, `<root>/facets/<h>` locally and `cells/<root>/facets/<h>/`
/// in the bucket, one level per name of the facet's path, so no scan of
/// cells sees a facet and deleting a facet with everything below it is
/// deleting one prefix. `<h>` is the first 16 bytes of the name's SHA-256
/// in hex: a name can be any string of up to 256 bytes, and the charset a
/// path segment allows is narrower. Workerd's own server names a facet
/// file by a small id from a per-object index; a hash needs no index to
/// replicate beside the root.
pub(crate) fn facet_cell(root: &str, names: &[String]) -> String {
    use sha2::Digest;
    let mut cell = root.to_string();
    for name in names {
        let digest = sha2::Sha256::digest(name.as_bytes());
        cell.push_str("/facets/");
        for byte in &digest[..16] {
            cell.push_str(&format!("{byte:02x}"));
        }
    }
    cell
}

/// How long a stateless request may wait for a free `max_requests` slot
/// before it is refused. Zero restores the old refuse-at-once behaviour.
/// The default is one second: long enough that a saturated node converts
/// its refusal storm into kernel-buffer queueing, short enough that a
/// caller learns the truth before it matters.
pub fn admission_wait() -> std::time::Duration {
    // Not `env_usize`, which filters zero out — zero is meaningful here.
    let ms = crate::env_vars::with_default("CELLO_ADMISSION_WAIT_MS", 1000u64)
        .expect("validated CELLO_ADMISSION_WAIT_MS");
    std::time::Duration::from_millis(ms)
}

/// The JavaScript handler budget, `CELLO_HANDLER_BUDGET_S`.
pub fn handler_budget() -> std::time::Duration {
    static BUDGET: OnceLock<std::time::Duration> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::time::Duration::from_secs(
            crate::env_vars::positive_or("CELLO_HANDLER_BUDGET_S", 300)
                .expect("validated CELLO_HANDLER_BUDGET_S"),
        )
    })
}

/// How long post-response work may keep its isolate (upstream #275):
/// `CELLO_BACKGROUND_BUDGET_S`, 30 seconds by default, the Cloudflare
/// `waitUntil` limit. A handler that settles but leaves timers or
/// `waitUntil` pending keeps its affiliation — and its isolate — until they
/// finish; past this budget the driver ends the background work so a
/// retiring generation can drain. Applies to cell and stateless drives
/// alike. The clock starts when the response is fully released (past the
/// output gate), not when the handler settles.
pub fn background_budget() -> std::time::Duration {
    #[cfg(test)]
    if let Some(budget) = background_budget_for_test() {
        return budget;
    }
    static BUDGET: OnceLock<std::time::Duration> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::time::Duration::from_secs(
            crate::env_vars::positive_or("CELLO_BACKGROUND_BUDGET_S", 30)
                .expect("validated CELLO_BACKGROUND_BUDGET_S"),
        )
    })
}

/// A test's background budget override, if one is armed. Process-wide
/// rather than thread-local: drives run on runtime worker threads, not the
/// test's thread.
#[cfg(test)]
static BACKGROUND_BUDGET_OVERRIDE: std::sync::Mutex<Option<std::time::Duration>> =
    std::sync::Mutex::new(None);

/// Read a test's background budget override, if one is armed.
#[cfg(test)]
fn background_budget_for_test() -> Option<std::time::Duration> {
    *BACKGROUND_BUDGET_OVERRIDE
        .lock()
        .expect("background budget override poisoned")
}

/// Arm a background budget for the scope's duration, restoring the prior
/// policy on unwind so one scenario cannot alter another.
#[cfg(test)]
pub fn with_background_budget_for_test<T>(
    budget: std::time::Duration,
    build: impl FnOnce() -> T,
) -> T {
    struct Reset(Option<std::time::Duration>);
    impl Drop for Reset {
        fn drop(&mut self) {
            *BACKGROUND_BUDGET_OVERRIDE
                .lock()
                .expect("background budget override poisoned") = self.0;
        }
    }
    let previous = BACKGROUND_BUDGET_OVERRIDE
        .lock()
        .expect("background budget override poisoned")
        .replace(budget);
    let _reset = Reset(previous);
    build()
}

#[cfg(test)]
mod background_budget_tests {
    use super::*;

    #[test]
    fn default_matches_cloudflare_waituntil_limit() {
        // No override armed: the production default applies. (The suite
        // never sets CELLO_BACKGROUND_BUDGET_S, so this pins the default.)
        assert_eq!(
            background_budget(),
            std::time::Duration::from_secs(30),
            "post-response work gets the waitUntil limit by default"
        );
    }

    #[test]
    fn override_applies_and_restores() {
        with_background_budget_for_test(std::time::Duration::from_millis(200), || {
            assert_eq!(background_budget(), std::time::Duration::from_millis(200));
        });
        assert_eq!(
            background_budget(),
            std::time::Duration::from_secs(30),
            "the override restores after its scope"
        );
    }
}
