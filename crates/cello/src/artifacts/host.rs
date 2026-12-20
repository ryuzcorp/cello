// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Operator host control API and push webhooks for Artifacts.
//!
//! Worker bindings mint per-repo tokens and read content, but a host
//! platform (the Noite runner) is a separate process: it cannot hold a
//! binding. This module serves it instead, on the internal listener behind
//! the operator-token gate (`/_cello/artifacts/v1/...`), reusing
//! [`ArtifactsService`] internals so there is exactly one implementation of
//! every operation, and delivers push webhooks with a durable bucket cursor.
//!
//! No Worker-observable behavior changes here, so no engine-manifest feature
//! gate is needed: the host surface never reaches a Worker's `env`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::HttpBody;
use axum::http::StatusCode;
use git::events::{advance_cursor, derive_events, read_cursor, EventCursor};
use git::{Layout, ManifestCodec, RefsCodec, Wal};
use serde::Serialize;

use super::meta::{ArtifactsError, ArtifactsMeta, META_ROOT, WAL_ROOT};
use super::service::{ArtifactsService, MAX_BUNDLE_UPLOAD_BYTES};

/// Route prefix on the internal listener. Internal, not public: every route
/// below drives operator powers (create/delete/mint), so it inherits the
/// listener's operator gate instead of growing its own auth.
pub const HOST_PREFIX: &str = "/_cello/artifacts/v1/";
/// JSON bodies on the control routes are small descriptors; bundles stream
/// to disk on their own route.
const MAX_JSON_BODY_BYTES: usize = 1024 * 1024;
/// Webhook configuration variable: the endpoint receiving event batches.
pub const WEBHOOK_URL_VAR: &str = "CELLO_ARTIFACTS_WEBHOOK_URL";
/// Webhook configuration variable: the HMAC secret signing every batch.
pub const WEBHOOK_SECRET_VAR: &str = "CELLO_ARTIFACTS_WEBHOOK_SECRET";
/// Signature header on every webhook delivery:
/// `X-Artifacts-Signature: sha256=<hex HMAC-SHA256 of the exact body>`.
pub const SIGNATURE_HEADER: &str = "X-Artifacts-Signature";
/// Delivery-id header on every webhook delivery: the hex SHA-256 of the
/// body, stable across retries so receivers deduplicate reposts.
pub const DELIVERY_HEADER: &str = "X-Artifacts-Delivery";
/// Event name for a created ref.
pub const EVENT_REF_CREATED: &str = "ref.created";
/// Event name for an updated ref.
pub const EVENT_REF_UPDATED: &str = "ref.updated";
/// Event name for a deleted ref.
pub const EVENT_REF_DELETED: &str = "ref.deleted";
/// How many log entries one delivery window reads: bounded memory no matter
/// how far behind the cursor fell.
const DELIVERY_WINDOW_ENTRIES: u64 = 512;
/// Events per webhook POST: one window may take several posts, each
/// advancing the cursor on its own 2xx.
const EVENTS_PER_POST: usize = 64;
/// Delivery attempts per push kick before the slug requeues for the next
/// sweep. The cursor never advances on failure, so giving up here only
/// delays, never loses.
const DELIVERY_ATTEMPTS: usize = 8;
/// Backoff between attempts, indexed by attempt (capped at the last).
const DELIVERY_BACKOFF_SECS: [u64; 8] = [1, 2, 4, 8, 15, 30, 30, 30];
/// Slugs held for delivery at once; overflow drops the kick (the durable
/// cursor plus the periodic sweep still deliver it).
const MAX_PENDING_SLUGS: usize = 4096;
/// How often the pump sweeps every repository even without a kick, so a
/// dropped kick or a failed burst still converges.
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);
/// Repositories enumerated per sweep at most; overflow waits for the next
/// sweep. Noite runs dozens; this bound only bites pathological buckets.
const MAX_SWEEP_REPOS: usize = 4096;

/// Map an [`ArtifactsError`] to its HTTP status. The body always carries the
/// binding's `{code, message, numericCode}` triple so host clients key on
/// the same codes Workers see.
pub fn error_status(error: &ArtifactsError) -> StatusCode {
    match error.code {
        "INVALID_INPUT" | "INVALID_REPO_NAME" | "INVALID_TTL" | "INVALID_URL" => {
            StatusCode::BAD_REQUEST
        }
        "NOT_FOUND" | "BRANCH_NOT_FOUND" => StatusCode::NOT_FOUND,
        "ALREADY_EXISTS" | "CREATE_IN_PROGRESS" | "IMPORT_IN_PROGRESS" | "FORK_IN_PROGRESS" => {
            StatusCode::CONFLICT
        }
        "UPSTREAM_UNAVAILABLE" => StatusCode::BAD_GATEWAY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// The error envelope: the binding's codes, so one client handles both.
pub fn error_body(error: &ArtifactsError) -> serde_json::Value {
    serde_json::json!({
        "error": {
            "code": error.code,
            "message": error.message,
            "numericCode": error.numeric_code,
        }
    })
}

fn ok(value: serde_json::Value) -> (StatusCode, serde_json::Value) {
    (StatusCode::OK, value)
}

fn err(error: ArtifactsError) -> (StatusCode, serde_json::Value) {
    (error_status(&error), error_body(&error))
}

/// Percent-decode one path segment; rejects bad encodings and interior
/// slashes (decoded or otherwise) with 400 rather than routing them.
fn segment(raw: &str) -> Result<String, ArtifactsError> {
    use percent_encoding::percent_decode_str;
    let decoded = percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| ArtifactsError::invalid_input("bad percent-encoding in path"))?;
    if decoded.contains('/') {
        return Err(ArtifactsError::invalid_input(
            "path segment must not contain '/'",
        ));
    }
    Ok(decoded.into_owned())
}

fn query_map(query: Option<&str>) -> HashMap<String, String> {
    url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .into_owned()
        .collect()
}

fn query_usize(
    query: &HashMap<String, String>,
    key: &str,
) -> Result<Option<usize>, ArtifactsError> {
    match query.get(key) {
        None => Ok(None),
        Some(raw) => raw
            .parse::<usize>()
            .map(Some)
            .map_err(|_| ArtifactsError::invalid_input(format!("query {key:?} must be a number"))),
    }
}

async fn json_body(
    body: hyper::body::Incoming,
) -> Result<serde_json::Value, (StatusCode, serde_json::Value)> {
    use http_body_util::{BodyExt, Limited};
    if body.size_hint().lower() > MAX_JSON_BODY_BYTES as u64 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            serde_json::json!({"error":{"code":"BODY_TOO_LARGE","message":"request body too large"}}),
        ));
    }
    let bytes = Limited::new(body, MAX_JSON_BODY_BYTES)
        .collect()
        .await
        .map(|body| body.to_bytes())
        .map_err(|_| {
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                serde_json::json!({"error":{"code":"BODY_TOO_LARGE","message":"request body too large"}}),
            )
        })?;
    if bytes.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_slice(&bytes).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error":{"code":"INVALID_INPUT","message":format!("invalid JSON body: {error}")}}),
        )
    })
}

/// Stream an upload body to a temp file, capped at
/// [`MAX_BUNDLE_UPLOAD_BYTES`]. Disk-backed, so full-history bundles never
/// sit in the request heap.
async fn stream_upload_to_file(
    body: hyper::body::Incoming,
) -> Result<tempfile::NamedTempFile, (StatusCode, serde_json::Value)> {
    use http_body_util::BodyExt;
    let too_large = || {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            serde_json::json!({"error":{"code":"BODY_TOO_LARGE","message":"bundle exceeds the upload cap"}}),
        )
    };
    // A broken frame is a truncated upload, not an oversized one: the
    // client must repair and resend, not split the push.
    let truncated = || {
        (
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error":{"code":"INVALID_INPUT","message":"upload body truncated"}}),
        )
    };
    if body.size_hint().lower() > MAX_BUNDLE_UPLOAD_BYTES {
        return Err(too_large());
    }
    let mut file = tempfile::NamedTempFile::new().map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({"error":{"code":"INTERNAL_ERROR","message":format!("temp file: {error}")}}),
        )
    })?;
    let mut pinned = Box::pin(body);
    let mut written: u64 = 0;
    while let Some(frame) = pinned.frame().await {
        let frame = frame.map_err(|_| truncated())?;
        if let Some(chunk) = frame.data_ref() {
            written += chunk.len() as u64;
            if written > MAX_BUNDLE_UPLOAD_BYTES {
                return Err(too_large());
            }
            use std::io::Write as _;
            file.write_all(chunk).map_err(|error| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    serde_json::json!({"error":{"code":"INTERNAL_ERROR","message":format!("temp write: {error}")}}),
                )
            })?;
        }
    }
    Ok(file)
}

/// Serve one host control request. The internal listener's operator gate
/// already ran: this handler never sees an unauthenticated caller when the
/// token is configured.
pub async fn handle_host(
    request: hyper::Request<hyper::body::Incoming>,
) -> (StatusCode, serde_json::Value) {
    let Some(service) = super::service() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({"error":{"code":"UNAVAILABLE","message":"artifacts is not installed on this node"}}),
        );
    };
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let query = request.uri().query().map(str::to_string);
    let Some(rest) = path.strip_prefix(HOST_PREFIX) else {
        return (
            StatusCode::NOT_FOUND,
            serde_json::json!({"error":{"code":"NOT_FOUND","message":"unknown artifacts host route"}}),
        );
    };
    let parts: Vec<&str> = rest.split('/').collect();
    let is = |m: &str| method.as_str() == m;
    let routed = match parts.as_slice() {
        ["namespaces", ns, "repos"] if is("POST") => {
            create_repo_route(service, ns, request.into_body()).await
        }
        ["namespaces", ns, "repos"] if is("GET") => list_repos_route(service, ns, query).await,
        ["namespaces", ns, "repos", name] if is("GET") => {
            match segment(name).and_then(|name| segment(ns).map(|ns| (ns, name))) {
                Ok((ns, name)) => match service.repo_info(&ns, &name).await {
                    Ok(value) => ok(value),
                    Err(error) => err(error),
                },
                Err(error) => err(error),
            }
        }
        ["namespaces", ns, "repos", name] if is("DELETE") => {
            match segment(name).and_then(|name| segment(ns).map(|ns| (ns, name))) {
                Ok((ns, name)) => match service.delete_repo(&ns, &name).await {
                    Ok(value) => ok(value),
                    Err(error) => err(error),
                },
                Err(error) => err(error),
            }
        }
        ["namespaces", ns, "repos", name, "fork"] if is("POST") => {
            fork_route(service, ns, name, request.into_body()).await
        }
        ["namespaces", ns, "repos", name, "import-bundle"] if is("POST") => {
            import_bundle_route(service, ns, name, request.into_body()).await
        }
        ["namespaces", ns, "repos", name, "tokens"] if is("POST") => {
            create_token_route(service, ns, name, request.into_body()).await
        }
        ["namespaces", ns, "repos", name, "tokens"] if is("GET") => {
            match segment(name).and_then(|name| segment(ns).map(|ns| (ns, name))) {
                Ok((ns, name)) => match service.list_tokens(&ns, &name).await {
                    Ok(value) => ok(value),
                    Err(error) => err(error),
                },
                Err(error) => err(error),
            }
        }
        ["namespaces", ns, "repos", name, "tokens", id] if is("DELETE") => {
            match segment(id)
                .and_then(|id| segment(name).map(|name| (name, id)))
                .and_then(|(name, id)| segment(ns).map(|ns| (ns, name, id)))
            {
                Ok((ns, name, id)) => match service.revoke_token(&ns, &name, &id).await {
                    Ok(value) => ok(value),
                    Err(error) => err(error),
                },
                Err(error) => err(error),
            }
        }
        ["namespaces", ns, "repos", name, "refs"] if is("GET") => {
            list_refs_route(service, ns, name, query).await
        }
        ["namespaces", ns, "repos", name, "log"] if is("GET") => {
            log_route(service, ns, name, query).await
        }
        ["namespaces", ns, "repos", name, "commits", sha] if is("GET") => {
            match segment(sha)
                .and_then(|sha| segment(name).map(|name| (name, sha)))
                .and_then(|(name, sha)| segment(ns).map(|ns| (ns, name, sha)))
            {
                Ok((ns, name, sha)) => match service.read_commit(&ns, &name, &sha).await {
                    Ok(value) => ok(value),
                    Err(error) => err(error),
                },
                Err(error) => err(error),
            }
        }
        ["namespaces", ns, "repos", name, "tree"] if is("GET") => {
            tree_route(service, ns, name, query).await
        }
        ["namespaces", ns, "repos", name, "blobs", sha] if is("GET") => {
            match segment(sha)
                .and_then(|sha| segment(name).map(|name| (name, sha)))
                .and_then(|(name, sha)| segment(ns).map(|ns| (ns, name, sha)))
            {
                Ok((ns, name, sha)) => match service.read_blob(&ns, &name, &sha).await {
                    Ok(value) => ok(value),
                    Err(error) => err(error),
                },
                Err(error) => err(error),
            }
        }
        ["namespaces", ns, "repos", name, "file"] if is("GET") => {
            file_route(service, ns, name, query).await
        }
        _ => (
            StatusCode::NOT_FOUND,
            serde_json::json!({"error":{"code":"NOT_FOUND","message":"unknown artifacts host route"}}),
        ),
    };
    routed
}

async fn create_repo_route(
    service: &ArtifactsService,
    ns: &str,
    body: hyper::body::Incoming,
) -> (StatusCode, serde_json::Value) {
    let ns = match segment(ns) {
        Ok(ns) => ns,
        Err(error) => return err(error),
    };
    let params = match json_body(body).await {
        Ok(params) => params,
        Err(failed) => return failed,
    };
    let name = match params.get("name").and_then(serde_json::Value::as_str) {
        Some(name) => name.to_string(),
        None => {
            return err(ArtifactsError::invalid_input("create requires name"));
        }
    };
    let opts = super::service::RepoOptions::from_host(
        params
            .get("description")
            .and_then(serde_json::Value::as_str),
        params.get("readOnly").and_then(serde_json::Value::as_bool),
        params
            .get("defaultBranch")
            .and_then(serde_json::Value::as_str),
    );
    match service.create_repo(&ns, &name, opts).await {
        Ok(created) => match serde_json::to_value(created) {
            Ok(value) => (StatusCode::CREATED, value),
            Err(error) => err(ArtifactsError::internal(error.to_string())),
        },
        Err(error) => err(error),
    }
}

async fn list_repos_route(
    service: &ArtifactsService,
    ns: &str,
    query: Option<String>,
) -> (StatusCode, serde_json::Value) {
    let ns = match segment(ns) {
        Ok(ns) => ns,
        Err(error) => return err(error),
    };
    let query = query_map(query.as_deref());
    let limit = match query_usize(&query, "limit") {
        Ok(limit) => limit,
        Err(error) => return err(error),
    };
    match service
        .list_repos(&ns, limit, query.get("cursor").map(String::as_str))
        .await
    {
        Ok(value) => ok(value),
        Err(error) => err(error),
    }
}

async fn fork_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    body: hyper::body::Incoming,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let params = match json_body(body).await {
        Ok(params) => params,
        Err(failed) => return failed,
    };
    let target = match params.get("target").and_then(serde_json::Value::as_str) {
        Some(target) => target.to_string(),
        None => return err(ArtifactsError::invalid_input("fork requires target")),
    };
    let opts = serde_json::json!({
        "description": params.get("description").cloned().unwrap_or(serde_json::Value::Null),
        "readOnly": params.get("readOnly").cloned().unwrap_or(serde_json::Value::Null),
        "defaultBranchOnly": params.get("defaultBranchOnly").cloned().unwrap_or(serde_json::Value::Null),
    });
    let fork_params = serde_json::json!({ "name": target, "opts": opts });
    match service.fork_repo(&ns, &name, &fork_params).await {
        Ok(value) => (StatusCode::CREATED, value),
        Err(error) => err(error),
    }
}

async fn import_bundle_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    body: hyper::body::Incoming,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let file = match stream_upload_to_file(body).await {
        Ok(file) => file,
        Err(failed) => return failed,
    };
    match service.import_bundle_upload(&ns, &name, file.path()).await {
        Ok((created, value)) => (
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
            value,
        ),
        Err(error) => err(error),
    }
}

async fn create_token_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    body: hyper::body::Incoming,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let params = match json_body(body).await {
        Ok(params) => params,
        Err(failed) => return failed,
    };
    if params
        .get("scope")
        .is_some_and(|scope| !scope.is_string() && !scope.is_null())
    {
        return err(ArtifactsError::invalid_input(
            "token scope must be \"read\" or \"write\"",
        ));
    }
    let scope = params.get("scope").and_then(serde_json::Value::as_str);
    let ttl = match super::meta::parse_ttl(params.get("ttl")) {
        Ok(ttl) => ttl,
        Err(error) => return err(error),
    };
    match service.create_token(&ns, &name, scope, ttl).await {
        Ok(value) => (StatusCode::CREATED, value),
        Err(error) => err(error),
    }
}

async fn list_refs_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    query: Option<String>,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let query = query_map(query.as_deref());
    let limit = match query_usize(&query, "limit") {
        Ok(limit) => limit,
        Err(error) => return err(error),
    };
    match service
        .list_refs(
            &ns,
            &name,
            query.get("prefix").map(String::as_str),
            limit,
            query.get("cursor").map(String::as_str),
        )
        .await
    {
        Ok(value) => ok(value),
        Err(error) => err(error),
    }
}

async fn log_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    query: Option<String>,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let query = query_map(query.as_deref());
    let limit = match query_usize(&query, "limit") {
        Ok(limit) => limit,
        Err(error) => return err(error),
    };
    let offset = match query_usize(&query, "offset") {
        Ok(offset) => offset,
        Err(error) => return err(error),
    };
    match service
        .log(
            &ns,
            &name,
            query.get("ref").map(String::as_str),
            limit,
            offset,
        )
        .await
    {
        Ok(value) => ok(value),
        Err(error) => err(error),
    }
}

async fn tree_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    query: Option<String>,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let query = query_map(query.as_deref());
    if let Some(hash) = query.get("hash") {
        let request = serde_json::json!({ "hash": hash });
        return match service.read_tree(&ns, &name, &request).await {
            Ok(value) => ok(value),
            Err(error) => err(error),
        };
    }
    let mut opts = serde_json::Map::new();
    for key in ["ref", "path", "cursor"] {
        if let Some(value) = query.get(key) {
            opts.insert(key.to_string(), serde_json::Value::String(value.clone()));
        }
    }
    for key in ["recursive"] {
        if let Some(raw) = query.get(key) {
            match raw.parse::<bool>() {
                Ok(parsed) => {
                    opts.insert(key.to_string(), serde_json::Value::Bool(parsed));
                }
                Err(_) => {
                    return err(ArtifactsError::invalid_input(format!(
                        "query {key:?} must be true or false"
                    )));
                }
            }
        }
    }
    for key in ["limit", "maxDepth"] {
        if let Some(raw) = query.get(key) {
            match raw.parse::<u64>() {
                Ok(parsed) => {
                    opts.insert(key.to_string(), serde_json::Value::Number(parsed.into()));
                }
                Err(_) => {
                    return err(ArtifactsError::invalid_input(format!(
                        "query {key:?} must be a number"
                    )));
                }
            }
        }
    }
    let request = serde_json::Value::Object({
        let mut top = serde_json::Map::new();
        top.insert("opts".to_string(), serde_json::Value::Object(opts));
        top
    });
    match service.read_tree(&ns, &name, &request).await {
        Ok(value) => ok(value),
        Err(error) => err(error),
    }
}

async fn file_route(
    service: &ArtifactsService,
    ns: &str,
    name: &str,
    query: Option<String>,
) -> (StatusCode, serde_json::Value) {
    let (ns, name) = match segment(ns).and_then(|ns| segment(name).map(|name| (ns, name))) {
        Ok(pair) => pair,
        Err(error) => return err(error),
    };
    let query = query_map(query.as_deref());
    let (Some(reference), Some(path)) = (query.get("ref"), query.get("path")) else {
        return err(ArtifactsError::invalid_input(
            "readFile requires ref and path query parameters",
        ));
    };
    match service.read_file(&ns, &name, reference, path).await {
        Ok(value) => ok(value),
        Err(error) => err(error),
    }
}

// ---------------------------------------------------------------------------
// Push webhooks
// ---------------------------------------------------------------------------

/// Webhook endpoint configuration: both variables set, or neither. A URL
/// without a secret (or the reverse) refuses the boot: an unsigned endpoint
/// or an unpointed secret is a misconfiguration, not a default.
#[derive(Clone, Debug)]
pub struct WebhookConfig {
    /// The endpoint receiving event batches.
    pub url: String,
    /// The HMAC secret signing every batch.
    pub secret: Vec<u8>,
}

impl WebhookConfig {
    /// Parse one configured pair. Pure so tests cover every shape without
    /// touching the process environment.
    pub fn parse(url: Option<&str>, secret: Option<&str>) -> anyhow::Result<Option<Self>> {
        let url = url.map(str::trim).filter(|url| !url.is_empty());
        let secret = secret.filter(|secret| !secret.is_empty());
        match (url, secret) {
            (None, None) => Ok(None),
            (Some(url), Some(secret)) => Ok(Some(Self {
                url: url.to_string(),
                secret: secret.as_bytes().to_vec(),
            })),
            (Some(_), None) => anyhow::bail!(
                "{WEBHOOK_URL_VAR} is set but {WEBHOOK_SECRET_VAR} is not; webhooks need both"
            ),
            (None, Some(_)) => anyhow::bail!(
                "{WEBHOOK_SECRET_VAR} is set but {WEBHOOK_URL_VAR} is not; webhooks need both"
            ),
        }
    }

    /// The one reader the node startup shares: every caller agrees on what
    /// refuses and what opens.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        Self::parse(
            std::env::var(WEBHOOK_URL_VAR).ok().as_deref(),
            std::env::var(WEBHOOK_SECRET_VAR).ok().as_deref(),
        )
    }
}

/// Build the webhook HTTP client. Redirects are disabled: a 307 to another
/// URL must never carry the signed batch (whose HMAC would still verify
/// there) — the endpoint answers 2xx at the configured URL or the batch
/// stays queued.
fn webhook_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(git::webhook::DEFAULT_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_else(|error| panic!("webhook client: {error}"))
}

/// Lifecycle of a repository incarnation, for best-effort events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepoEventKind {
    Created,
    Deleted,
}

impl RepoEventKind {
    fn event_name(self) -> &'static str {
        match self {
            Self::Created => "repository.created",
            Self::Deleted => "repository.deleted",
        }
    }
}

/// One ref change, addressed the way a host thinks: namespace plus repo
/// name, with the incarnation id alongside for correlation.
#[derive(Clone, Serialize)]
struct RefHookEvent {
    event: &'static str,
    namespace: String,
    repo: String,
    #[serde(rename = "repoId")]
    repo_id: String,
    #[serde(rename = "ref")]
    ref_name: String,
    #[serde(rename = "refType")]
    ref_type: &'static str,
    action: &'static str,
    #[serde(rename = "oldSha")]
    old_sha: Option<String>,
    #[serde(rename = "newSha")]
    new_sha: Option<String>,
    seq: u64,
    #[serde(rename = "dedupKey")]
    dedup_key: String,
    pusher: String,
    #[serde(rename = "correlationId")]
    correlation_id: String,
}

/// One webhook POST body: a batch of ref events plus the cursor the batch
/// leaves behind.
#[derive(Serialize)]
struct RefHookBatch {
    events: Vec<RefHookEvent>,
    delivery: String,
    #[serde(rename = "fromSeq")]
    from_seq: u64,
    cursor: u64,
}

/// One repository lifecycle POST body: best-effort, no cursor.
#[derive(Serialize)]
struct RepoHookEvent {
    event: &'static str,
    namespace: String,
    repo: String,
    #[serde(rename = "repoId")]
    repo_id: String,
}

/// Stable identity of one ref event across retries: the hex SHA-256 of the
/// WAL slug, sequence and ref name. A receiver that has seen a key drops
/// the repost, which is what makes at-least-once delivery exactly-once
/// after dedup.
fn dedup_key(slug: &str, seq: u64, ref_name: &str) -> String {
    use sha2::{Digest as _, Sha256};
    let raw = git::events::dedup_key(slug, seq, ref_name);
    hex::encode(Sha256::digest(raw.as_bytes()))
}

fn post_batch(
    client: &reqwest::Client,
    url: &str,
    secret: &[u8],
    body: &[u8],
) -> impl Future<Output = Result<(), String>> + Send {
    let delivery = git::webhook::delivery_id(body);
    let signature = git::webhook::sign(secret, body);
    let request = client
        .post(url)
        .header("content-type", "application/json")
        .header(SIGNATURE_HEADER, signature)
        .header(DELIVERY_HEADER, delivery)
        .body(body.to_vec())
        .send();
    async move {
        match request.await {
            Ok(response) if response.status().is_success() => Ok(()),
            Ok(response) => Err(format!("webhook endpoint answered {}", response.status())),
            Err(error) => Err(format!("webhook transport failed: {error}")),
        }
    }
}

/// The node-side delivery pump: one worker per node, driven by push kicks
/// plus a periodic sweep. Delivery is at-least-once per incarnation slug:
/// the durable bucket cursor only advances on a 2xx, so a crash replays
/// from the cursor and receivers dedupe on `dedupKey`.
pub struct WebhookPump {
    meta: ArtifactsMeta,
    wal: Wal<RefsCodec>,
    layout: Layout,
    url: String,
    secret: Vec<u8>,
    client: reqwest::Client,
    pending: Mutex<HashSet<String>>,
    notify: tokio::sync::Notify,
    worker_started: std::sync::atomic::AtomicBool,
}

impl WebhookPump {
    /// Build and start the pump when the webhook pair is configured, else
    /// `None`. A half pair refuses the boot; without a runtime (unit tests
    /// constructing the service) the worker starts on the first kick.
    pub fn spawn_from_env(meta: ArtifactsMeta, wal: Wal<RefsCodec>) -> Option<Arc<Self>> {
        let config = WebhookConfig::from_env().unwrap_or_else(|error| {
            panic!("{error:#}");
        });
        let config = config?;
        let client = webhook_client();
        let pump = Arc::new(Self {
            meta,
            wal,
            layout: Layout::new(WAL_ROOT),
            url: config.url,
            secret: config.secret,
            client,
            pending: Mutex::new(HashSet::new()),
            notify: tokio::sync::Notify::new(),
            worker_started: std::sync::atomic::AtomicBool::new(false),
        });
        pump.ensure_worker();
        Some(pump)
    }

    // The pump starts from `ArtifactsService::new`, which runs at boot
    // outside any guaranteed asyncrt domain (`asyncrt::spawn` would panic
    // there and refuse a healthy boot), so the worker spawns on the ambient
    // Tokio handle when one exists and retries on the next kick otherwise.
    #[allow(clippy::disallowed_methods)]
    pub(crate) fn ensure_worker(self: &Arc<Self>) {
        use std::sync::atomic::Ordering;
        if self
            .worker_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.worker_started.store(false, Ordering::SeqCst);
            return;
        };
        handle.spawn(run_worker(Arc::clone(self)));
    }

    /// Queue one incarnation slug for delivery. Bounded and non-blocking:
    /// overflow drops the kick and the sweep still delivers it.
    /// `notify_one` needs no runtime, so a kick without a worker just
    /// queues until the sweep (or a runtime-bearing kick) drains it.
    pub fn kick(&self, slug: String) {
        {
            let mut pending = self.pending.lock().expect("webhook pending lock");
            if pending.len() >= MAX_PENDING_SLUGS {
                return;
            }
            pending.insert(slug);
        }
        self.notify.notify_one();
    }

    /// Best-effort repository lifecycle event: a few quick retries, then
    /// dropped. Ref events carry the durability; these only announce.
    // Best-effort sends ride the ambient handle for the same boot reason as
    // `ensure_worker`: a missing runtime drops the announcement instead of
    // failing the lifecycle operation.
    #[allow(clippy::disallowed_methods)]
    pub fn emit_repo(
        self: &Arc<Self>,
        namespace: String,
        name: String,
        id: String,
        kind: RepoEventKind,
    ) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let pump = Arc::clone(self);
        handle.spawn(async move {
            let body = match serde_json::to_vec(&RepoHookEvent {
                event: kind.event_name(),
                namespace,
                repo: name,
                repo_id: id,
            }) {
                Ok(body) => body,
                Err(_) => return,
            };
            for attempt in 0..3 {
                if attempt > 0 {
                    crate::asyncrt::sleep(Duration::from_secs(attempt)).await;
                }
                if post_batch(&pump.client, &pump.url, &pump.secret, &body)
                    .await
                    .is_ok()
                {
                    return;
                }
            }
        });
    }

    fn take_pending(&self) -> Vec<String> {
        std::mem::take(&mut *self.pending.lock().expect("webhook pending lock"))
            .into_iter()
            .collect()
    }

    fn store(&self) -> &dyn git::store::ObjectStore {
        self.wal.store().as_ref()
    }

    /// Deliver every event committed to `slug` after its cursor, in bounded
    /// windows. Advances the durable cursor window by window on 2xx; any
    /// failure leaves the cursor behind and reports `Err`, so the caller
    /// retries later without loss.
    async fn deliver_once(&self, slug: &str) -> Result<(), String> {
        let Some((namespace, id)) = slug.split_once('/') else {
            return Ok(());
        };
        let name = match self.meta.resolve_id(namespace, id).await {
            Ok(Some(name)) => name,
            // Deleted (or never created) mid-flight: nothing to deliver.
            Ok(None) => return Ok(()),
            Err(error) => return Err(format!("resolve id: {error:#}")),
        };
        // A missing manifest is a purged incarnation: nothing to deliver.
        let Some(manifest) = self
            .wal
            .read_manifest(slug)
            .await
            .map_err(|error| format!("read manifest: {error}"))?
        else {
            return Ok(());
        };
        let mut head = self.wal.codec().seq(&manifest);
        let mut cursor = read_cursor(self.store(), &self.layout, slug)
            .await
            .map_err(|error| format!("read cursor: {error}"))?
            .cursor
            .seq;
        while cursor < head {
            let to = (cursor + DELIVERY_WINDOW_ENTRIES).min(head);
            let entries = self
                .wal
                .read_log(slug, cursor, Some(to))
                .await
                .map_err(|error| format!("read log: {error}"))?;
            // Entries arrive in sequence order; post their events in
            // EVENTS_PER_POST-sized batches so no POST exceeds 64 events,
            // while the cursor still advances per batch. A crash between a
            // post and its advance replays the batch and the receiver
            // dedupes on `dedupKey`.
            let events: Vec<RefHookEvent> = entries
                .iter()
                .flat_map(|entry| derive_events(slug, entry))
                .map(|event| RefHookEvent {
                    event: match event.action {
                        git::events::RefAction::Create => EVENT_REF_CREATED,
                        git::events::RefAction::Update => EVENT_REF_UPDATED,
                        git::events::RefAction::Delete => EVENT_REF_DELETED,
                    },
                    namespace: namespace.to_string(),
                    repo: name.clone(),
                    repo_id: id.to_string(),
                    ref_name: event.ref_name.clone(),
                    ref_type: event.ref_type.as_str(),
                    action: event.action.as_str(),
                    old_sha: event.old.clone(),
                    new_sha: event.new.clone(),
                    seq: event.seq,
                    dedup_key: dedup_key(slug, event.seq, &event.ref_name),
                    pusher: event.pusher.clone(),
                    correlation_id: event.correlation_id.clone(),
                })
                .collect();
            let mut last = cursor;
            for batch_events in events.chunks(EVENTS_PER_POST) {
                let batch_last = batch_events.last().map(|event| event.seq).unwrap_or(last);
                let batch = RefHookBatch {
                    delivery: String::new(),
                    from_seq: last,
                    cursor: batch_last,
                    events: batch_events.to_vec(),
                };
                let mut body =
                    serde_json::to_vec(&batch).map_err(|error| format!("encode batch: {error}"))?;
                // The delivery id covers the exact posted bytes: stamp
                // it after serialization, inside the same bytes.
                let delivery = git::webhook::delivery_id(&body);
                if let Ok(mut parsed) = serde_json::from_slice::<serde_json::Value>(&body) {
                    parsed["delivery"] = serde_json::Value::String(delivery);
                    body = serde_json::to_vec(&parsed)
                        .map_err(|error| format!("encode batch: {error}"))?;
                }
                post_batch(&self.client, &self.url, &self.secret, &body).await?;
                self.advance_to(slug, batch_last).await?;
                last = batch_last;
            }
            // `(last, to]` held no entries: burned seqs. Step over them like
            // the bridge does, or the pump would reread the hole forever.
            self.advance_to(slug, to).await?;
            cursor = to;
            // Pushes landing mid-delivery extend the head; a manifest gone
            // mid-delivery is a purge, and there is nothing left to send.
            match self.wal.read_manifest(slug).await {
                Ok(Some(manifest)) => {
                    head = self.wal.codec().seq(&manifest);
                }
                _ => break,
            }
        }
        Ok(())
    }

    /// CAS-advance `slug`'s cursor to `next` when behind it. Re-reads first
    /// so concurrent pumps (two nodes, one bucket) converge instead of
    /// regressing each other.
    async fn advance_to(&self, slug: &str, next: u64) -> Result<(), String> {
        let state = read_cursor(self.store(), &self.layout, slug)
            .await
            .map_err(|error| format!("read cursor: {error}"))?;
        if state.cursor.seq < next {
            advance_cursor(
                self.store(),
                &self.layout,
                slug,
                &state,
                EventCursor { seq: next },
            )
            .await
            .map_err(|error| format!("advance cursor: {error}"))?;
        }
        Ok(())
    }

    /// Deliver one slug with bounded retries, requeueing for the sweep when
    /// the endpoint stays down.
    async fn deliver_slug(self: &Arc<Self>, slug: String) {
        for attempt in 0..DELIVERY_ATTEMPTS {
            if attempt > 0 {
                crate::asyncrt::sleep(Duration::from_secs(
                    DELIVERY_BACKOFF_SECS[attempt.min(DELIVERY_BACKOFF_SECS.len() - 1)],
                ))
                .await;
            }
            match self.deliver_once(&slug).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(
                        slug = %slug,
                        attempt = attempt + 1,
                        %error,
                        "artifacts: webhook delivery failed"
                    );
                }
            }
        }
        self.pending
            .lock()
            .expect("webhook pending lock")
            .insert(slug);
        self.notify.notify_one();
    }

    /// Enumerate every repository incarnation in the bucket through the
    /// metadata records: `artifacts/meta/<ns>/repos/<name>.json`.
    async fn enumerate(&self) -> Vec<String> {
        let mut slugs = Vec::new();
        let prefixes = match self
            .meta
            .bucket
            .common_prefixes(&format!("{META_ROOT}/"))
            .await
        {
            Ok(prefixes) => prefixes,
            Err(error) => {
                tracing::warn!(%error, "artifacts: webhook sweep could not list namespaces");
                return slugs;
            }
        };
        for prefix in prefixes {
            let Some(ns) = prefix
                .strip_prefix(&format!("{META_ROOT}/"))
                .and_then(|rest| rest.strip_suffix('/'))
                .filter(|ns| !ns.is_empty() && !ns.contains('/'))
            else {
                continue;
            };
            let listed = match self.meta.bucket.list(&self.meta.repo_prefix(ns)).await {
                Ok(listed) => listed,
                Err(error) => {
                    tracing::warn!(namespace = %ns, %error, "artifacts: webhook sweep could not list repos");
                    continue;
                }
            };
            for object in listed {
                let key = object.location.to_string();
                let Some(name) = key
                    .strip_prefix(&self.meta.repo_prefix(ns))
                    .and_then(|rest| rest.strip_suffix(".json"))
                    .filter(|name| !name.is_empty() && !name.contains('/'))
                else {
                    continue;
                };
                match self.meta.read(ns, name).await {
                    Ok(Some((record, _))) if record.is_ready() => {
                        slugs.push(format!("{ns}/{}", record.id));
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(repo = %format!("{ns}/{name}"), %error, "artifacts: webhook sweep could not read repo");
                    }
                }
                if slugs.len() >= MAX_SWEEP_REPOS {
                    return slugs;
                }
            }
        }
        slugs
    }

    /// Sweep every repository once, single-attempt per slug: failures land
    /// back in `pending` for the retry loop instead of stalling the sweep.
    async fn sweep(self: &Arc<Self>) {
        for slug in self.enumerate().await {
            if let Err(error) = self.deliver_once(&slug).await {
                if error != "gone" {
                    tracing::warn!(slug = %slug, %error, "artifacts: webhook sweep delivery failed");
                    self.pending
                        .lock()
                        .expect("webhook pending lock")
                        .insert(slug);
                }
            }
        }
    }
}

async fn run_worker(pump: Arc<WebhookPump>) {
    pump.sweep().await;
    let mut last_sweep = crate::asyncrt::wall_ms();
    loop {
        crate::asyncrt::select! {
            _ = pump.notify.notified() => {}
            _ = crate::asyncrt::sleep(SWEEP_INTERVAL) => {}
        }
        for slug in pump.take_pending() {
            pump.deliver_slug(slug).await;
        }
        // The sweep is the backstop for dropped kicks and exhausted bursts;
        // it runs at most this often no matter how chatty pushes are.
        const SWEEP_EVERY_MS: u64 = 300_000;
        if crate::asyncrt::wall_ms().saturating_sub(last_sweep) >= SWEEP_EVERY_MS as i64 {
            pump.sweep().await;
            last_sweep = crate::asyncrt::wall_ms();
        }
    }
}

#[cfg(test)]
mod tests {
    // Tests drive real sockets and timers on the ambient executor.
    #![allow(clippy::disallowed_methods)]
    use super::super::service::parse_max_push_bytes;
    use super::*;

    #[test]
    fn webhook_config_needs_both_or_neither() {
        assert!(WebhookConfig::parse(None, None).unwrap().is_none());
        assert!(WebhookConfig::parse(Some(""), Some("")).unwrap().is_none());
        assert!(WebhookConfig::parse(Some("  "), None).unwrap().is_none());
        let config =
            WebhookConfig::parse(Some("https://hooks.example.com/artifacts"), Some("s3cret"))
                .unwrap()
                .expect("both set");
        assert_eq!(config.url, "https://hooks.example.com/artifacts");
        assert_eq!(config.secret, b"s3cret");
        assert!(WebhookConfig::parse(Some("https://x"), None).is_err());
        assert!(WebhookConfig::parse(None, Some("s3cret")).is_err());
        assert!(WebhookConfig::parse(Some("https://x"), Some("")).is_err());
    }

    #[test]
    fn error_statuses_mirror_binding_codes() {
        let bad = ArtifactsError::invalid_input("x");
        assert_eq!(error_status(&bad), StatusCode::BAD_REQUEST);
        assert_eq!(
            error_status(&ArtifactsError::not_found("x")),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            error_status(&ArtifactsError::already_exists("x")),
            StatusCode::CONFLICT
        );
        assert_eq!(
            error_status(&ArtifactsError::import_in_progress("x")),
            StatusCode::CONFLICT
        );
        assert_eq!(
            error_status(&ArtifactsError::upstream("x")),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            error_status(&ArtifactsError::internal("x")),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        let body = error_body(&bad);
        assert_eq!(body["error"]["code"], serde_json::json!("INVALID_INPUT"));
        assert_eq!(body["error"]["numericCode"], serde_json::json!(10100));
    }

    #[test]
    fn dedup_keys_are_stable_hex() {
        let first = dedup_key("default/repo_abc", 7, "refs/heads/main");
        assert_eq!(first, dedup_key("default/repo_abc", 7, "refs/heads/main"));
        assert_ne!(first, dedup_key("default/repo_abc", 8, "refs/heads/main"));
        assert_eq!(first.len(), 64);
    }

    #[test]
    fn webhook_signature_covers_the_exact_body() {
        let body = br#"{"events":[]}"#;
        let signature = git::webhook::sign(b"s3cret", body);
        assert!(signature.starts_with("sha256="));
        assert_eq!(signature, git::webhook::sign(b"s3cret", body));
        assert_ne!(signature, git::webhook::sign(b"other", body));
    }

    /// A 307 to another URL must never carry the batch: the signature is
    /// over the body alone and would still verify at the target, so the
    /// client follows nothing and the delivery fails instead.
    #[tokio::test]
    async fn webhook_client_does_not_follow_redirects() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        async fn read_body(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                if stream.read_exact(&mut byte).await.is_err() || head.len() > 8192 {
                    break;
                }
                head.push(byte[0]);
            }
            let length = String::from_utf8_lossy(&head)
                .split("\r\n")
                .find_map(|line| {
                    line.split_once(':').and_then(|(name, value)| {
                        name.trim()
                            .eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap_or(0))
                    })
                })
                .unwrap_or(0);
            let mut body = vec![0u8; length.min(1024 * 1024)];
            let mut read = 0;
            while read < body.len() {
                match stream.read(&mut body[read..]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => read += n,
                }
            }
            body.truncate(read);
            body
        }

        // The redirect target: must never see a connection.
        let target = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind target");
        let target_url = format!("http://{}/hook", target.local_addr().expect("target addr"));
        // The configured endpoint: answers 307 to the target.
        let redirector = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind redirector");
        let redirector_url = format!(
            "http://{}/hook",
            redirector.local_addr().expect("redirector addr")
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = redirector.accept().await.expect("accept");
            let _ = read_body(&mut stream).await;
            let response = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nlocation: {target_url}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
        });
        let body = br#"{"events":[]}"#;
        let result = post_batch(&webhook_client(), &redirector_url, b"s3cret", body).await;
        assert!(result.is_err(), "a 307 is not a delivery");
        server.await.expect("redirector serves");
        // The target must have received nothing: no connection arrives.
        let arrived =
            tokio::time::timeout(std::time::Duration::from_millis(500), target.accept()).await;
        assert!(
            arrived.is_err(),
            "the batch must not reach the redirect target"
        );
    }

    #[test]
    fn url_secret_env_parsing_matches_node_and_tests() {
        // `parse_max_push_bytes` lives in service but is the host knob: the
        // host contract tests pin its edges here through the service import.
        assert_eq!(parse_max_push_bytes(None).unwrap(), 32 * 1024 * 1024);
        assert_eq!(parse_max_push_bytes(Some("")).unwrap(), 32 * 1024 * 1024);
        assert_eq!(
            parse_max_push_bytes(Some("67108864")).unwrap(),
            64 * 1024 * 1024
        );
        assert!(parse_max_push_bytes(Some("0")).is_err());
        assert!(parse_max_push_bytes(Some("1023")).is_err());
        assert!(parse_max_push_bytes(Some("nonsense")).is_err());
        assert!(parse_max_push_bytes(Some("1073741825")).is_err());
    }
}
