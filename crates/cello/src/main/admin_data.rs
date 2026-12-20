//! The operator data-plane admin API: `/_cello/admin/v1/...` on the
//! internal listener.
//!
//! Noite's data workbenches shell out to `cello d1|kv|r2` today — one
//! subprocess per statement or call. This surface exposes the same
//! operations over HTTP so the runner can call the node directly: the same
//! operator token gates every internal route, and the same
//! [`cello::data_admin`] core builds the cell payloads both callers send,
//! so the CLI and this API cannot disagree about the protocol.
//!
//! D1 and KV calls dispatch to the owning cell through the same local
//! dispatch `/runtime/` uses, with the operator-ingress marker the cells'
//! operator branches demand. R2 and the cell listing are store-direct:
//! the bucket name in the request selects the key space, exactly as the
//! CLI's positional does. SQL, KV, and store errors keep the status and
//! body the underlying surface answers — a `D1_ERROR` stays a 400, a
//! refused route stays a 503 — so callers map errors exactly once.

use http_body_util::BodyExt as _;
use hyper::body::{Bytes, Incoming};
use hyper::{Request, StatusCode};
use serde_json::Value;

use super::{
    body_read_error, collect_limited_body, dispatch_cell_fetch, response, AppHandle, HttpReply,
};
use cello::data_admin as core;

const PREFIX: &str = "/_cello/admin/v1/";

/// One page of the cell listing when no limit is named.
const DEFAULT_PAGE_LIMIT: usize = 1000;

/// Frames are pushed as they arrive: a streaming put never holds the
/// object in memory, only the store's own part buffer.
const PUT_CHUNK_TARGET: usize = 1 << 20;

pub async fn handle(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let path = request.uri().path().to_string();
    let Some(rest) = path.strip_prefix(PREFIX) else {
        return response(StatusCode::NOT_FOUND, "{\"error\":\"not_found\"}");
    };
    match rest {
        "d1/query" => d1_query(request, app).await,
        "d1/execute" => d1_execute(request, app).await,
        "d1/batch" => d1_batch(request, app).await,
        "d1/schema" => d1_schema(request, app).await,
        "d1/export" => d1_export(request, app).await,
        "d1/size" => d1_size(request, app).await,
        "d1/migrations/pending" => d1_migrations_pending(request, app).await,
        "d1/migrations/apply" => d1_migrations_apply(request, app).await,
        "kv/get" => kv_get(request, app).await,
        "kv/put" => kv_put(request, app).await,
        "kv/delete" => kv_delete(request, app).await,
        "kv/list" => kv_list(request, app).await,
        "kv/info" => kv_info(request, app).await,
        "kv/bulk-put" => kv_bulk_put(request, app).await,
        "kv/bulk-delete" => kv_bulk_delete(request, app).await,
        "r2/get" => r2_get(request, app).await,
        "r2/head" => r2_head(request, app).await,
        "r2/put" => r2_put(request, app).await,
        "r2/delete" => r2_delete(request, app).await,
        "r2/list" => r2_list(request, app).await,
        "cells" => cells(request, app).await,
        _ => response(StatusCode::NOT_FOUND, "{\"error\":\"not_found\"}"),
    }
}

// ---- request plumbing ---------------------------------------------------

fn bad_request(message: impl std::fmt::Display) -> HttpReply {
    response(
        StatusCode::BAD_REQUEST,
        serde_json::json!({ "error": message.to_string() }).to_string(),
    )
}

fn method_not_allowed() -> HttpReply {
    response(
        StatusCode::METHOD_NOT_ALLOWED,
        "{\"error\":\"method not allowed\"}",
    )
}

fn server_error(message: impl std::fmt::Display) -> HttpReply {
    response(
        StatusCode::INTERNAL_SERVER_ERROR,
        serde_json::json!({ "error": message.to_string() }).to_string(),
    )
}

fn gateway_timeout() -> HttpReply {
    response(
        StatusCode::GATEWAY_TIMEOUT,
        "{\"error\":\"admin call timed out\"}",
    )
}

/// The query string's `name`, or `None` when absent.
fn query_param(query: Option<&str>, name: &str) -> Option<String> {
    query.and_then(|query| {
        url::form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
    })
}

fn req_string(body: &Value, name: &str) -> Result<String, HttpReply> {
    body.get(name)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| bad_request(format!("{name:?} must be a string")))
}

fn opt_string(body: &Value, name: &str) -> Result<Option<String>, HttpReply> {
    match body.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(bad_request(format!("{name:?} must be a string"))),
    }
}

fn opt_object(body: &Value, name: &str) -> Result<Option<String>, HttpReply> {
    match body.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) | Some(Value::Array(_)) => Ok(Some(body[name].to_string())),
        Some(_) => Err(bad_request(format!("{name:?} must be a JSON value"))),
    }
}

/// The JSON body of a POST, bounded before it is parsed: a garbage batch
/// fails fast instead of swelling the node.
async fn read_json(request: Request<Incoming>) -> Result<Value, HttpReply> {
    if request.method() != hyper::Method::POST {
        return Err(method_not_allowed());
    }
    let body = collect_limited_body(request.into_body(), core::ADMIN_JSON_BODY_MAX_BYTES)
        .await
        .map_err(|error| body_read_error("admin", error))?;
    serde_json::from_slice(&body)
        .map_err(|error| bad_request(format!("invalid request body: {error}")))
}

/// One operator call to a reserved cell, through the same local dispatch
/// `/runtime/` uses. The operator-ingress marker is set: the gate above
/// already authenticated the caller, and the cell's operator branches
/// refuse a request that does not carry it. The reply passes through
/// untouched — status and body — so a cell's error mapping is the API's
/// error mapping.
async fn dispatch_operator(
    app: &AppHandle,
    scope: String,
    payload: Value,
    timeout: std::time::Duration,
) -> HttpReply {
    let body = match serde_json::to_vec(&payload) {
        Ok(body) => body,
        Err(error) => return server_error(format!("encode the admin call: {error}")),
    };
    let dispatch = dispatch_cell_fetch(
        app,
        scope,
        None,
        "http://cell/".to_string(),
        "POST".to_string(),
        cello::js::RequestBody::Bytes(Bytes::from(body)),
        vec![("content-type".to_string(), "application/json".to_string())],
        true,
    );
    match tokio::time::timeout(timeout, dispatch).await {
        Ok(reply) => reply,
        Err(_) => gateway_timeout(),
    }
}

/// Re-shape a successful dispatch reply, passing failures through
/// untouched. The cell owns the error mapping; this only interprets 200s.
///
/// The cell fetch protocol envelopes every answer in `{result}` (and every
/// refusal in `{error}`); the envelope is transport, not operation data —
/// the CLI strips it before printing — so the admin surface strips it too
/// and callers parse one document, not two.
async fn map_ok_json(
    reply: HttpReply,
    shape: impl FnOnce(Value) -> Result<Value, String>,
) -> HttpReply {
    let status = reply.status();
    let body = match reply.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(error) => return server_error(format!("read the cell reply: {error}")),
    };
    if status != StatusCode::OK {
        return response(status, body);
    }
    let value: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => {
            return response(
                StatusCode::BAD_GATEWAY,
                "{\"error\":\"the cell answered 200 with an unreadable body\"}",
            );
        }
    };
    let value = value.get("result").cloned().unwrap_or(value);
    match shape(value) {
        Ok(shaped) => response(StatusCode::OK, shaped.to_string()),
        Err(error) => response(
            StatusCode::BAD_GATEWAY,
            serde_json::json!({ "error": error }).to_string(),
        ),
    }
}

/// Pass a dispatch reply through with only the envelope stripped: the
/// status and the operation data cross untouched, the transport wrapper
/// does not.
async fn pass_call(
    app: &AppHandle,
    scope: String,
    payload: Value,
    timeout: std::time::Duration,
) -> HttpReply {
    map_ok_json(dispatch_operator(app, scope, payload, timeout).await, Ok).await
}

// ---- D1 -----------------------------------------------------------------

async fn d1_query(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let database_id = match req_string(&body, "database_id") {
        Ok(id) => id,
        Err(reply) => return reply,
    };
    let sql = match req_string(&body, "sql") {
        Ok(sql) => sql,
        Err(reply) => return reply,
    };
    let params = match body.get("params") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(params)) => params.clone(),
        Some(_) => return bad_request("\"params\" must be an array"),
    };
    let reply = dispatch_operator(
        app,
        core::d1_scope_for(&database_id),
        core::d1_query_payload(&sql, params),
        core::D1_CALL_TIMEOUT,
    )
    .await;
    // One statement in, one answer out: the query is the statements
    // protocol with a single statement, and the reply is its answer.
    map_ok_json(reply, |value| {
        value
            .as_array()
            .and_then(|answers| answers.first().cloned())
            .ok_or_else(|| "the database reply carried no rows".to_string())
    })
    .await
}

async fn d1_execute(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let database_id = match req_string(&body, "database_id") {
        Ok(id) => id,
        Err(reply) => return reply,
    };
    let sql = match req_string(&body, "sql") {
        Ok(sql) => sql,
        Err(reply) => return reply,
    };
    pass_call(
        app,
        core::d1_scope_for(&database_id),
        core::d1_exec_payload(&sql),
        core::D1_CALL_TIMEOUT,
    )
    .await
}

async fn d1_batch(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::POST {
        return method_not_allowed();
    }
    let body = match collect_limited_body(request.into_body(), core::BATCH_MAX_BYTES)
        .await
        .map_err(|error| body_read_error("admin", error))
    {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let statements: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => return bad_request(format!("invalid request body: {error}")),
    };
    // The batch document rides at the top level — a JSON array of
    // `{"sql", "params"}` — with the database beside it.
    let database_id = match statements
        .get("database_id")
        .and_then(Value::as_str)
        .map(str::to_string)
    {
        Some(id) if !id.is_empty() => id,
        _ => return bad_request("\"database_id\" must be a string"),
    };
    let items = match statements.get("statements") {
        Some(items) => items,
        None => return bad_request("\"statements\" must be an array of {\"sql\", \"params\"}"),
    };
    let parsed = match core::parse_batch_input(&items.to_string()) {
        Ok(parsed) => parsed,
        Err(error) => return bad_request(error),
    };
    pass_call(
        app,
        core::d1_scope_for(&database_id),
        core::d1_batch_payload(&parsed),
        core::D1_CALL_TIMEOUT,
    )
    .await
}

async fn d1_schema(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::GET {
        return method_not_allowed();
    }
    let Some(database_id) = query_param(request.uri().query(), "database_id") else {
        return bad_request("\"database_id\" must be a string");
    };
    if database_id.is_empty() {
        return bad_request("\"database_id\" must be a string");
    }
    let reply = dispatch_operator(
        app,
        core::d1_scope_for(&database_id),
        core::d1_schema_query(),
        core::D1_CALL_TIMEOUT,
    )
    .await;
    map_ok_json(reply, |value| {
        let answer = value
            .as_array()
            .and_then(|answers| answers.first())
            .ok_or_else(|| "the database reply carried no rows".to_string())?;
        let columns: Vec<&str> = answer
            .get("columns")
            .and_then(Value::as_array)
            .map(|columns| columns.iter().filter_map(Value::as_str).collect::<Vec<_>>())
            .unwrap_or_default();
        let rows = answer
            .get("rows")
            .and_then(Value::as_array)
            .ok_or_else(|| "the database reply carried no rows".to_string())?;
        // Positional rows become objects: `sqlite_master` answers
        // (type, name, tbl_name, sql), and the index of each column is
        // what ties a cell to its name.
        let position = |name: &str| columns.iter().position(|column| *column == name);
        let entries = rows
            .iter()
            .filter_map(Value::as_array)
            .map(|row| {
                let cell = |name: &str| {
                    position(name)
                        .and_then(|index| row.get(index))
                        .cloned()
                        .unwrap_or(Value::Null)
                };
                serde_json::json!({
                    "type": cell("type"),
                    "name": cell("name"),
                    "tbl_name": cell("tbl_name"),
                    "sql": cell("sql"),
                })
            })
            .collect::<Vec<_>>();
        Ok(serde_json::json!({ "entries": entries }))
    })
    .await
}

async fn d1_export(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let database_id = match req_string(&body, "database_id") {
        Ok(id) => id,
        Err(reply) => return reply,
    };
    let tables = match body.get("tables") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(tables)) => {
            let mut names = Vec::with_capacity(tables.len());
            for table in tables {
                match table.as_str() {
                    Some(name) => names.push(name.to_string()),
                    None => return bad_request("\"tables\" must be an array of strings"),
                }
            }
            names
        }
        Some(_) => return bad_request("\"tables\" must be an array of strings"),
    };
    let flag = |name: &str| match body.get(name) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(_) => Err(bad_request(format!("{name:?} must be a boolean"))),
    };
    let no_schema = match flag("no_schema") {
        Ok(flag) => flag,
        Err(reply) => return reply,
    };
    let no_data = match flag("no_data") {
        Ok(flag) => flag,
        Err(reply) => return reply,
    };
    if no_schema && no_data {
        return bad_request("no_schema and no_data together select nothing");
    }
    pass_call(
        app,
        core::d1_scope_for(&database_id),
        core::d1_export_payload(&tables, no_schema, no_data),
        core::D1_CALL_TIMEOUT,
    )
    .await
}

async fn d1_size(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::GET {
        return method_not_allowed();
    }
    let Some(database_id) = query_param(request.uri().query(), "database_id") else {
        return bad_request("\"database_id\" must be a string");
    };
    if database_id.is_empty() {
        return bad_request("\"database_id\" must be a string");
    }
    let scope = core::d1_scope_for(&database_id);
    let Some(bucket) = app.deploy_bucket.clone() else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"error\":\"no deployment bucket\"}",
        );
    };
    // Proven never materialized: waking a never-claimed cell is what
    // creates it, and a quota read must not create the thing it measures.
    // A bucket that cannot answer makes the size unknown rather than zero.
    let materialized = match core::d1_has_identity(&bucket, &scope).await {
        Ok(materialized) => materialized,
        Err(error) => {
            return response(
                StatusCode::BAD_GATEWAY,
                serde_json::json!({ "error": format!("measure the database: {error:#}") })
                    .to_string(),
            );
        }
    };
    if !materialized {
        return response(
            StatusCode::OK,
            serde_json::json!({
                "version": cello::storage::D1_SIZE_VERSION,
                "bytes": 0,
                "materialized": false,
            })
            .to_string(),
        );
    }
    let reply = dispatch_operator(app, scope, core::d1_size_payload(), core::D1_SIZE_TIMEOUT).await;
    map_ok_json(reply, |mut value| {
        value["materialized"] = Value::Bool(true);
        Ok(value)
    })
    .await
}

fn migration_table(body: &Value) -> Result<String, HttpReply> {
    let table = match body.get("table") {
        None | Some(Value::Null) => "d1_migrations".to_string(),
        Some(Value::String(table)) => table.clone(),
        Some(_) => return Err(bad_request("\"table\" must be a string")),
    };
    core::validate_migration_table(&table).map_err(bad_request)?;
    Ok(table)
}

async fn d1_migrations_pending(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let database_id = match req_string(&body, "database_id") {
        Ok(id) => id,
        Err(reply) => return reply,
    };
    let table = match migration_table(&body) {
        Ok(table) => table,
        Err(reply) => return reply,
    };
    let names = match body.get("names") {
        Some(Value::Array(names)) => {
            let mut out = Vec::with_capacity(names.len());
            for name in names {
                match name.as_str() {
                    Some(name) => out.push(name.to_string()),
                    None => return bad_request("\"names\" must be an array of strings"),
                }
            }
            out
        }
        _ => return bad_request("\"names\" must be an array of strings"),
    };
    let query = match core::d1_applied_query(&table) {
        Ok(query) => query,
        Err(error) => return bad_request(error),
    };
    // The ledger may not exist yet: a database that never migrated
    // answers an empty pending set, not `no such table`.
    let ensured = dispatch_operator(
        app,
        core::d1_scope_for(&database_id),
        core::d1_ledger_ensure_payload(&table),
        core::D1_CALL_TIMEOUT,
    )
    .await;
    if ensured.status() != StatusCode::OK {
        return ensured;
    }
    let reply = dispatch_operator(
        app,
        core::d1_scope_for(&database_id),
        query,
        core::D1_CALL_TIMEOUT,
    )
    .await;
    map_ok_json(reply, |value| {
        let answer = value
            .as_array()
            .and_then(|answers| answers.first())
            .ok_or_else(|| "the database reply carried no rows".to_string())?;
        let applied = answer
            .get("rows")
            .and_then(Value::as_array)
            .ok_or_else(|| "the database reply carried no rows".to_string())?;
        let applied = applied
            .iter()
            .filter_map(Value::as_array)
            .filter_map(|row| row.first().and_then(Value::as_str))
            .collect::<std::collections::BTreeSet<_>>();
        let pending = names
            .iter()
            .filter(|name| !applied.contains(name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        Ok(serde_json::json!({ "pending": pending }))
    })
    .await
}

async fn d1_migrations_apply(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let database_id = match req_string(&body, "database_id") {
        Ok(id) => id,
        Err(reply) => return reply,
    };
    let table = match migration_table(&body) {
        Ok(table) => table,
        Err(reply) => return reply,
    };
    let migrations = match body.get("migrations") {
        Some(Value::Array(migrations)) => migrations.clone(),
        _ => return bad_request("\"migrations\" must be an array of {\"name\", \"sql\"}"),
    };
    let scope = core::d1_scope_for(&database_id);
    let mut applied = Vec::with_capacity(migrations.len());
    for (index, migration) in migrations.iter().enumerate() {
        let name = match migration.get("name").and_then(Value::as_str) {
            Some(name) => name,
            None => return bad_request(format!("migration {index} needs a \"name\" string")),
        };
        let sql = match migration.get("sql").and_then(Value::as_str) {
            Some(sql) => sql,
            None => return bad_request(format!("migration {index} needs a \"sql\" string")),
        };
        // One at a time, stopping at the first failure like the CLI:
        // each apply is its own transaction, so a failure rolls back to
        // the migrations already recorded.
        let reply = dispatch_operator(
            app,
            scope.clone(),
            core::d1_migrate_payload(name, sql, &table),
            core::D1_CALL_TIMEOUT,
        )
        .await;
        if reply.status() != StatusCode::OK {
            return reply;
        }
        applied.push(name.to_string());
    }
    response(
        StatusCode::OK,
        serde_json::json!({ "applied": applied }).to_string(),
    )
}

// ---- KV -----------------------------------------------------------------

async fn kv_get(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let namespace = match req_string(&body, "namespace") {
        Ok(namespace) => namespace,
        Err(reply) => return reply,
    };
    let key = match req_string(&body, "key") {
        Ok(key) => key,
        Err(reply) => return reply,
    };
    pass_call(
        app,
        core::kv_scope_for(&namespace, Some(&key)),
        core::kv_get_payload(&key),
        core::KV_CALL_TIMEOUT,
    )
    .await
}

async fn kv_put(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let namespace = match req_string(&body, "namespace") {
        Ok(namespace) => namespace,
        Err(reply) => return reply,
    };
    let key = match req_string(&body, "key") {
        Ok(key) => key,
        Err(reply) => return reply,
    };
    let encoded = match req_string(&body, "value_base64") {
        Ok(encoded) => encoded,
        Err(reply) => return reply,
    };
    let bytes = match core::decode_base64(&encoded) {
        Some(bytes) => bytes,
        None => return bad_request("\"value_base64\" is not valid base64"),
    };
    let metadata = match opt_object(&body, "metadata") {
        Ok(metadata) => metadata,
        Err(reply) => return reply,
    };
    let expiration = body.get("expiration").cloned();
    let expiration_ttl = body.get("expirationTtl").cloned();
    pass_call(
        app,
        core::kv_scope_for(&namespace, Some(&key)),
        core::kv_put_payload(
            &key,
            &bytes,
            metadata.as_deref(),
            expiration,
            expiration_ttl,
        ),
        core::KV_CALL_TIMEOUT,
    )
    .await
}

fn req_keys(body: &Value) -> Result<Vec<String>, HttpReply> {
    match body.get("keys") {
        Some(Value::Array(keys)) => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                match key.as_str() {
                    Some(key) => out.push(key.to_string()),
                    None => return Err(bad_request("\"keys\" must be an array of strings")),
                }
            }
            if out.is_empty() {
                return Err(bad_request("\"keys\" must not be empty"));
            }
            Ok(out)
        }
        _ => Err(bad_request("\"keys\" must be an array of strings")),
    }
}

async fn kv_delete(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let namespace = match req_string(&body, "namespace") {
        Ok(namespace) => namespace,
        Err(reply) => return reply,
    };
    let keys = match req_keys(&body) {
        Ok(keys) => keys,
        Err(reply) => return reply,
    };
    // Deleted like the CLI deletes: the first key picks the cell, because
    // a multi-key delete spans shards only once there is more than one.
    let scope = core::kv_scope_for(&namespace, keys.first().map(String::as_str));
    let reply = dispatch_operator(
        app,
        scope,
        core::kv_delete_payload(&keys),
        core::KV_CALL_TIMEOUT,
    )
    .await;
    map_ok_json(reply, |_| Ok(serde_json::json!({ "ok": true }))).await
}

async fn kv_list(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let namespace = match req_string(&body, "namespace") {
        Ok(namespace) => namespace,
        Err(reply) => return reply,
    };
    let prefix = opt_string(&body, "prefix").map(|prefix| prefix.unwrap_or_default());
    let prefix = match prefix {
        Ok(prefix) => prefix,
        Err(reply) => return reply,
    };
    let after = opt_string(&body, "after").map(|after| after.unwrap_or_default());
    let after = match after {
        Ok(after) => after,
        Err(reply) => return reply,
    };
    let limit = match body.get("limit") {
        None | Some(Value::Null) => core::kv_list_limit(None),
        Some(Value::Number(limit)) => core::kv_list_limit(limit.as_i64()),
        Some(_) => return bad_request("\"limit\" must be a number"),
    };
    pass_call(
        app,
        core::kv_scope_for(&namespace, None),
        core::kv_list_payload(&prefix, limit, &after),
        core::KV_CALL_TIMEOUT,
    )
    .await
}

async fn kv_info(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::GET {
        return method_not_allowed();
    }
    let Some(namespace) = query_param(request.uri().query(), "namespace") else {
        return bad_request("\"namespace\" must be a string");
    };
    if namespace.is_empty() {
        return bad_request("\"namespace\" must be a string");
    }
    pass_call(
        app,
        core::kv_scope_for(&namespace, None),
        core::kv_info_payload(),
        core::KV_CALL_TIMEOUT,
    )
    .await
}

async fn kv_bulk_put(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let namespace = match req_string(&body, "namespace") {
        Ok(namespace) => namespace,
        Err(reply) => return reply,
    };
    let entries = match body.get("entries") {
        Some(Value::Array(entries)) => entries.clone(),
        _ => {
            return bad_request("\"entries\" must be an array of {\"key\", \"value_base64\"}");
        }
    };
    let scope = core::kv_scope_for(&namespace, None);
    let mut wrote = 0_usize;
    for (index, entry) in entries.iter().enumerate() {
        let key = match entry.get("key").and_then(Value::as_str) {
            Some(key) => key,
            None => return bad_request(format!("entry {index} needs a \"key\" string")),
        };
        let encoded = match entry.get("value_base64").and_then(Value::as_str) {
            Some(encoded) => encoded,
            None => return bad_request(format!("entry {index} needs a \"value_base64\" string")),
        };
        let bytes = match core::decode_base64(encoded) {
            Some(bytes) => bytes,
            None => {
                return bad_request(format!(
                    "entry {index} \"value_base64\" is not valid base64"
                ));
            }
        };
        let metadata = match entry.get("metadata") {
            None | Some(Value::Null) => None,
            Some(Value::Object(_)) | Some(Value::Array(_)) => Some(entry["metadata"].to_string()),
            Some(_) => {
                return bad_request(format!("entry {index} \"metadata\" must be a JSON value"));
            }
        };
        // One request per entry, and the cell validates each: the binding's
        // key ceiling is the *binding's*, so a bulk seed that inherited it
        // would fail a large import at key 101.
        let reply = dispatch_operator(
            app,
            scope.clone(),
            core::kv_put_payload(
                key,
                &bytes,
                metadata.as_deref(),
                entry.get("expiration").cloned(),
                entry.get("expirationTtl").cloned(),
            ),
            core::KV_CALL_TIMEOUT,
        )
        .await;
        if reply.status() != StatusCode::OK {
            return reply;
        }
        wrote += 1;
    }
    response(
        StatusCode::OK,
        serde_json::json!({ "ok": true, "wrote": wrote }).to_string(),
    )
}

async fn kv_bulk_delete(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let namespace = match req_string(&body, "namespace") {
        Ok(namespace) => namespace,
        Err(reply) => return reply,
    };
    let keys = match req_keys(&body) {
        Ok(keys) => keys,
        Err(reply) => return reply,
    };
    let scope = core::kv_scope_for(&namespace, keys.first().map(String::as_str));
    let mut deleted = 0_usize;
    for chunk in keys.chunks(cello_logic::kv::MAX_BULK_KEYS) {
        let reply = dispatch_operator(
            app,
            scope.clone(),
            core::kv_delete_payload(chunk),
            core::KV_CALL_TIMEOUT,
        )
        .await;
        if reply.status() != StatusCode::OK {
            return reply;
        }
        deleted += chunk.len();
    }
    response(
        StatusCode::OK,
        serde_json::json!({ "ok": true, "deleted": deleted }).to_string(),
    )
}

// ---- R2 -----------------------------------------------------------------

/// The store behind the node's `r2_buckets` bindings, or the reason there
/// is none: a node with no bucket has nowhere to put a blob, and every op
/// says so rather than pretending.
fn r2_store_ready() -> Result<(), HttpReply> {
    match core::r2_store_ready() {
        Ok(()) => Ok(()),
        Err(error) => Err(response(
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({ "error": error }).to_string(),
        )),
    }
}

async fn r2_get(request: Request<Incoming>, _app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::GET {
        return method_not_allowed();
    }
    let query = request.uri().query().unwrap_or_default().to_string();
    let (Some(bucket), Some(key)) = (
        query_param(Some(&query), "bucket"),
        query_param(Some(&query), "key"),
    ) else {
        return bad_request("\"bucket\" and \"key\" are required");
    };
    if bucket.is_empty() || key.is_empty() {
        return bad_request("\"bucket\" and \"key\" are required");
    }
    if let Err(reply) = r2_store_ready() {
        return reply;
    }
    match core::r2_read(&bucket, &key).await {
        Err(error) => response(
            StatusCode::BAD_GATEWAY,
            serde_json::json!({ "error": error }).to_string(),
        ),
        Ok(cello::bucket::BlobRead::Missing) => response(
            StatusCode::NOT_FOUND,
            core::r2_not_found(&bucket, &key).to_string(),
        ),
        Ok(cello::bucket::BlobRead::Unmet(meta)) => response(
            StatusCode::PRECONDITION_FAILED,
            core::r2_head_json(&key, &meta).to_string(),
        ),
        Ok(cello::bucket::BlobRead::Hit(blob)) => {
            // Streamed rather than collected: a release artifact is
            // routinely larger than the memory its reader allows itself.
            let stream = futures_util::StreamExt::map(blob.body, |chunk| {
                chunk
                    .map(|bytes| hyper::body::Frame::data(Bytes::from(bytes)))
                    .map_err(std::io::Error::other)
            });
            let mut builder = hyper::Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/octet-stream")
                .header("content-length", blob.range.1.to_string());
            if let Some(etag) = blob.meta.etag.as_deref() {
                builder = builder.header("etag", etag);
            }
            match builder.body(http_body_util::StreamBody::new(stream).boxed_unsync()) {
                Ok(reply) => reply,
                Err(error) => server_error(format!("shape the object reply: {error}")),
            }
        }
    }
}

async fn r2_head(request: Request<Incoming>, _app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::GET {
        return method_not_allowed();
    }
    let query = request.uri().query().unwrap_or_default().to_string();
    let (Some(bucket), Some(key)) = (
        query_param(Some(&query), "bucket"),
        query_param(Some(&query), "key"),
    ) else {
        return bad_request("\"bucket\" and \"key\" are required");
    };
    if bucket.is_empty() || key.is_empty() {
        return bad_request("\"bucket\" and \"key\" are required");
    }
    if let Err(reply) = r2_store_ready() {
        return reply;
    }
    match core::r2_head(&bucket, &key).await {
        Err(error) => response(
            StatusCode::BAD_GATEWAY,
            serde_json::json!({ "error": error }).to_string(),
        ),
        Ok(None) => response(
            StatusCode::NOT_FOUND,
            core::r2_not_found(&bucket, &key).to_string(),
        ),
        Ok(Some(meta)) => response(StatusCode::OK, core::r2_head_json(&key, &meta).to_string()),
    }
}

async fn r2_put(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::PUT {
        return method_not_allowed();
    }
    let query = request.uri().query().unwrap_or_default().to_string();
    let headers = request.headers().clone();
    let (Some(bucket), Some(key)) = (
        query_param(Some(&query), "bucket"),
        query_param(Some(&query), "key"),
    ) else {
        return bad_request("\"bucket\" and \"key\" are required");
    };
    if bucket.is_empty() || key.is_empty() {
        return bad_request("\"bucket\" and \"key\" are required");
    }
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    };
    let options = match core::r2_put_options_json(
        header("x-cello-r2-http").as_deref(),
        header("x-cello-r2-custom").as_deref(),
    ) {
        Ok(options) => options,
        Err(error) => return bad_request(error),
    };
    if let Err(reply) = r2_store_ready() {
        return reply;
    }
    // Frames arrive and leave in pieces, so neither has to fit in memory.
    // The total is capped at the node's own ingress bound: an object
    // larger than the node would serve to a Worker is refused here too.
    let cap = app.max_request_body_bytes as u64;
    // A declared Content-Length past the cap is refused before a byte
    // moves and before the store opens anything; without one the running
    // total below stops the body at the same bound. Either way the
    // answer is 413.
    let declared = headers
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|declared| declared > cap) {
        return response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "{\"error\":\"object body too large\"}",
        );
    }
    let mut put = match core::r2_put_begin(bucket.clone(), key.clone(), &options) {
        Ok(put) => put,
        Err(error) => return bad_request(error),
    };
    // Every exit past this point aborts first: past one part the store
    // holds an open multipart upload, and a dropped handle would orphan
    // its staged parts. `finish` aborts its own refusals; the abort
    // below is a no-op once it has taken the upload.
    let mut total = 0_u64;
    let mut body = request.into_body();
    loop {
        let frame = match body.frame().await {
            Some(Ok(frame)) => frame,
            // A client that went away mid-body leaves the same orphan a
            // refused body would, so the upload goes away the same way.
            Some(Err(error)) => {
                put.abort().await;
                return bad_request(format!("read the object body: {error}"));
            }
            None => break,
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        total = total.saturating_add(data.len() as u64);
        if total > cap {
            put.abort().await;
            return response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "{\"error\":\"object body too large\"}",
            );
        }
        // A frame is already bounded by the transport; split only past
        // the megabyte so one chatty connection cannot hold an arbitrary
        // piece while the store waits for a part.
        for chunk in data.chunks(PUT_CHUNK_TARGET) {
            if let Err(error) = put.push(chunk.to_vec()).await {
                put.abort().await;
                return response(
                    StatusCode::BAD_GATEWAY,
                    serde_json::json!({ "error": error }).to_string(),
                );
            }
        }
    }
    let reply = match put.finish().await {
        Ok(answer) => response(StatusCode::OK, answer),
        Err(error) => bad_request(error),
    };
    put.abort().await;
    reply
}

async fn r2_delete(request: Request<Incoming>, _app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let bucket = match req_string(&body, "bucket") {
        Ok(bucket) => bucket,
        Err(reply) => return reply,
    };
    let keys = match req_keys(&body) {
        Ok(keys) => keys,
        Err(reply) => return reply,
    };
    if let Err(reply) = r2_store_ready() {
        return reply;
    }
    // Removing an absent key succeeds, as on R2: the count names the
    // keys the request carried, not the keys the store removed.
    match core::r2_delete(&bucket, &keys).await {
        Ok(()) => response(
            StatusCode::OK,
            serde_json::json!({ "ok": true, "deleted": keys.len() }).to_string(),
        ),
        Err(error) => response(
            StatusCode::BAD_GATEWAY,
            serde_json::json!({ "error": error }).to_string(),
        ),
    }
}

async fn r2_list(request: Request<Incoming>, _app: &AppHandle) -> HttpReply {
    let body = match read_json(request).await {
        Ok(body) => body,
        Err(reply) => return reply,
    };
    let bucket = match req_string(&body, "bucket") {
        Ok(bucket) => bucket,
        Err(reply) => return reply,
    };
    let prefix = opt_string(&body, "prefix").map(|prefix| prefix.unwrap_or_default());
    let prefix = match prefix {
        Ok(prefix) => prefix,
        Err(reply) => return reply,
    };
    let delimiter = match opt_string(&body, "delimiter") {
        Ok(delimiter) => delimiter,
        Err(reply) => return reply,
    };
    let cursor = match opt_string(&body, "cursor") {
        Ok(cursor) => cursor,
        Err(reply) => return reply,
    };
    let start_after = match opt_string(&body, "start_after") {
        Ok(start_after) => start_after,
        Err(reply) => return reply,
    };
    let limit = match body.get("limit") {
        None | Some(Value::Null) => DEFAULT_PAGE_LIMIT,
        Some(Value::Number(limit)) => limit.as_u64().unwrap_or(DEFAULT_PAGE_LIMIT as u64) as usize,
        Some(_) => return bad_request("\"limit\" must be a number"),
    };
    if let Err(reply) = r2_store_ready() {
        return reply;
    }
    match core::r2_list_page(
        &bucket,
        &prefix,
        delimiter.as_deref(),
        limit,
        cursor.as_deref(),
        start_after.as_deref(),
    )
    .await
    {
        Ok(page) => response(StatusCode::OK, page.to_string()),
        // The store reports what went wrong in its own words: a cursor it
        // did not issue names the cursor, a backend failure names the
        // backend. Either way the operator sees the reason, not a code.
        Err(error) => bad_request(error),
    }
}

// ---- cells --------------------------------------------------------------

async fn cells(request: Request<Incoming>, app: &AppHandle) -> HttpReply {
    if request.method() != hyper::Method::GET {
        return method_not_allowed();
    }
    let query = request.uri().query().unwrap_or_default().to_string();
    let class = query_param(Some(&query), "class");
    if let Some(class) = class.as_deref() {
        if class.contains(':') || !cello_logic::cell::valid_cell_scope(class) {
            return bad_request(format!(
                "a cell class uses ASCII letters, digits, and `_ - . $`, not {class:?}"
            ));
        }
    }
    let limit = query_param(Some(&query), "limit")
        .and_then(|limit| limit.parse::<usize>().ok())
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, DEFAULT_PAGE_LIMIT);
    let after = query_param(Some(&query), "after");
    let page_token = query_param(Some(&query), "page_token");
    let Some(bucket) = app.deploy_bucket.clone() else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"error\":\"no deployment bucket\"}",
        );
    };
    // The cursor an operator sees is the scope; the store resumes from a
    // child of `cells/`, so the raw scope would silently match nothing.
    let start_after = after.as_deref().map(|scope| format!("cells/{scope}"));
    let page = match bucket
        .common_prefixes_page(
            &core::cell_list_prefix(class.as_deref()),
            start_after.as_deref(),
            page_token,
            limit,
        )
        .await
    {
        Ok(page) => page,
        Err(error) => {
            return response(
                StatusCode::BAD_GATEWAY,
                serde_json::json!({ "error": format!("enumerate cells: {error:#}") }).to_string(),
            );
        }
    };
    let scopes = core::cell_scopes_from_prefixes(page.prefixes, class.as_deref(), after.as_deref())
        .collect::<Vec<_>>();
    let mut out = serde_json::json!({ "scopes": scopes });
    if let Some(token) = page.page_token {
        out["page_token"] = Value::String(token);
    }
    response(StatusCode::OK, out.to_string())
}
