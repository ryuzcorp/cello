//! The operator data-plane core: the request payloads, reply shapes, caps,
//! and deadlines the `cello d1|kv|r2|cell` CLIs and the node's
//! `/_cello/admin/v1` HTTP API both speak.
//!
//! The fleet's D1, KV, and cell-listing transports stay where they are — the
//! CLI signs fleet requests through [`crate::ops::operator_cell`], the node
//! dispatches locally through its own runtime — but the JSON protocol each
//! reserved cell answers is defined exactly once, here. A payload builder
//! that disagreed with the cell it targets would fail closed (the cell
//! names the operation it refuses), so sharing the builders is what keeps
//! the two callers from drifting. Nothing here touches stdout, files, or
//! the process environment: presentation stays in the CLIs, HTTP framing
//! stays in the node's admin route.

use anyhow::{anyhow, Context};
use object_store::MultipartUpload as _;
use serde_json::Value;
use std::time::Duration;

// ---- call budgets --------------------------------------------------------
//
// One call's end-to-end bound. These are the same values the CLIs hand
// their fleet transport (`Subject::timeout`), so an HTTP caller waits no
// longer and no shorter than the CLI it replaces. A migration on a large
// table is not a diagnostic ping, and a size read may have to restore a
// cold owner first, so D1 carries its own bound per operation kind.

/// A D1 statement, export, batch, or migration call.
pub const D1_CALL_TIMEOUT: Duration = Duration::from_secs(120);
/// A D1 size read: long enough for a cold-owner restore, never unbounded.
pub const D1_SIZE_TIMEOUT: Duration = Duration::from_secs(60);
/// A KV call: a bulk seed is not a migration, a namespace read is not one
/// either, so between the two.
pub const KV_CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Bytes one D1 batch may carry, over stdin or over HTTP. The batch crosses
/// to the owner as one request, and the request body the route accepts
/// reaches far past this; the cap exists so a redirected garbage file —
/// or a garbage POST — fails fast instead of swelling the command.
pub const BATCH_MAX_BYTES: usize = 32 * 1024 * 1024;

/// The largest JSON control body an admin route accepts. D1 batches are
/// capped separately above; this covers a large KV value in its base64
/// envelope and a long R2 delete key list with room to spare.
pub const ADMIN_JSON_BODY_MAX_BYTES: usize = 64 << 20;

// ---- D1 -----------------------------------------------------------------

/// One batch statement: exactly one prepared statement with its binds, as
/// D1's `batch()` takes them.
#[derive(Debug, Clone)]
pub struct BatchStatement {
    pub sql: String,
    pub params: Vec<Value>,
}

/// The cell scope for a database identity: the same derivation the binding
/// uses, so an admin call and a Worker's `env.DB` address the same cell.
/// A formatting disagreement here would not fail: it would silently address
/// a second, empty database.
pub fn d1_scope_for(database_identity: &str) -> String {
    crate::js::d1_cell_scope(database_identity)
}

/// The operator's `exec` payload: the CLI asks for rows, the Worker
/// binding's `exec()` never does, so the flag is what tells the two apart.
pub fn d1_exec_payload(sql: &str) -> Value {
    serde_json::json!({ "exec": { "sql": sql, "rows": true } })
}

/// One statement's rows, as `all()` would shape them.
pub fn d1_query_payload(sql: &str, params: Vec<Value>) -> Value {
    serde_json::json!({ "statements": [{ "sql": sql, "params": params }] })
}

/// One transactional batch, run by the Worker's own `__d1Batch`, so the two
/// share one implementation rather than two.
pub fn d1_batch_payload(statements: &[BatchStatement]) -> Value {
    serde_json::json!({
        "batch": {
            "statements": statements.iter().map(|statement| {
                serde_json::json!({ "sql": statement.sql, "params": statement.params })
            }).collect::<Vec<_>>(),
        },
    })
}

/// The live database as SQL, read under one transaction on the owner:
/// schema beside data in creation order, a single snapshot even while the
/// database takes writes.
pub fn d1_export_payload(tables: &[String], no_schema: bool, no_data: bool) -> Value {
    serde_json::json!({
        "export": { "tables": tables, "no_schema": no_schema, "no_data": no_data },
    })
}

/// The operator's quota reading. The owner measures from its live SQLite
/// and answers a typed error when it cannot; no default crosses this
/// boundary, so a missing or unrecognized reply is an error rather than a
/// zero size.
pub fn d1_size_payload() -> Value {
    serde_json::json!({
        "size": { "version": crate::storage::D1_SIZE_VERSION },
    })
}

/// The cell applies the file and records it in one transaction, so a
/// migration that fails part-way rolls back whole and a re-run starts
/// clean. The name reaches the bookkeeping row as a bound parameter, and a
/// file that ends in a comment or an unterminated statement is refused by
/// the cell rather than repaired by a guess here.
pub fn d1_migrate_payload(name: &str, sql: &str, table: &str) -> Value {
    serde_json::json!({
        "migrate": { "name": name, "sql": sql, "table": table },
    })
}

/// Whether `table` is safe to join into the ledger SQL as an identifier.
/// The same plain-identifier rule the deployment config enforces on
/// `migrations_table`: anything else is refused before it can reach the
/// cell or the CLI's own ledger reads.
pub fn validate_migration_table(table: &str) -> anyhow::Result<()> {
    let mut characters = table.chars();
    let plain = characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !plain {
        anyhow::bail!("migrations table {table:?} is not a plain identifier");
    }
    Ok(())
}

/// Ensure the migrations ledger exists before reading it: the same
/// `CREATE TABLE IF NOT EXISTS` the CLI runs ahead of its own pending
/// check, so a database that never migrated answers an empty ledger
/// rather than `no such table`. The table reaches the SQL as an
/// identifier the caller validated.
pub fn d1_ledger_ensure_payload(table: &str) -> Value {
    d1_exec_payload(&format!(
        "CREATE TABLE IF NOT EXISTS \"{table}\" (\
           id INTEGER PRIMARY KEY AUTOINCREMENT, \
           name TEXT UNIQUE, \
           applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);"
    ))
}

/// The ledger read behind a pending-migrations check: every name the
/// database has recorded, so the caller diffs its files against the
/// answer. The table reaches the SQL as a validated identifier only.
pub fn d1_applied_query(table: &str) -> anyhow::Result<Value> {
    validate_migration_table(table)?;
    Ok(d1_query_payload(
        &format!("SELECT name FROM \"{table}\""),
        Vec::new(),
    ))
}

/// The catalog read behind a schema listing: every table, index, view, and
/// trigger with the SQL that created it, in creation order.
pub fn d1_schema_query() -> Value {
    d1_query_payload(
        "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY rowid",
        Vec::new(),
    )
}

/// The batch document as statements: a JSON array of `{"sql", "params"}`.
/// Structural only — unknown keys are ignored and bind values are the
/// engine's to validate — but every refusal names its statement, because a
/// bare "invalid batch" against fifty statements helps nobody.
pub fn parse_batch_input(input: &str) -> anyhow::Result<Vec<BatchStatement>> {
    let value: Value = serde_json::from_str(input).context("parse the batch as JSON")?;
    let items = value
        .as_array()
        .ok_or_else(|| anyhow!("the batch must be a JSON array of {{\"sql\", \"params\"}}"))?;
    let mut statements = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let object = item.as_object().ok_or_else(|| {
            anyhow!(
                "batch statement {index} must be an object with \"sql\" and optional \"params\""
            )
        })?;
        let sql = object
            .get("sql")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("batch statement {index} needs a \"sql\" string"))?;
        let params = match object.get("params") {
            None => Vec::new(),
            Some(params) => params
                .as_array()
                .ok_or_else(|| anyhow!("batch statement {index} needs \"params\" to be an array"))?
                .to_vec(),
        };
        statements.push(BatchStatement {
            sql: sql.to_string(),
            params,
        });
    }
    Ok(statements)
}

/// Whether `scope`'s cell identity exists in the fleet's durable records.
/// A claim writes `cells/<scope>/own.json` before it opens the epoch's LTX
/// prefix, so either object proves the identity has been materialized at
/// least once. Only when both are absent may a size read report the
/// database as never materialized (zero bytes) without waking it: waking a
/// never-claimed cell is what creates it, and a quota read must not create
/// the thing it measures.
pub async fn d1_has_identity(bucket: &crate::bucket::Bucket, scope: &str) -> anyhow::Result<bool> {
    crate::ops::operator_cell::has_durable_identity(bucket, scope).await
}

// ---- KV -----------------------------------------------------------------

/// Which shard holds one keyed operation. A namespace-wide operation takes
/// shard zero today (`SHARDS` is one); with more than one shard it becomes
/// a fan-out and a merge, which is why the scope always derives through
/// this function rather than inlining shard zero at each call site.
pub fn kv_scope_for(namespace: &str, key: Option<&str>) -> String {
    let shard = match key {
        Some(key) => cello_logic::kv::shard_of(key, cello_logic::kv::SHARDS),
        None => 0,
    };
    crate::js::kv_cell_scope(namespace, shard)
}

/// The largest `limit` a list page carries. The namespace can hold far
/// more keys than an operator wants to read, and each request returns one
/// page, so an unbounded default makes the cost follow the namespace's
/// size rather than the question.
pub fn kv_list_limit(requested: Option<i64>) -> usize {
    cello_logic::kv::list_limit(requested)
}

pub fn kv_get_payload(key: &str) -> Value {
    serde_json::json!({ "op": "get", "key": key })
}

/// The operator's write. The wire uses the existing byte array for an
/// inline value and base64 above the threshold; that choice controls only
/// the transport. The cell still checks the key, value, metadata and
/// deadline, so validation cannot disagree between two processes. The
/// operation name makes the new wire form fail closed on an older node:
/// that node reports an unknown operation instead of interpreting a
/// base64 string as an empty byte array and acknowledging corrupt data.
pub fn kv_put_payload(
    key: &str,
    bytes: &[u8],
    metadata_json: Option<&str>,
    expiration: Option<Value>,
    expiration_ttl: Option<Value>,
) -> Value {
    let large = bytes.len() > cello_logic::kv::MAX_INLINE_VALUE_BYTES;
    serde_json::json!({
        "op": if large { "put-base64" } else { "put" },
        "key": key,
        "value": if large {
            Value::String(encode_base64(bytes))
        } else {
            Value::from(bytes.to_vec())
        },
        "tag": "bytes",
        // Stored as text: the single put passes the operator's JSON
        // document through untouched, and the bulk put stringifies the
        // entry's object once, the way the binding does.
        "metadata": metadata_json,
        "expiration": expiration,
        "expirationTtl": expiration_ttl,
    })
}

pub fn kv_delete_payload(keys: &[String]) -> Value {
    serde_json::json!({ "op": "delete", "keys": keys })
}

pub fn kv_list_payload(prefix: &str, limit: usize, after: &str) -> Value {
    serde_json::json!({
        "op": "list",
        "prefix": prefix,
        "limit": limit,
        "after": after,
    })
}

pub fn kv_info_payload() -> Value {
    serde_json::json!({ "op": "info" })
}

/// The namespace's bytes for one operator read. A large value crosses as
/// base64 with its encoding named; a small one crosses as a byte array.
/// Either way the answer carries what was stored, not a rendering of it.
pub fn decode_kv_bytes(result: &Value) -> anyhow::Result<Vec<u8>> {
    if result.get("valueEncoding").and_then(Value::as_str) == Some("base64") {
        return result
            .get("value")
            .and_then(Value::as_str)
            .and_then(decode_base64)
            .ok_or_else(|| anyhow!("the namespace reply carried invalid base64"));
    }
    result
        .get("value")
        .and_then(Value::as_array)
        .map(|bytes| {
            bytes
                .iter()
                .filter_map(|byte| byte.as_u64().map(|byte| byte as u8))
                .collect()
        })
        .ok_or_else(|| anyhow!("the namespace reply carried no value: {result}"))
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64. Written out rather than taken as a dependency: the
/// engine has no base64 crate, and the KV wire is the only user.
pub fn encode_base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for shift in [18, 12, 6, 0] {
            out.push(B64[((n >> shift) & 0x3f) as usize] as char);
        }
    }
    // Pad to the original length rather than the padded triple.
    let pad = (3 - bytes.len() % 3) % 3;
    out.truncate(out.len() - pad);
    out.push_str(&"=".repeat(pad));
    out
}

pub fn decode_base64(text: &str) -> Option<Vec<u8>> {
    let mut bits = 0_u32;
    let mut have = 0_u32;
    let mut digits = 0_usize;
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    for byte in text.bytes() {
        if byte == b'=' || byte == b'\n' || byte == b'\r' {
            continue;
        }
        let value = B64.iter().position(|candidate| *candidate == byte)? as u32;
        bits = (bits << 6) | value;
        have += 6;
        digits += 1;
        if have >= 8 {
            have -= 8;
            out.push((bits >> have) as u8);
        }
    }
    // A single leftover digit carries six bits, which is not a byte and never
    // a valid encoding. Without this a truncated value decodes to a *shorter*
    // value instead of failing, so a corrupt export would import quietly and
    // the loss would surface as a wrong answer much later.
    if digits % 4 == 1 {
        return None;
    }
    Some(out)
}

// ---- cells --------------------------------------------------------------
//
// The operator's view of the Durable Object instances a fleet holds. A
// fleet bucket can hold millions of cells, and one `LIST` request returns
// at most a thousand children, so a listing's cost is set by how many
// cells exist, not by how many the operator asked to see.

/// The bucket prefix a cell listing walks: every class when no class is
/// named, one class's children when one is.
pub fn cell_list_prefix(class: Option<&str>) -> String {
    class.map_or_else(|| "cells/".to_string(), |class| format!("cells/{class}:"))
}

/// The cell scopes in one page of children, in the order the store listed
/// them. `after` is dropped when it repeats: the store resumes from a key,
/// and every key below `cells/<after>/` sorts after that prefix, so the
/// resumed page lists the boundary child again.
pub fn cell_scopes_from_prefixes<'a>(
    prefixes: impl IntoIterator<Item = String> + 'a,
    class: Option<&'a str>,
    after: Option<&'a str>,
) -> impl Iterator<Item = String> + 'a {
    prefixes
        .into_iter()
        .filter_map(|prefix| prefix.strip_prefix("cells/").map(str::to_string))
        // The scope charset is the engine's storage fence. A prefix that
        // fails it was not written by a Cello node, so listing it would
        // present foreign bucket content as a Durable Object instance.
        .filter(|cell| cello_logic::cell::valid_cell_scope(cell))
        .filter(move |cell| after != Some(cell.as_str()))
        .filter(move |cell| {
            class.is_none_or(|class| {
                cell.split_once(':')
                    .is_some_and(|(cell_class, _)| cell_class == class)
            })
        })
}

// ---- R2 -----------------------------------------------------------------

/// The absent-key error object: the bucket, the key, and nothing else, so
/// a reader that infers a schema from the miss sees the same keys as the
/// hit carries.
pub fn r2_not_found(bucket: &str, key: &str) -> Value {
    serde_json::json!({
        "error": "not_found",
        "bucket": bucket,
        "key": key,
    })
}

/// One object's record in the binding's shape: what a Worker's `head()`
/// returns, with the checksums and storage class the envelope carries.
/// The store's own [`crate::store::r2_store::object_json`] supplies the
/// record; only the metadata keys are renamed to the binding's spelling,
/// so a reader parses `head()` and `list()` one way.
pub fn r2_head_json(key: &str, meta: &crate::bucket::BlobMeta) -> Value {
    let envelope = crate::store::r2_store::object_json(key, meta, None);
    let mut object = envelope.as_object().cloned().unwrap_or_default();
    let take = |object: &mut serde_json::Map<String, Value>, name: &str| {
        object.remove(name).unwrap_or(Value::Null)
    };
    let http = take(&mut object, "http");
    let custom = take(&mut object, "custom");
    object.insert("httpMetadata".to_string(), http);
    object.insert("customMetadata".to_string(), custom);
    Value::Object(object)
}

// ---- R2 service ---------------------------------------------------------
//
// The node's side of the same `r2_buckets` store the CLI opens directly.
// The store is fleet-global (installed once per process), so the admin
// route operates on it without a fleet entrance: the bucket name in the
// request selects the key space, exactly as the CLI's positional does.

/// Whether the process holds an R2 store at all. A node with no bucket
/// (a local run without one) has nowhere to put a blob, and every op says
/// so rather than pretending; the admin route turns this into its 503
/// before any op-specific shaping runs.
pub fn r2_store_ready() -> Result<(), String> {
    crate::store::r2_store::store().map(|_| ())
}

/// The object's record, or `None` when there is no such key.
pub async fn r2_head(bucket: &str, key: &str) -> Result<Option<crate::bucket::BlobMeta>, String> {
    crate::store::r2_store::head(bucket, key).await
}

/// One conditional read, with the body still on the wire. Shared with
/// `cello r2 get`, which drains the body to stdout instead of a response
/// stream.
pub async fn r2_read(bucket: &str, key: &str) -> Result<crate::bucket::BlobRead, String> {
    crate::store::r2_store::read(
        bucket,
        key,
        crate::bucket::BlobRange::Whole,
        &crate::bucket::BlobConditions::default(),
    )
    .await
}

/// Remove every named key. Removing an absent key succeeds, as on R2.
pub async fn r2_delete(bucket: &str, keys: &[String]) -> Result<(), String> {
    crate::store::r2_store::delete(bucket, keys).await
}

/// One listing page in the shape a Worker's `list()` returns, through the
/// same store call the binding makes. `limit` is clamped to the same
/// ceiling the CLI's pages use; a cursor the store did not issue is the
/// empty page with its reason, as R2 answers it.
pub async fn r2_list_page(
    bucket: &str,
    prefix: &str,
    delimiter: Option<&str>,
    limit: usize,
    cursor: Option<&str>,
    start_after: Option<&str>,
) -> Result<Value, String> {
    let request = crate::store::r2_store::list_request(
        prefix,
        cursor,
        start_after,
        limit.clamp(1, crate::cli_output::Bounds::MAX_PAGE),
        delimiter,
        true,
    );
    let page = crate::store::r2_store::list(bucket, &request).await?;
    if let Some(error) = page.get("cursor_error").and_then(Value::as_str) {
        return Err(error.to_string());
    }
    let objects = page
        .get("objects")
        .and_then(Value::as_array)
        .ok_or_else(|| "the listing carried no objects".to_string())?;
    let prefixes = page
        .get("prefixes")
        .and_then(Value::as_array)
        .ok_or_else(|| "the listing carried no prefixes".to_string())?;
    let truncated = page
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut out = serde_json::json!({
        "objects": objects.iter().map(r2_object_json).collect::<Vec<_>>(),
        "delimitedPrefixes": prefixes.clone(),
        "truncated": truncated,
    });
    if truncated {
        if let Some(next) = page.get("cursor").and_then(Value::as_str) {
            out["cursor"] = Value::String(next.to_string());
        }
    }
    Ok(out)
}

/// Validate the put's metadata headers into the options document the
/// store's [`crate::store::r2_store::open_put`] reads. `http` carries the
/// binding's `httpMetadata` fields; `custom` carries `customMetadata` as a
/// JSON object of strings, the way the CLI's `--metadata` flag reads it.
pub fn r2_put_options_json(http: Option<&str>, custom: Option<&str>) -> Result<String, String> {
    let http: Value = match http {
        None => Value::Object(Default::default()),
        Some(text) => serde_json::from_str(text)
            .map_err(|error| format!("invalid R2 http metadata: {error}"))?,
    };
    if !http.is_object() {
        return Err("R2 http metadata must be a JSON object".to_string());
    }
    let custom: Value = match custom {
        None => Value::Object(Default::default()),
        Some(text) => serde_json::from_str(text)
            .map_err(|error| format!("invalid R2 custom metadata: {error}"))?,
    };
    let object = custom
        .as_object()
        .ok_or_else(|| "R2 custom metadata must be a JSON object of strings".to_string())?;
    for (name, value) in object {
        if !value.is_string() {
            return Err(format!(
                "R2 custom metadata value for {name:?} must be a string, because R2 \
                 stores customMetadata as strings"
            ));
        }
    }
    Ok(serde_json::json!({ "http": http, "custom": custom }).to_string())
}

/// An in-progress streamed write. Held across the request body's frames,
/// finished once the body ends.
pub struct R2Put {
    inner: crate::store::r2_store::PutStream,
}

pub fn r2_put_begin(bucket: String, key: String, options_json: &str) -> Result<R2Put, String> {
    Ok(R2Put {
        inner: crate::store::r2_store::open_put(bucket, key, options_json)?,
    })
}

impl R2Put {
    pub async fn push(&mut self, chunk: Vec<u8>) -> Result<(), String> {
        self.inner.push(chunk).await
    }

    pub async fn finish(&mut self) -> Result<String, String> {
        self.inner.finish().await
    }

    /// Abort the store-side upload when the body never arrives whole: a
    /// dropped handle leaves staged parts behind (the reapers abort for
    /// the same reason), so every early return aborts rather than drops.
    /// Calling it after `finish` — or twice — is a no-op.
    pub async fn abort(&mut self) {
        let Some(mut upload) = self.inner.upload.take() else {
            return;
        };
        if let Err(error) = upload.abort().await {
            tracing::warn!(%error, "abandoned R2 streaming write could not be aborted");
        }
    }
}

/// One listed object in the binding's shape: the key, size, etag and
/// upload time the text listing prints, plus the `httpMetadata` and
/// `customMetadata` the `include` half of the request fetched with one
/// head per object.
pub fn r2_object_json(object: &Value) -> Value {
    serde_json::json!({
        "key": object.get("key").and_then(Value::as_str).unwrap_or_default(),
        "size": object.get("size").and_then(Value::as_u64).unwrap_or_default(),
        "etag": object.get("etag").and_then(Value::as_str),
        "uploaded": object.get("uploaded").and_then(Value::as_i64).unwrap_or_default(),
        "httpMetadata": object.get("http").cloned().unwrap_or(serde_json::json!({})),
        "customMetadata": object.get("custom").cloned().unwrap_or(serde_json::json!({})),
    })
}

#[cfg(test)]
mod data_admin_tests {
    use super::*;

    /// Aborting a streaming write releases its store-side upload: past one
    /// part the store holds an open multipart upload, and only the abort
    /// removes it. Aborting twice — or after `finish` took the upload —
    /// is a no-op, and nothing is ever stored.
    #[test]
    fn r2_put_abort_releases_the_open_upload() {
        crate::host_channels::set_r2_store(crate::bucket::Bucket::for_test());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async {
            let mut put = r2_put_begin(
                "abort-probe".to_string(),
                "key".to_string(),
                r#"{"http":{},"custom":{}}"#,
            )
            .expect("begin");
            assert!(put.inner.upload.is_none());
            // Past one part the store holds an open upload.
            put.push(vec![0u8; 9 << 20]).await.expect("push");
            assert!(put.inner.upload.is_some());
            put.abort().await;
            assert!(put.inner.upload.is_none());
            put.abort().await;
            assert!(r2_head("abort-probe", "key").await.expect("head").is_none());
        });
    }
}
