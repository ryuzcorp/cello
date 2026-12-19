// Modified by Ryuz Corp (Cello): staged activation; dev-store single-writer group commit (upstream #310); covering listing index with prefix-bounded LIST (upstream #265).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The persistent object store for `cello dev`.
//!
//! The development supervisor and its node are separate processes, and both
//! write the fleet store during a reload. SQLite supplies the cross-process
//! transaction that a directory of files cannot: a conditional update checks
//! its ETag and installs the new object in one commit. This backend is local to
//! one development machine. It is not a shared-filesystem production mode.

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream};
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use md5::Digest as _;
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, CopyMode, CopyOptions, Error, GetOptions, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rusqlite::{params, Connection, OptionalExtension as _, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::oneshot;

const STORE: &str = "cello development store";

#[derive(Clone, Debug)]
pub(crate) struct LocalStore {
    database: PathBuf,
    writer: Arc<StoreWriter>,
}

/// The dev store's single writer (upstream #310).
///
/// Every `put` funnels through one thread, one connection, and one queued
/// batch per transaction. Concurrent writers used to pile onto the file with
/// one connection and `Immediate` transaction each, losing the SQLite lock
/// lottery into `busy_timeout` sleeps: throughput collapsed toward one fsync
/// per write and unlucky uploads stalled seconds past the durability budget
/// (`DurabilityUnproven` under fan-out). Draining whatever is already queued
/// costs nothing when idle (a batch of one is today's single PUT) and shares
/// one commit fsync under load.
#[derive(Debug)]
struct StoreWriter {
    queue: mpsc::Sender<PutRequest>,
    /// Batches committed so far; the regression test below reads it.
    batches: Arc<AtomicUsize>,
}

/// One queued PUT for the store's writer thread.
struct PutRequest {
    key: String,
    body: Bytes,
    options: PutOptions,
    /// The ETag the caller has already computed, for a multipart completion
    /// whose parts are hashed as they arrive. A single-request write leaves
    /// it unset and the store hashes the body.
    etag: Option<String>,
    modified_ms: i64,
    reply: oneshot::Sender<object_store::Result<PutResult>>,
}

/// Rows per writer transaction. Bounds one commit's hold on the file against
/// concurrent readers and the supervisor's reload writes; a deeper queue
/// simply takes another transaction.
const WRITER_BATCH_ROWS: usize = 1024;

#[derive(Debug)]
struct StoredObject {
    key: String,
    body: Vec<u8>,
    size: u64,
    /// The object's content ETag (its MD5 for a single-part write), which
    /// is what R2 reports as `etag`. Before 0.2.9 the store had no content
    /// ETag at all; [`row_identity`] reads such a row's old sequence number
    /// as text rather than re-reading its body.
    etag: String,
    /// The store's unique id for the version that wrote the row. It is the
    /// write sequence, never the content: two writes of the same bytes are
    /// two versions with one etag.
    version: String,
    modified_ms: i64,
    attributes: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct StoredAttribute {
    kind: String,
    name: Option<String>,
    value: String,
}

impl StoredObject {
    /// One row of the listing query: the body is never read, only its
    /// length, which the covering index answers without the row.
    fn from_listing_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let (etag, version) = row_identity(row.get(2)?, row.get(3)?, row.get(4)?);
        Ok(StoredObject {
            key: row.get(0)?,
            body: row.get(1)?,
            size: row.get(7)?,
            etag,
            version,
            modified_ms: row.get(5)?,
            attributes: row.get(6)?,
        })
    }
}

/// The content ETag and write id a row answers.
///
/// A write by this version stores the content MD5 in `etag_md5` and the
/// same sequence in `etag` and `version`. The pre-0.2.9 store knows only
/// `etag`: its upsert bumps that column (and the body) and leaves
/// `etag_md5`/`version` behind, so the MD5 is current only while `etag` and
/// `version` agree. When they disagree, the row was last written by an
/// older store, and both answers are the sequence it recorded — the value a
/// condition it answered still names. Resolving this per read needs no
/// repair pass, cannot miss a row an older writer touches later, and never
/// touches a row on open.
fn row_identity(
    etag: Option<i64>,
    md5: Option<String>,
    version: Option<String>,
) -> (String, String) {
    let md5_is_current = match (etag, version.as_deref()) {
        (Some(etag), Some(version)) => version.parse::<i64>().ok() == Some(etag),
        _ => false,
    };
    if md5_is_current {
        if let Some(md5) = md5 {
            return (md5, version.unwrap_or_default());
        }
    }
    let sequence = etag.map(|etag| etag.to_string()).unwrap_or_default();
    let version = match etag {
        Some(etag) => etag.to_string(),
        None => version.unwrap_or_default(),
    };
    (sequence, version)
}

/// The exclusive upper bound of a byte-prefix range: the prefix with its
/// last byte incremented, so every string starting with the prefix sorts
/// below it. `None` for an empty prefix: the range runs to the end of the
/// table. Byte math, not UTF-8 math — UTF-8 never holds 0xFF, so the last
/// byte always increments — and the caller CASTs the bytes back to TEXT,
/// so the bound need not be a valid string.
fn prefix_upper(prefix: &str) -> Option<Vec<u8>> {
    let mut bound = prefix.as_bytes().to_vec();
    let last = bound.last_mut()?;
    *last = last.wrapping_add(1);
    Some(bound)
}

/// The listing statement [`LocalStore::scan`] prepares, shared with the
/// plan test: the test EXPLAINs exactly this string, so a regression to the
/// unprefixable full scan fails there instead of passing against a
/// hand-copied query. `?1` is where the seek starts, the later of the
/// prefix and a page cursor; `?2` is the cursor itself, excluded, or NULL.
/// `bounded` selects the prefix-range form, whose `?3` is the prefix's
/// upper bound; the empty-prefix form needs only the lower bound.
fn listing_sql(bounded: bool) -> &'static str {
    if bounded {
        // The upper bound is bytes, not necessarily UTF-8, so it
        // rides as a BLOB and is CAST back to TEXT: a BLOB bound
        // would compare by storage class (every TEXT sorts before
        // any BLOB) and filter nothing, while the CAST text
        // compares byte-wise under BINARY collation.
        "SELECT key, CAST(X'' AS BLOB), etag, etag_md5, version, modified_ms,
                attributes, length(body)
         FROM objects
         WHERE key >= ?1 AND (?2 IS NULL OR key <> ?2) AND key < CAST(?3 AS TEXT)
         ORDER BY key"
    } else {
        "SELECT key, CAST(X'' AS BLOB), etag, etag_md5, version, modified_ms,
                attributes, length(body)
         FROM objects WHERE key >= ?1 AND (?2 IS NULL OR key <> ?2) ORDER BY key"
    }
}

impl LocalStore {
    pub(crate) fn open(database: impl AsRef<FsPath>) -> object_store::Result<Self> {
        let database = database.as_ref().to_path_buf();
        // The writer thread ends when the last store handle drops: its
        // receive loop breaks once every sender is gone. The thread owns
        // only the batches counter, never a sender, so nothing it holds
        // keeps the channel connected.
        let (queue, rx) = mpsc::channel();
        let writer_database = database.clone();
        let writer = Arc::new(StoreWriter {
            queue,
            batches: Arc::new(AtomicUsize::new(0)),
        });
        let batches = Arc::clone(&writer.batches);
        let _handle = std::thread::Builder::new()
            .name("cello-dev-store".to_string())
            .spawn(move || write_loop(&writer_database, rx, &batches))
            .map_err(db_error)?;
        #[cfg(test)]
        crate::local_store::tests::note_writer_thread(database.clone(), _handle);
        let store = Self { database, writer };
        let connection = store.connect()?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(db_error)?;
        initialize_schema(&connection)?;
        Ok(store)
    }

    fn connect(&self) -> object_store::Result<Connection> {
        let connection = Connection::open(&self.database).map_err(db_error)?;
        configure_connection(&connection)?;
        Ok(connection)
    }

    fn read(&self, key: &str) -> object_store::Result<StoredObject> {
        self.connect()?
            .query_row(
                "SELECT key, body, etag, etag_md5, version, modified_ms, attributes,
                        length(body)
                 FROM objects WHERE key = ?1",
                [key],
                |row| {
                    let (etag, version) = row_identity(row.get(2)?, row.get(3)?, row.get(4)?);
                    Ok(StoredObject {
                        key: row.get(0)?,
                        body: row.get(1)?,
                        size: row.get(7)?,
                        etag,
                        version,
                        modified_ms: row.get(5)?,
                        attributes: row.get(6)?,
                    })
                },
            )
            .optional()
            .map_err(db_error)?
            .ok_or_else(|| not_found(key))
    }

    /// The rows under one byte-prefix, in key order, without reading any
    /// body. The range bounds the index scan to the prefix: an unprefixable
    /// full-table scan made every LIST read the whole file. The Rust-side
    /// prefix check in each caller stays, so the SQL bound only ever
    /// narrows what the filter would keep anyway.
    fn metadata(&self, prefix: &str) -> object_store::Result<Vec<StoredObject>> {
        let mut objects = Vec::new();
        self.scan(prefix, None, |object| {
            objects.push(object);
            Ok(true)
        })?;
        Ok(objects)
    }

    /// Visit, in key order and without reading any body, the rows under one
    /// byte-prefix that sort after `after`, until `visit` returns false.
    /// The seek starts at the later of the prefix and the cursor, so a late
    /// page does not re-read every earlier page's index entries, and the
    /// rows are stepped one at a time, so a page stops reading at its limit
    /// instead of collecting the rest of the prefix first.
    fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        mut visit: impl FnMut(StoredObject) -> object_store::Result<bool>,
    ) -> object_store::Result<()> {
        let connection = self.connect()?;
        let upper = prefix_upper(prefix);
        let start = after.map_or(prefix, |after| after.max(prefix));
        let mut statement = connection
            .prepare(listing_sql(upper.is_some()))
            .map_err(db_error)?;
        let mut rows = match &upper {
            Some(upper) => statement.query(params![start, after, upper.as_slice()]),
            None => statement.query(params![start, after]),
        }
        .map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            if !visit(StoredObject::from_listing_row(row).map_err(db_error)?)? {
                break;
            }
        }
        Ok(())
    }

    fn put_sync(
        &self,
        key: String,
        body: Bytes,
        options: PutOptions,
        etag: Option<String>,
    ) -> object_store::Result<PutResult> {
        let modified_ms = crate::asyncrt::wall_ms();
        let mut connection = self.connect()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let result = apply_put(
            &transaction,
            &key,
            &body,
            etag.as_deref(),
            &options,
            modified_ms,
        )?;
        transaction.commit().map_err(db_error)?;
        Ok(result)
    }
}

/// One row of a dev-store write, inside the caller's transaction: the
/// conditional check, the ETag draw, and the upsert. Shared by the
/// single-PUT path and the writer thread's batches so both enforce the same
/// conflict rule.
///
/// `etag` carries a content hash the caller already computed (a multipart
/// completion's `md5(md5s)-N`); a plain write leaves it unset and the body
/// is hashed here. Either way the row's `version` is the store's own
/// sequence, so two identical writes share an etag and not a version.
fn apply_put(
    transaction: &Transaction,
    key: &str,
    body: &[u8],
    etag: Option<&str>,
    options: &PutOptions,
    modified_ms: i64,
) -> object_store::Result<PutResult> {
    let attributes = encode_attributes(&options.attributes)?;
    let current = transaction
        .query_row(
            "SELECT etag, etag_md5, version FROM objects WHERE key = ?1",
            [key],
            |row| Ok(row_identity(row.get(0)?, row.get(1)?, row.get(2)?).0),
        )
        .optional()
        .map_err(db_error)?;
    match &options.mode {
        PutMode::Overwrite => {}
        PutMode::Create if current.is_some() => return Err(already_exists(key)),
        PutMode::Create => {}
        PutMode::Update(version) => {
            if current.as_deref().is_none() || version.e_tag.as_deref() != current.as_deref() {
                return Err(precondition(key));
            }
        }
    }
    let etag = match etag {
        Some(etag) => etag.to_string(),
        None => content_md5(body),
    };
    let version = transaction
        .query_row(
            "UPDATE store_sequence SET next_etag = next_etag + 1
             WHERE singleton = 1 RETURNING next_etag - 1",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(db_error)?
        .to_string();
    transaction
        .execute(
            "INSERT INTO objects(key, body, etag, etag_md5, version, modified_ms, attributes)
             VALUES (?1, ?2, CAST(?4 AS INTEGER), ?3, ?4, ?5, ?6)
             ON CONFLICT(key) DO UPDATE SET
               body = excluded.body,
               etag = excluded.etag,
               etag_md5 = excluded.etag_md5,
               version = excluded.version,
               modified_ms = excluded.modified_ms,
               attributes = excluded.attributes",
            params![key, body, etag, version, modified_ms, attributes],
        )
        .map_err(db_error)?;
    Ok(PutResult {
        e_tag: Some(etag),
        version: Some(version),
        extensions: Default::default(),
    })
}

/// The content ETag R2 reports for a single-request write: the lowercase
/// hex MD5 of its bytes.
fn content_md5(body: &[u8]) -> String {
    hex(&md5::Md5::digest(body))
}

/// The ETag R2 reports for a multipart upload: the MD5 of the concatenated
/// per-part MD5s, suffixed with the part count and a dash. S3 computes the
/// same value for a real bucket.
fn multipart_etag<'a>(parts: impl IntoIterator<Item = &'a Bytes>) -> String {
    let mut combined = md5::Md5::new();
    let mut count = 0usize;
    for part in parts {
        combined.update(md5::Md5::digest(part));
        count += 1;
    }
    format!("{}-{count}", hex(&combined.finalize()))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        out.push_str(&format!("{byte:02x}"));
        out
    })
}

fn write_loop(database: &FsPath, rx: mpsc::Receiver<PutRequest>, batches: &AtomicUsize) {
    let connection = Connection::open(database)
        .map_err(db_error)
        .and_then(|connection| configure_connection(&connection).map(|()| connection));
    match connection {
        Ok(mut connection) => batch_loop(&mut connection, rx, batches),
        Err(error) => {
            let message = error.to_string();
            for request in rx {
                let _ = request.reply.send(Err(message_error(message.clone())));
            }
        }
    }
}

fn batch_loop(connection: &mut Connection, rx: mpsc::Receiver<PutRequest>, batches: &AtomicUsize) {
    loop {
        let first = match rx.recv() {
            Ok(request) => request,
            // Every sender is gone: the last store handle dropped.
            Err(_) => return,
        };
        let mut batch = vec![first];
        while batch.len() < WRITER_BATCH_ROWS {
            match rx.try_recv() {
                Ok(request) => batch.push(request),
                // Empty and disconnected both mean nothing more is
                // available right now; the next `recv` parks or ends.
                Err(_) => break,
            }
        }
        batches.fetch_add(1, Ordering::SeqCst);
        for (request, outcome) in apply_batch(connection, batch) {
            let _ = request.reply.send(outcome);
        }
    }
}

/// One commit for the whole batch. A row that fails its own check fails
/// alone behind a savepoint — as independent transactions do today — while
/// the surviving rows still commit together. A failure to begin or commit
/// the shared transaction fails every row; each caller retries its own
/// upload, and PUTs are idempotent.
fn apply_batch(
    connection: &mut Connection,
    batch: Vec<PutRequest>,
) -> Vec<(PutRequest, object_store::Result<PutResult>)> {
    let transaction = match connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)
    {
        Ok(transaction) => transaction,
        Err(error) => {
            let message = error.to_string();
            return batch
                .into_iter()
                .map(|request| (request, Err(message_error(message.clone()))))
                .collect();
        }
    };
    let mut outcomes = Vec::with_capacity(batch.len());
    for request in batch {
        let outcome = (|| {
            transaction
                .execute_batch("SAVEPOINT batch_row")
                .map_err(db_error)?;
            let outcome = apply_put(
                &transaction,
                &request.key,
                &request.body,
                request.etag.as_deref(),
                &request.options,
                request.modified_ms,
            );
            match &outcome {
                Ok(_) => transaction
                    .execute_batch("RELEASE batch_row")
                    .map_err(db_error)?,
                Err(_) => transaction
                    .execute_batch("ROLLBACK TO batch_row")
                    .map_err(db_error)?,
            }
            outcome
        })();
        outcomes.push((request, outcome));
    }
    if let Err(error) = transaction.commit().map_err(db_error) {
        let message = error.to_string();
        return outcomes
            .into_iter()
            .map(|(request, _)| (request, Err(message_error(message.clone()))))
            .collect();
    }
    outcomes
}

impl LocalStore {
    fn copy_sync(&self, from: &str, to: &str, create: bool) -> object_store::Result<()> {
        let source = self.read(from)?;
        let attributes = decode_attributes(&source.attributes)?;
        self.put_sync(
            to.to_string(),
            source.body.into(),
            PutOptions {
                mode: if create {
                    PutMode::Create
                } else {
                    PutMode::Overwrite
                },
                attributes,
                ..PutOptions::default()
            },
            None,
        )?;
        Ok(())
    }
}

/// Create or upgrade the store's schema in one immediate transaction.
///
/// `cello dev`'s supervisor and its node are separate processes, and both
/// open the fleet store during a reload, so two opens can reach an old
/// store at once. `BEGIN IMMEDIATE` serializes them: the second one sees the
/// columns the first added and does not try to add them again, which would
/// fail with `duplicate column name`.
fn initialize_schema(connection: &Connection) -> object_store::Result<()> {
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(db_error)?;
    let applied = (|| {
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS objects (
                   key TEXT PRIMARY KEY,
                   body BLOB NOT NULL,
                   -- The pre-0.2.9 write sequence, which was also the etag.
                   -- A row written since carries its content etag in
                   -- `etag_md5` and only this sequence here, to satisfy the
                   -- NOT NULL an upgraded table still declares.
                   etag INTEGER,
                   etag_md5 TEXT,
                   version TEXT,
                   modified_ms INTEGER NOT NULL,
                   attributes TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS store_sequence (
                   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                   next_etag INTEGER NOT NULL
                 );
                 INSERT OR IGNORE INTO store_sequence(singleton, next_etag) VALUES (1, 1);",
            )
            .map_err(db_error)?;
        upgrade_schema(connection)
    })();
    match applied {
        Ok(()) => connection.execute_batch("COMMIT").map_err(db_error),
        Err(error) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

/// Bring a database an earlier dev store wrote to the current shape. Runs
/// inside [`initialize_schema`]'s transaction, and only touches a database
/// that is missing a column or the rebuilt index.
///
/// Before 0.2.9 `etag` held the store's write sequence as an INTEGER and
/// there was no `version` column, so one number served as both. Two columns
/// are added: `etag_md5` for the content ETag, and `version` for the write
/// id. A row written then keeps its sequence — inventing an MD5 would mean
/// reading every body, and a condition a caller holds matches what the row
/// carries either way — as its etag and takes that number as its version.
/// Only a rewrite earns the content MD5. The version backfill runs when the
/// column is added, so it never rescans the table on a later open; a row an
/// older writer touches afterwards is resolved by [`row_identity`].
fn upgrade_schema(connection: &Connection) -> object_store::Result<()> {
    let has_version: i64 = connection
        .query_row(
            "SELECT count(*) FROM pragma_table_info('objects') WHERE name = 'version'",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if has_version == 0 {
        // The backfill belongs to the migration alone: after this the
        // column exists, and no later open rescans the table. A row an
        // older writer rewrites later is resolved by `row_identity`, not by
        // a repair pass.
        connection
            .execute_batch(
                "ALTER TABLE objects ADD COLUMN version TEXT;
                 UPDATE objects SET version = CAST(etag AS TEXT) WHERE version IS NULL;",
            )
            .map_err(db_error)?;
    }
    let has_md5: i64 = connection
        .query_row(
            "SELECT count(*) FROM pragma_table_info('objects') WHERE name = 'etag_md5'",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if has_md5 == 0 {
        connection
            .execute_batch("ALTER TABLE objects ADD COLUMN etag_md5 TEXT")
            .map_err(db_error)?;
    }
    // The listing query selects exactly these columns, so the store answers
    // a LIST from this index without touching a row's overflow pages. The
    // 0.2.8 index lacks `version`; replacing it is a one-time migration, not
    // a per-boot rewrite.
    let indexed_version: i64 = connection
        .query_row(
            "SELECT count(*) FROM pragma_index_info('objects_listing') WHERE name = 'version'",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if indexed_version == 0 {
        connection
            .execute_batch(
                "DROP INDEX IF EXISTS objects_listing;
                 CREATE INDEX objects_listing
                   ON objects(key, etag, etag_md5, version, modified_ms,
                              attributes, length(body));",
            )
            .map_err(db_error)?;
    }
    Ok(())
}

fn configure_connection(connection: &Connection) -> object_store::Result<()> {
    // `synchronous` is connection-local. Setting it only while the schema is
    // created leaves later writes at the bundled SQLite default, so a build
    // configuration can silently weaken the development store's durability.
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(db_error)?;
    connection
        .busy_timeout(Duration::from_secs(30))
        .map_err(db_error)
}

impl fmt::Display for LocalStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "LocalStore({})", self.database.display())
    }
}

impl LocalStore {
    /// Enqueue one write, optionally with an ETag the caller computed.
    async fn put_opts_with_etag(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
        etag: Option<String>,
    ) -> object_store::Result<PutResult> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let request = PutRequest {
            key: location.to_string(),
            body: payload.into(),
            options,
            etag,
            modified_ms: crate::asyncrt::wall_ms(),
            reply: reply_tx,
        };
        // The writer thread owns the only write connection. `send` never
        // blocks, and it fails only after the thread panicked — a bug, never
        // a store state — so fall back to today's direct PUT rather than
        // fail every write from here on.
        if let Err(failed) = self.writer.queue.send(request) {
            let request = failed.0;
            let store = self.clone();
            return crate::asyncrt::blocking(move || {
                store.put_sync(request.key, request.body, request.options, request.etag)
            })
            .await
            .map_err(db_error)?;
        }
        reply_rx
            .await
            .map_err(|_| message_error("dev store writer stopped"))?
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.put_opts_with_etag(location, payload, options, None)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(LocalUpload {
            store: self.clone(),
            location: location.clone(),
            attributes: options.attributes,
            parts: Arc::new(Mutex::new(Vec::new())),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let store = self.clone();
        let key = location.to_string();
        let object = crate::asyncrt::blocking(move || store.read(&key))
            .await
            .map_err(db_error)??;
        let meta = object_meta(&object)?;
        options.check_preconditions(&meta)?;
        let full = 0..object.body.len() as u64;
        let range = match options.range {
            // A range outside the object is a type of its own, so the R2
            // layer can answer R2's `(10039)` rather than a developer path.
            Some(range) => range.as_range(full.end).map_err(|_| Error::Generic {
                store: STORE,
                source: Box::new(crate::bucket::RangeNotSatisfiable),
            })?,
            None => full,
        };
        let body = Bytes::from(object.body).slice(range.start as usize..range.end as usize);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
            meta,
            range,
            attributes: decode_attributes(&object.attributes)?,
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let store = self.clone();
        locations
            .then(move |location| {
                let store = store.clone();
                async move {
                    let location = location?;
                    let key = location.to_string();
                    crate::asyncrt::blocking(move || -> object_store::Result<()> {
                        store
                            .connect()?
                            .execute("DELETE FROM objects WHERE key = ?1", [key])
                            .map_err(db_error)?;
                        Ok(())
                    })
                    .await
                    .map_err(db_error)??;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        // S3 byte-prefix semantics, like the fleet backends: the prefix is
        // raw bytes, so a partial segment matches its siblings and an
        // object at the prefix itself is returned. A segment-scoped
        // listing here masked a discard that deleted serving code on S3
        // while every hermetic test stayed green.
        let prefix = prefix.cloned().unwrap_or_default();
        let want: &str = prefix.as_ref();
        let result = self.metadata(want).and_then(|objects| {
            objects
                .into_iter()
                .map(|object| object_meta(&object))
                .filter(|meta| {
                    meta.as_ref().map_or(true, |meta| {
                        let location: &str = meta.location.as_ref();
                        location.starts_with(want)
                    })
                })
                .collect::<object_store::Result<Vec<_>>>()
        });
        match result {
            Ok(objects) => stream::iter(objects.into_iter().map(Ok)).boxed(),
            Err(error) => stream::once(async move { Err(error) }).boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let prefix = prefix.cloned().unwrap_or_default();
        let mut common_prefixes = BTreeSet::new();
        let mut objects = Vec::new();
        for object in self.metadata(prefix.as_ref())? {
            let location = stored_location(&object.key)?;
            let Some(mut remainder) = location.prefix_match(&prefix) else {
                continue;
            };
            let Some(child) = remainder.next() else {
                continue;
            };
            if remainder.next().is_some() {
                common_prefixes.insert(prefix.clone().join(child));
            } else {
                objects.push(object_meta(&object)?);
            }
        }
        Ok(ListResult {
            common_prefixes: common_prefixes.into_iter().collect(),
            objects,
            extensions: Default::default(),
        })
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let store = self.clone();
        let from = from.to_string();
        let to = to.to_string();
        let create = matches!(options.mode, CopyMode::Create);
        crate::asyncrt::blocking(move || store.copy_sync(&from, &to, create))
            .await
            .map_err(db_error)?
    }
}

#[async_trait]
impl PaginatedListStore for LocalStore {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        let prefix = prefix.unwrap_or_default();
        let after = options.page_token.as_deref().or(options.offset.as_deref());
        let delimiter = options.delimiter.as_deref();
        let limit = options.max_keys.unwrap_or(usize::MAX);
        let mut entries: Vec<(String, Option<Path>, Option<ObjectMeta>)> = Vec::new();
        // The scan starts past the cursor and stops at the first entry past
        // the limit: that entry only tells the page is truncated, and the
        // delimiter group before it is complete because a new entry began.
        self.scan(prefix, after, |object| {
            let Some(remainder) = object.key.strip_prefix(prefix) else {
                return Ok(true);
            };
            let common = delimiter.and_then(|delimiter| {
                remainder.find(delimiter).map(|index| {
                    stored_location(&format!("{prefix}{}{}", &remainder[..index], delimiter))
                })
            });
            let common = common.transpose()?;
            if let Some(common) = common {
                if let Some((last, Some(previous), _)) = entries.last_mut() {
                    if *previous == common {
                        *last = object.key;
                        return Ok(true);
                    }
                }
                entries.push((object.key, Some(common), None));
            } else {
                entries.push((object.key.clone(), None, Some(object_meta(&object)?)));
            }
            Ok(entries.len() <= limit)
        })?;
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        let page_token = truncated
            .then(|| entries.last().map(|(last, _, _)| last.clone()))
            .flatten();
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
            extensions: Default::default(),
        };
        for (_, common, object) in entries {
            if let Some(common) = common {
                result.common_prefixes.push(common);
            }
            if let Some(object) = object {
                result.objects.push(object);
            }
        }
        Ok(PaginatedListResult { result, page_token })
    }
}

#[derive(Debug)]
struct LocalUpload {
    store: LocalStore,
    location: Path,
    attributes: Attributes,
    parts: Arc<Mutex<Vec<Bytes>>>,
}

#[async_trait]
impl MultipartUpload for LocalUpload {
    fn put_part(&mut self, data: PutPayload) -> BoxFuture<'static, object_store::Result<()>> {
        self.parts.lock().unwrap().push(data.into());
        async { Ok(()) }.boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let parts = std::mem::take(&mut *self.parts.lock().unwrap());
        // A multipart object's ETag is `md5(md5s)-N`, not the MD5 of the
        // assembled bytes: R2 and S3 both name a multipart upload that way,
        // and a store that only hashed the body would disagree with a
        // deployed node for the same object.
        let etag = multipart_etag(&parts);
        let bytes = parts.iter().map(Bytes::len).sum();
        let mut body = Vec::with_capacity(bytes);
        for part in &parts {
            body.extend_from_slice(part);
        }
        self.store
            .put_opts_with_etag(
                &self.location,
                body.into(),
                PutOptions {
                    attributes: self.attributes.clone(),
                    ..PutOptions::default()
                },
                Some(etag),
            )
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.lock().unwrap().clear();
        Ok(())
    }
}

fn object_meta(object: &StoredObject) -> object_store::Result<ObjectMeta> {
    let modified = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(object.modified_ms.max(0) as u64))
        .ok_or_else(|| message_error("the object timestamp is outside the system clock range"))?;
    Ok(ObjectMeta {
        location: stored_location(&object.key)?,
        last_modified: modified.into(),
        size: object.size,
        e_tag: Some(object.etag.clone()),
        version: Some(object.version.clone()),
    })
}

fn encode_attributes(attributes: &Attributes) -> object_store::Result<String> {
    let mut stored = Vec::with_capacity(attributes.len());
    for (attribute, value) in attributes {
        let (kind, name) = match attribute {
            Attribute::ContentDisposition => ("content-disposition", None),
            Attribute::ContentEncoding => ("content-encoding", None),
            Attribute::ContentLanguage => ("content-language", None),
            Attribute::ContentType => ("content-type", None),
            Attribute::CacheControl => ("cache-control", None),
            Attribute::StorageClass => ("storage-class", None),
            Attribute::Metadata(name) => ("metadata", Some(name.as_ref().to_string())),
            _ => {
                return Err(message_error(
                    "the development store does not support this attribute",
                ))
            }
        };
        stored.push(StoredAttribute {
            kind: kind.to_string(),
            name,
            value: value.as_ref().to_string(),
        });
    }
    serde_json::to_string(&stored).map_err(db_error)
}

fn decode_attributes(encoded: &str) -> object_store::Result<Attributes> {
    let stored: Vec<StoredAttribute> = serde_json::from_str(encoded).map_err(db_error)?;
    let mut attributes = Attributes::with_capacity(stored.len());
    for stored in stored {
        let attribute = match stored.kind.as_str() {
            "content-disposition" => Attribute::ContentDisposition,
            "content-encoding" => Attribute::ContentEncoding,
            "content-language" => Attribute::ContentLanguage,
            "content-type" => Attribute::ContentType,
            "cache-control" => Attribute::CacheControl,
            "storage-class" => Attribute::StorageClass,
            "metadata" => Attribute::Metadata(stored.name.unwrap_or_default().into()),
            kind => return Err(message_error(format!("unknown stored attribute {kind:?}"))),
        };
        attributes.insert(attribute, AttributeValue::from(stored.value));
    }
    Ok(attributes)
}

/// The [`Path`] a stored key came from. Every key is stored as
/// `location.to_string()`, which is already percent-encoded, so this parses
/// that form back. `Path::from` would encode it a second time, and a listed
/// `přehled.html` would come back as `p%25C5%2599ehled.html`, a key that
/// names no object (denoland/celld#232).
fn stored_location(key: &str) -> object_store::Result<Path> {
    Ok(Path::parse(key)?)
}

fn db_error(error: impl fmt::Display) -> Error {
    message_error(error.to_string())
}

fn message_error(message: impl Into<String>) -> Error {
    Error::Generic {
        store: STORE,
        source: Box::new(std::io::Error::other(message.into())),
    }
}

fn not_found(path: &str) -> Error {
    Error::NotFound {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "the object does not exist",
        )),
    }
}

fn already_exists(path: &str) -> Error {
    Error::AlreadyExists {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "the object already exists",
        )),
    }
}

fn precondition(path: &str) -> Error {
    Error::Precondition {
        path: path.to_string(),
        source: Box::new(std::io::Error::other("the ETag does not match")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt as _;
    use object_store::UpdateVersion;

    /// Writer-thread handles by database path, so a test can join exactly
    /// the thread its own `open` spawned even while other tests open
    /// stores in parallel.
    static WRITER_THREADS: std::sync::Mutex<Vec<(PathBuf, std::thread::JoinHandle<()>)>> =
        std::sync::Mutex::new(Vec::new());

    pub(crate) fn note_writer_thread(database: PathBuf, handle: std::thread::JoinHandle<()>) {
        WRITER_THREADS.lock().unwrap().push((database, handle));
    }

    fn open_store() -> (tempfile::TempDir, LocalStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalStore::open(dir.path().join("objects.sqlite3")).unwrap();
        (dir, store)
    }

    fn put_mode(mode: PutMode) -> PutOptions {
        PutOptions {
            mode,
            ..PutOptions::default()
        }
    }

    async fn body_of(store: &LocalStore, key: &str) -> Vec<u8> {
        let location: Path = key.to_string().into();
        store
            .get(&location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec()
    }

    /// Upstream #310: a burst of 64 writes that is fully queued before the
    /// writer can commit lands every row and commits in a handful of batches,
    /// not one transaction per PUT. The burst is queued synchronously while
    /// a `BEGIN IMMEDIATE` transaction on a second connection holds the
    /// database write lock, so the writer parks in its own `BEGIN IMMEDIATE`
    /// instead of committing a partial batch early: every row is queued
    /// before the first commit either way, and the writer drains at most one
    /// partial head plus the rest in a second batch. A barrier-synchronized
    /// burst of async PUTs asserted the same bound, but the writer's
    /// `try_recv` drain only sees what arrived before it wakes, so host load
    /// starving the PUT tasks split one burst into more commits (#240). The
    /// bound keeps 8x margin over the deterministic 1-2; without the writer
    /// the same burst is 64 separate commits.
    #[test]
    fn writer_batches_one_burst_into_few_commits() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let (_dir, store) = open_store();
            // Hold the write lock so the writer cannot commit until the whole
            // burst is queued. The writer's connection sets a 30s busy
            // timeout, so it parks in `BEGIN IMMEDIATE` instead of failing.
            let holding = store.connect().unwrap();
            holding.execute_batch("BEGIN IMMEDIATE").unwrap();
            let mut pending = Vec::with_capacity(64);
            for i in 0u8..64 {
                let (reply_tx, reply_rx) = oneshot::channel();
                store
                    .writer
                    .queue
                    .send(PutRequest {
                        key: format!("k{i:03}"),
                        body: Bytes::from(vec![i; 64]),
                        options: PutOptions::default(),
                        etag: None,
                        modified_ms: crate::asyncrt::wall_ms(),
                        reply: reply_tx,
                    })
                    .unwrap();
                pending.push((i, reply_rx));
            }
            // Every write is queued; let the writer commit.
            holding.execute_batch("COMMIT").unwrap();
            for (i, reply_rx) in pending {
                reply_rx
                    .await
                    .unwrap_or_else(|_| panic!("writer answers queued write k{i:03}"))
                    .unwrap_or_else(|error| panic!("queued write k{i:03} commits: {error:?}"));
            }
            for i in 0u8..64 {
                assert_eq!(
                    body_of(&store, &format!("k{i:03}")).await,
                    vec![i; 64],
                    "every row of the burst lands intact"
                );
            }
            let batches = store.writer.batches.load(Ordering::SeqCst);
            assert!(
                (1..=16).contains(&batches),
                "one burst shares commits: {batches} batches for 64 PUTs"
            );
        });
    }

    /// Upstream #310 follow-up: the writer thread holds only the batches
    /// counter, never a channel sender, so dropping the last store handle
    /// disconnects the channel and the thread exits. Joining its handle is
    /// the assertion: with the leaked self-held sender the join would park
    /// forever.
    #[test]
    fn writer_thread_exits_after_last_handle_drops() {
        let (dir, store) = open_store();
        let database = dir.path().join("objects.sqlite3");
        drop(store);
        let index = WRITER_THREADS
            .lock()
            .unwrap()
            .iter()
            .position(|(path, _)| *path == database);
        let handle = index.map(|index| WRITER_THREADS.lock().unwrap().remove(index).1);
        handle
            .expect("open registers its writer thread")
            .join()
            .expect("writer thread exits once the last store handle drops");
        drop(dir);
    }

    /// The shared transaction preserves each row's own conflict rule: a
    /// duplicate Create and a stale Update fail alone while the surviving
    /// rows commit together.
    #[test]
    fn writer_batch_preserves_row_conflicts() {
        let (_dir, store) = open_store();
        let mut connection = store.connect().unwrap();
        let request = |key: &str, body: &[u8], options: PutOptions| PutRequest {
            key: key.to_string(),
            body: Bytes::from(body.to_vec()),
            options,
            etag: None,
            modified_ms: 1,
            reply: oneshot::channel().0,
        };
        let outcomes = apply_batch(
            &mut connection,
            vec![
                request("k", b"a", put_mode(PutMode::Create)),
                request("k", b"b", put_mode(PutMode::Create)),
                request(
                    "k",
                    b"c",
                    put_mode(PutMode::Update(UpdateVersion {
                        e_tag: Some("stale".to_string()),
                        version: None,
                    })),
                ),
                request("k", b"d", put_mode(PutMode::Overwrite)),
            ],
        );
        assert!(outcomes[0].1.is_ok());
        assert!(matches!(outcomes[1].1, Err(Error::AlreadyExists { .. })));
        assert!(matches!(outcomes[2].1, Err(Error::Precondition { .. })));
        assert!(outcomes[3].1.is_ok());
        drop(outcomes);
        let location: Path = "k".to_string().into();
        let object = store.get(&location);
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            assert_eq!(object.await.unwrap().bytes().await.unwrap().to_vec(), b"d");
        });
    }

    /// Concurrent duplicate Creates have exactly one winner, and an Update
    /// on a read-back ETag succeeds while a stale one is refused.
    #[test]
    fn concurrent_conditional_puts_stay_correct() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let (_dir, store) = open_store();
            let location: Path = "k".to_string().into();
            let create = || {
                let store = &store;
                let location = &location;
                async move {
                    store
                        .put_opts(
                            location,
                            PutPayload::from(Bytes::from(b"x".to_vec())),
                            put_mode(PutMode::Create),
                        )
                        .await
                }
            };
            let results = futures_util::future::join_all([create(), create(), create()]).await;
            assert_eq!(
                results.iter().filter(|r| r.is_ok()).count(),
                1,
                "exactly one duplicate Create wins"
            );
            assert!(
                results
                    .iter()
                    .all(|r| r.is_ok() || matches!(r, Err(Error::AlreadyExists { .. }))),
                "losers fail as conflicts, never as store errors"
            );
            let head = store.head(&location).await.unwrap();
            let good = store
                .put_opts(
                    &location,
                    PutPayload::from(Bytes::from(b"z".to_vec())),
                    put_mode(PutMode::Update(UpdateVersion {
                        e_tag: head.e_tag,
                        version: None,
                    })),
                )
                .await;
            assert!(good.is_ok(), "an Update on the read-back ETag lands");
            let stale = store
                .put_opts(
                    &location,
                    PutPayload::from(Bytes::from(b"w".to_vec())),
                    put_mode(PutMode::Update(UpdateVersion {
                        e_tag: Some("stale".to_string()),
                        version: None,
                    })),
                )
                .await;
            assert!(
                matches!(stale, Err(Error::Precondition { .. })),
                "a stale ETag is refused"
            );
            assert_eq!(body_of(&store, "k").await, b"z");
        });
    }

    fn put(store: &LocalStore, key: &str, body_len: usize) {
        store
            .put_sync(
                key.to_string(),
                bytes::Bytes::from(vec![b'x'; body_len]),
                PutOptions::default(),
                None,
            )
            .unwrap();
    }

    #[test]
    fn prefix_upper_bounds_byte_prefixes() {
        assert_eq!(prefix_upper("a/b"), Some(b"a/c".to_vec()));
        assert_eq!(prefix_upper("ab"), Some(b"ac".to_vec()));
        // Byte increment, not char increment: 0x7F becomes 0x80.
        assert_eq!(prefix_upper("a\x7f"), Some(b"a\x80".to_vec()));
        // Multi-byte UTF-8 is still byte math: é is C3 A9.
        assert_eq!(prefix_upper("é"), Some(vec![0xC3, 0xAA]));
        assert_eq!(prefix_upper(""), None);
    }

    /// A LIST must see only its prefix's rows, with sizes, without the
    /// bodies: the covering index answers `length(body)` and the range
    /// bounds the scan.
    #[test]
    fn listing_reads_only_its_prefix() {
        let (_dir, store) = open_store();
        put(&store, "a/1", 100_000);
        put(&store, "a/2", 200_000);
        put(&store, "b/1", 300_000);
        put(&store, "é/1", 50_000);
        let listed = store.metadata("a/").unwrap();
        let keys: Vec<&str> = listed.iter().map(|object| object.key.as_str()).collect();
        assert_eq!(keys, ["a/1", "a/2"]);
        let sizes: Vec<u64> = listed.iter().map(|object| object.size).collect();
        assert_eq!(sizes, [100_000, 200_000]);
        for object in &listed {
            assert!(object.body.is_empty(), "a listing reads no bodies");
        }
        // Multi-byte prefixes bound byte-wise too: é/1 is under é/ and
        // outside the neighboring è/ range.
        assert_eq!(store.metadata("é/").unwrap().len(), 1);
        assert!(store.metadata("è/").unwrap().is_empty());
        assert_eq!(store.metadata("").unwrap().len(), 4);
        assert!(store.metadata("c/").unwrap().is_empty());
    }

    /// The listing rides the covering index under a prefix bound, not a
    /// full scan. EXPLAIN the exact statement `metadata()` prepares —
    /// not a hand copy — and require a bounded SEARCH, so a regression
    /// to the unprefixable scan fails here.
    #[test]
    fn listing_plan_uses_the_covering_index() {
        let (_dir, store) = open_store();
        put(&store, "a/1", 100_000);
        let connection = store.connect().unwrap();
        let mut statement = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {}", listing_sql(true)))
            .unwrap();
        let plan: Vec<String> = statement
            .query_map(params!["a/", None::<&str>, b"a0".as_slice()], |row| {
                row.get(3)
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.contains("SEARCH") && step.contains("objects_listing")),
            "the listing must seek the covering index, not scan it: {plan:?}"
        );
        assert!(
            plan.iter().any(|step| step.contains("key<?")),
            "the listing must bound the scan above by the prefix: {plan:?}"
        );
        let mut statement = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {}", listing_sql(false)))
            .unwrap();
        let plan: Vec<String> = statement
            .query_map(params!["", None::<&str>], |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.contains("SEARCH") && step.contains("objects_listing")),
            "the empty-prefix listing must seek the covering index too: {plan:?}"
        );
    }

    /// Bytes this thread has read through system calls so far. The caller
    /// asserts the counter moved, so a kernel that stopped accounting for
    /// this thread cannot make its budget assertion vacuous.
    #[cfg(target_os = "linux")]
    #[allow(clippy::disallowed_methods)] // the kernel's counter, not node storage
    fn read_bytes() -> u64 {
        let io = std::fs::read_to_string("/proc/thread-self/io")
            .expect("/proc/thread-self/io is readable");
        io.lines()
            .find_map(|line| line.strip_prefix("rchar: "))
            .expect("/proc/thread-self/io carries rchar")
            .trim()
            .parse()
            .expect("rchar is a byte count")
    }

    /// A paginated listing reads its own page, not the prefix it pages
    /// through: the seek starts at the cursor and the scan stops one entry
    /// past the limit. Collecting the whole prefix per page made a `list()`
    /// over N keys cost N reads per page.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_page_reads_its_own_keys_not_the_whole_prefix() {
        let (_dir, store) = open_store();
        // Small rows: the metadata scan a page used to repeat is visible
        // even when no body is ever read.
        store
            .connect()
            .unwrap()
            .execute_batch(
                "WITH RECURSIVE n(i) AS (
                   VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 99999
                 ) INSERT INTO objects(key, body, etag, etag_md5, version, modified_ms, attributes)
                   SELECT printf('bulk/%06d', i), X'01', i, printf('%d', i),
                          CAST(i AS TEXT), 1000, '[]' FROM n;",
            )
            .unwrap();
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            // Both page ends: without the limit the first page scans the
            // rest of the prefix, and without the cursor seek a late page
            // re-reads every earlier page.
            for (after, expected) in [
                (None, "bulk/000000"),
                (Some("bulk/099997"), "bulk/099998"),
                (Some("bulk/099998"), "bulk/099999"),
            ] {
                let before = read_bytes();
                let page = store
                    .list_paginated(
                        Some("bulk/"),
                        PaginatedListOptions {
                            max_keys: Some(1),
                            page_token: after.map(str::to_owned),
                            // The page token wins over the offset, so the
                            // offset rides only the cursorless first page,
                            // where it must not move the seek behind the
                            // prefix.
                            offset: after.is_none().then(|| "a".to_string()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let read = read_bytes() - before;
                assert_eq!(page.result.objects.len(), 1, "{after:?}");
                assert_eq!(
                    page.result.objects[0].location.as_ref(),
                    expected,
                    "{after:?}"
                );
                assert_eq!(
                    page.page_token.as_deref(),
                    (expected != "bulk/099999").then_some(expected),
                    "{after:?}"
                );
                assert!(
                    read > 0 && read < 256 * 1024,
                    "the page after {after:?} read {read} bytes; the thread's \
                     read counter must move and stay within the page budget"
                );
            }
        });
    }

    /// A delimiter page walk resumes exactly where the previous page stopped:
    /// a group split by the page limit neither repeats nor skips its keys,
    /// and the walk's concatenation is the unpaginated listing.
    #[test]
    fn delimiter_pages_resume_without_repeating_a_group() {
        let (_dir, store) = open_store();
        for key in ["a/1", "a/2", "b/1", "b/2"] {
            put(&store, key, 1);
        }
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let unpaginated = store
                .list_with_delimiter(Some(&Path::from("")))
                .await
                .unwrap();
            let mut common_prefixes = Vec::new();
            let mut objects = Vec::new();
            let mut token: Option<String> = None;
            let mut pages = 0;
            loop {
                let page = store
                    .list_paginated(
                        Some(""),
                        PaginatedListOptions {
                            max_keys: Some(1),
                            delimiter: Some(std::borrow::Cow::Borrowed("/")),
                            page_token: token.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    page.result.objects.len() + page.result.common_prefixes.len(),
                    1,
                    "a one-key page: {page:?}"
                );
                objects.extend(
                    page.result
                        .objects
                        .iter()
                        .map(|object| object.location.to_string()),
                );
                common_prefixes.extend(
                    page.result
                        .common_prefixes
                        .iter()
                        .map(|prefix| prefix.to_string()),
                );
                pages += 1;
                token = page.page_token;
                if token.is_none() {
                    break;
                }
                assert!(pages < 8, "a walk over two groups terminates: {token:?}");
            }
            assert_eq!(pages, 2, "one page per group");
            // A common prefix parses as the directory key, its separator
            // dropped by `object_store::path::Path`, as `list_with_delimiter`
            // reports it. The walk resumes at the group's last key, so each
            // group appears once and no key is split across pages.
            assert_eq!(
                common_prefixes,
                ["a", "b"],
                "every group is resumed exactly once"
            );
            assert_eq!(
                objects,
                unpaginated
                    .objects
                    .iter()
                    .map(|object| object.location.to_string())
                    .collect::<Vec<_>>(),
                "a walk's objects are the unpaginated listing's"
            );
        });
    }

    /// R2's `etag` is the object's content hash and its `version` is a
    /// write id. The dev store used to hand out one sequence number for
    /// both, so identical bytes under two keys answered different etags
    /// and the same etag could never revalidate a cached copy.
    #[test]
    fn etag_is_the_content_md5_and_version_names_the_write() {
        use md5::Digest as _;
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let (_dir, store) = open_store();
            let first = store
                .put_opts(
                    &"etag/first".to_string().into(),
                    PutPayload::from(Bytes::from_static(b"abc")),
                    PutOptions::default(),
                )
                .await
                .unwrap();
            let second = store
                .put_opts(
                    &"etag/second".to_string().into(),
                    PutPayload::from(Bytes::from_static(b"abc")),
                    PutOptions::default(),
                )
                .await
                .unwrap();
            let md5 = hex(&md5::Md5::digest(b"abc"));
            assert_eq!(md5, "900150983cd24fb0d6963f7d28e17f72");
            assert_eq!(first.e_tag.as_deref(), Some(md5.as_str()));
            assert_eq!(
                second.e_tag.as_deref(),
                Some(md5.as_str()),
                "identical bytes answer one content etag, whatever the key"
            );
            assert_ne!(
                first.version, second.version,
                "each write is its own version"
            );
            let head = store.head(&"etag/first".to_string().into()).await.unwrap();
            assert_eq!(head.e_tag.as_deref(), Some(md5.as_str()));
            assert_eq!(
                head.version.as_deref(),
                first.version.as_deref(),
                "the version read back is the one the write answered"
            );
        });
    }

    /// A multipart object's etag is `md5(md5(part)…)-N`, as R2 and S3
    /// compute it, not the md5 of the assembled bytes.
    #[test]
    fn multipart_etag_is_the_md5_of_part_md5s() {
        use md5::Digest as _;
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let (_dir, store) = open_store();
            let parts: [&[u8]; 2] = [b"first-part", b"second"];
            let mut upload = store
                .put_multipart_opts(
                    &"mp/object".to_string().into(),
                    PutMultipartOptions::default(),
                )
                .await
                .unwrap();
            for part in parts {
                upload
                    .put_part(PutPayload::from(Bytes::from_static(part)))
                    .await
                    .unwrap();
            }
            let result = upload.complete().await.unwrap();
            let mut combined = md5::Md5::new();
            for part in parts {
                combined.update(md5::Md5::digest(part));
            }
            let expected = format!("{}-2", hex(&combined.finalize()));
            assert_eq!(result.e_tag.as_deref(), Some(expected.as_str()));
            assert!(
                result.version.is_some(),
                "a multipart write still names its version"
            );
        });
    }

    /// A row the pre-0.2.9 store rewrites *after* the upgrade: it bumps
    /// `etag` and the body and knows nothing of `etag_md5`/`version`, so
    /// both are stale. The stale MD5 must not answer — that would name a
    /// version the object no longer is — and the sequence the writer
    /// recorded must satisfy the `onlyIf` a caller derived from the read.
    #[test]
    fn a_row_an_older_writer_rewrote_is_read_by_its_sequence() {
        use md5::Digest as _;
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let (_dir, store) = open_store();
            let location: Path = "k".to_string().into();
            let written = store
                .put_opts(
                    &location,
                    PutPayload::from(Bytes::from_static(b"abc")),
                    PutOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                written.e_tag.as_deref(),
                Some("900150983cd24fb0d6963f7d28e17f72")
            );
            // What 0.2.8's upsert does: body and etag only.
            store
                .connect()
                .unwrap()
                .execute(
                    "UPDATE objects SET body = X'646566', etag = 2 WHERE key = 'k'",
                    [],
                )
                .unwrap();
            let head = store.head(&location).await.unwrap();
            assert_eq!(head.e_tag.as_deref(), Some("2"));
            assert_eq!(head.version.as_deref(), Some("2"));
            // The ETag the read answered is the one a conditional uses.
            store
                .put_opts(
                    &location,
                    PutPayload::from(Bytes::from_static(b"ghi")),
                    put_mode(PutMode::Update(UpdateVersion {
                        e_tag: Some("2".to_string()),
                        version: None,
                    })),
                )
                .await
                .expect("a condition on the sequence the older writer recorded lands");
            let rewritten = store.head(&location).await.unwrap();
            assert_eq!(
                rewritten.e_tag.as_deref(),
                Some(hex(&md5::Md5::digest(b"ghi")).as_str()),
                "a rewrite by this version earns the content MD5 again"
            );
            // An insert by the older store leaves `version` NULL.
            store
                .connect()
                .unwrap()
                .execute(
                    "INSERT INTO objects(key, body, etag, modified_ms, attributes)
                       VALUES ('older', X'61', 3, 1, '[]')",
                    [],
                )
                .unwrap();
            let older = store.head(&"older".to_string().into()).await.unwrap();
            assert_eq!(older.e_tag.as_deref(), Some("3"));
            assert_eq!(older.version.as_deref(), Some("3"));
        });
    }

    /// A row the pre-0.2.9 store wrote carries its old sequence as its
    /// etag. Opening must not read every body to invent an md5: the row
    /// keeps the etag a caller already holds, gains that value as its
    /// version, and earns a content md5 only when it is rewritten.
    #[test]
    fn pre_md5_rows_keep_their_etag_and_gain_a_version() {
        use md5::Digest as _;
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("objects.sqlite3");
        {
            let connection = Connection::open(&database).unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE objects (
                       key TEXT PRIMARY KEY,
                       body BLOB NOT NULL,
                       etag INTEGER NOT NULL,
                       modified_ms INTEGER NOT NULL,
                       attributes TEXT NOT NULL
                     );
                     CREATE TABLE store_sequence (
                       singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                       next_etag INTEGER NOT NULL
                     );
                     INSERT INTO store_sequence(singleton, next_etag) VALUES (1, 8);
                     INSERT INTO objects(key, body, etag, modified_ms, attributes)
                       VALUES ('old', X'616263', 7, 1000, '[]');",
                )
                .unwrap();
        }
        let store = LocalStore::open(&database).unwrap();
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let location: Path = "old".to_string().into();
            let head = store.head(&location).await.unwrap();
            assert_eq!(head.e_tag.as_deref(), Some("7"));
            assert_eq!(head.version.as_deref(), Some("7"));
            // The old etag still satisfies a conditional update.
            store
                .put_opts(
                    &location,
                    PutPayload::from(Bytes::from_static(b"abc")),
                    put_mode(PutMode::Update(UpdateVersion {
                        e_tag: Some("7".to_string()),
                        version: None,
                    })),
                )
                .await
                .expect("an update on the row's own etag lands");
            let rewritten = store.head(&location).await.unwrap();
            assert_eq!(
                rewritten.e_tag.as_deref(),
                Some(hex(&md5::Md5::digest(b"abc")).as_str())
            );
            assert_ne!(
                rewritten.version.as_deref(),
                Some("7"),
                "the rewrite takes the next write id, not the old one"
            );
        });
    }
}
