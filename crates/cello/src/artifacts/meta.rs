// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Artifacts metadata, repository records, and repo-scoped access tokens.
//!
//! Metadata lives in the fleet bucket under
//! `artifacts/meta/<namespace>/repos/<repo>.json`, disjoint from the Git WAL
//! under `artifacts/wal/<namespace>/<repo-id>/`. The record is written with a
//! conditional PUT, so concurrent token or lifecycle operations on one repo
//! cannot silently overwrite each other.

use axum::http::HeaderMap;
use git::http::{auth::credentials, Access, AuthError, Credentials, Grant};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::bucket::Bucket;

pub const ARTIFACTS_ROOT: &str = "artifacts";
/// Bucket root for Artifacts repository metadata records. The Git WAL lives
/// under the disjoint [`WAL_ROOT`], so a namespace named `wal` (or `repos`)
/// can never collide with object storage, and listing metadata never sees
/// WAL keys.
pub const META_ROOT: &str = "artifacts/meta";
/// Bucket root for the Git WAL (manifests, bundles, logs, checkpoints).
/// Every repository incarnation gets its own prefix below this root, keyed
/// by the immutable [`RepoMeta::id`], so a deleted-then-recreated repository
/// never reuses another incarnation's objects or local mirror.
pub const WAL_ROOT: &str = "artifacts/wal";
pub const DEFAULT_TOKEN_TTL: u64 = 86_400;
pub const MIN_TOKEN_TTL: u64 = 60;
pub const MAX_TOKEN_TTL: u64 = 31_536_000;
pub const INITIAL_TOKEN_TTL: u64 = 30 * 24 * 60 * 60;
pub const TOKEN_ROUTE: &str = "x";

pub const REPO_STATUS_READY: &str = "ready";
pub const REPO_STATUS_CREATING: &str = "creating";
pub const REPO_STATUS_IMPORTING: &str = "importing";
pub const REPO_STATUS_FORKING: &str = "forking";

/// A pending create/import/fork older than this may be reclaimed by a public
/// delete after the initiating node crashed.
const PENDING_STALE_SECS: u64 = 300;
/// A delete claim older than this may be retried after the deleting node
/// crashed between claiming the tombstone and removing it.
const DELETING_STALE_SECS: u64 = 60;

#[derive(Clone, Debug)]
pub struct ArtifactsError {
    pub code: &'static str,
    pub numeric_code: u16,
    pub message: String,
}

impl ArtifactsError {
    pub fn new(code: &'static str, numeric_code: u16, message: impl Into<String>) -> Self {
        Self {
            code,
            numeric_code,
            message: message.into(),
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new("INVALID_INPUT", 10100, message)
    }

    pub fn invalid_repo_name(message: impl Into<String>) -> Self {
        Self::new("INVALID_REPO_NAME", 10101, message)
    }

    pub fn invalid_ttl(message: impl Into<String>) -> Self {
        Self::new("INVALID_TTL", 10103, message)
    }

    pub fn invalid_url(message: impl Into<String>) -> Self {
        Self::new("INVALID_URL", 10104, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new("NOT_FOUND", 10200, message)
    }

    pub fn already_exists(message: impl Into<String>) -> Self {
        Self::new("ALREADY_EXISTS", 10201, message)
    }

    pub fn branch_not_found(message: impl Into<String>) -> Self {
        Self::new("BRANCH_NOT_FOUND", 10105, message)
    }

    pub fn create_in_progress(message: impl Into<String>) -> Self {
        Self::new("CREATE_IN_PROGRESS", 10304, message)
    }

    pub fn import_in_progress(message: impl Into<String>) -> Self {
        Self::new("IMPORT_IN_PROGRESS", 10302, message)
    }

    pub fn fork_in_progress(message: impl Into<String>) -> Self {
        Self::new("FORK_IN_PROGRESS", 10303, message)
    }

    pub fn memory_limit(message: impl Into<String>) -> Self {
        Self::new("MEMORY_LIMIT", 10402, message)
    }

    pub fn internal(error: impl std::fmt::Display) -> Self {
        Self::new("INTERNAL_ERROR", 10400, error.to_string())
    }

    pub fn upstream(error: impl std::fmt::Display) -> Self {
        Self::new("UPSTREAM_UNAVAILABLE", 10401, error.to_string())
    }
}

impl std::fmt::Display for ArtifactsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ArtifactsError {}

impl From<anyhow::Error> for ArtifactsError {
    fn from(error: anyhow::Error) -> Self {
        Self::internal(format!("{error:#}"))
    }
}

pub fn now_unix() -> u64 {
    u64::try_from(crate::asyncrt::wall_ms()).unwrap_or(0) / 1000
}

pub fn now_iso() -> String {
    iso_from_unix(now_unix())
}

pub fn iso_from_unix(seconds: u64) -> String {
    chrono::DateTime::from_timestamp(seconds as i64, 0)
        .map(|value| value.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string())
}

pub fn validate_namespace(namespace: &str) -> Result<(), ArtifactsError> {
    let valid_len = (2..=63).contains(&namespace.len());
    let valid = valid_len
        && namespace
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && namespace
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(ArtifactsError::invalid_input(format!(
            "invalid Artifacts namespace {namespace:?}"
        )))
    }
}

pub fn validate_repo_slug(namespace: &str, name: &str) -> Result<(), ArtifactsError> {
    validate_namespace(namespace)?;
    validate_repo_name(name)?;
    let slug = format!("{namespace}/{name}");
    git::validate_slug(&slug).map_err(|error| {
        ArtifactsError::invalid_input(format!("invalid repository slug {slug:?}: {error}"))
    })
}

pub fn validate_repo_name(name: &str) -> Result<(), ArtifactsError> {
    let valid = (1..=100).contains(&name.len())
        && name
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(ArtifactsError::invalid_repo_name(format!(
            "invalid repository name {name:?}: start with a letter or digit and use only \
             letters, digits, '.', '_' and '-'"
        )))
    }
}

pub fn validate_branch_name(branch: &str) -> Result<(), ArtifactsError> {
    let components_valid = branch.split('/').all(|component| {
        !component.is_empty() && !component.starts_with('.') && !component.ends_with(".lock")
    });
    if branch.is_empty()
        || branch.len() > 255
        || branch.starts_with('-')
        || branch.ends_with('.')
        || branch == "HEAD"
        || branch.contains("..")
        || branch.contains("@{")
        || branch.chars().any(char::is_control)
        || branch
            .chars()
            .any(|c| matches!(c, ' ' | '~' | '^' | ':' | '?' | '*' | '[' | '\\'))
        || !components_valid
    {
        return Err(ArtifactsError::invalid_input(format!(
            "invalid branch name {branch:?}"
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoMeta {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub default_branch: String,
    pub created_at: String,
    pub updated_at: String,
    pub last_push_at: Option<String>,
    pub source: Option<String>,
    pub read_only: bool,
    /// Lifecycle state; legacy records without the field are ready.
    #[serde(default = "default_repo_status")]
    pub status: String,
    /// Unix timestamp when a pending create/import/fork started, for stale
    /// operation recovery.
    #[serde(default)]
    pub pending_since: Option<u64>,
    /// Set by a delete claim while the WAL is being purged. Metadata remains
    /// present until the purge finishes so a new repo cannot reclaim the slug.
    #[serde(default)]
    pub deleting: bool,
    #[serde(default)]
    pub deleting_at: Option<u64>,
    #[serde(default)]
    pub deleting_token: Option<String>,
    #[serde(default)]
    pub tokens: Vec<TokenRecord>,
}

fn default_repo_status() -> String {
    REPO_STATUS_READY.to_string()
}

#[derive(Clone, Debug)]
pub struct RepoDeleteClaim {
    pub id: String,
    pub token: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenRecord {
    pub id: String,
    pub scope: String,
    pub created_at: String,
    pub expires_at: String,
    pub expires_unix: u64,
    pub secret_hash: String,
    #[serde(default)]
    pub revoked: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoPublic {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub default_branch: String,
    pub created_at: String,
    pub updated_at: String,
    pub last_push_at: Option<String>,
    pub source: Option<String>,
    pub read_only: bool,
    pub remote: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoListItem {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub default_branch: String,
    pub created_at: String,
    pub updated_at: String,
    pub last_push_at: Option<String>,
    pub source: Option<String>,
    pub read_only: bool,
    /// Cloudflare's list surface reports `ready`, `importing`, or `forking`.
    pub status: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateRepoResult {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub default_branch: String,
    pub remote: String,
    pub token: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTokenResult {
    pub id: String,
    pub plaintext: String,
    pub scope: String,
    pub expires_at: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenInfo {
    pub id: String,
    pub scope: String,
    pub state: &'static str,
    pub created_at: String,
    pub expires_at: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenListResult {
    pub tokens: Vec<TokenInfo>,
    pub total: usize,
}

impl RepoMeta {
    pub fn ensure_ready(&self) -> Result<(), ArtifactsError> {
        if self.deleting {
            return Err(ArtifactsError::not_found("repository is being deleted"));
        }
        match self.status.as_str() {
            REPO_STATUS_READY => Ok(()),
            REPO_STATUS_CREATING => Err(ArtifactsError::create_in_progress(
                "repository is still being created",
            )),
            REPO_STATUS_IMPORTING => Err(ArtifactsError::import_in_progress(
                "repository is still being imported",
            )),
            REPO_STATUS_FORKING => Err(ArtifactsError::fork_in_progress(
                "repository is still being forked",
            )),
            other => Err(ArtifactsError::internal(format!(
                "unknown repository status {other:?}"
            ))),
        }
    }

    pub fn is_ready(&self) -> bool {
        self.status == REPO_STATUS_READY && !self.deleting
    }

    pub fn info(&self, remote: String) -> RepoPublic {
        RepoPublic {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            default_branch: self.default_branch.clone(),
            created_at: self.created_at.clone(),
            updated_at: self.updated_at.clone(),
            last_push_at: self.last_push_at.clone(),
            source: self.source.clone(),
            read_only: self.read_only,
            remote,
        }
    }

    pub fn list_item(&self) -> RepoListItem {
        RepoListItem {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            default_branch: self.default_branch.clone(),
            created_at: self.created_at.clone(),
            updated_at: self.updated_at.clone(),
            last_push_at: self.last_push_at.clone(),
            source: self.source.clone(),
            read_only: self.read_only,
            status: match self.status.as_str() {
                REPO_STATUS_READY => "ready",
                REPO_STATUS_FORKING => "forking",
                _ => "importing",
            }
            .to_string(),
        }
    }

    pub fn remote_url(&self, public_url: &str, namespace: &str) -> String {
        format!(
            "{}/git/{}/{}.git",
            public_url.trim_end_matches('/'),
            namespace,
            self.name
        )
    }
}

/// Pointer from a repository incarnation id to its current name, so the Git
/// smart-HTTP hooks (which only see the id-based WAL slug) can find the
/// metadata record. Written once at creation, removed at deletion; a missing
/// pointer fails closed.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct IdPointer {
    name: String,
}

#[derive(Clone)]
pub struct ArtifactsMeta {
    pub bucket: Bucket,
    pub root: String,
}

impl ArtifactsMeta {
    pub fn new(bucket: Bucket) -> Self {
        Self {
            bucket,
            root: META_ROOT.to_string(),
        }
    }

    pub fn repo_prefix(&self, namespace: &str) -> String {
        format!("{}/{}/repos/", self.root, namespace)
    }

    pub fn repo_key(&self, namespace: &str, name: &str) -> String {
        format!("{}{}.json", self.repo_prefix(namespace), name)
    }

    fn id_index_prefix(&self, namespace: &str) -> String {
        format!("{}/{}/by-id/", self.root, namespace)
    }

    fn id_pointer_key(&self, namespace: &str, id: &str) -> String {
        format!("{}{}.json", self.id_index_prefix(namespace), id)
    }

    /// Record the id -> name pointer for a newly created repository. The
    /// metadata record itself is written first (atomically via CAS); a crash
    /// between the two fails closed until the pointer lands.
    pub async fn write_id_pointer(
        &self,
        namespace: &str,
        name: &str,
        id: &str,
    ) -> Result<(), ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let body = serde_json::to_vec(&IdPointer {
            name: name.to_string(),
        })
        .map_err(|error| ArtifactsError::internal(error.to_string()))?;
        self.bucket
            .put(&self.id_pointer_key(namespace, id), body)
            .await
            .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?;
        Ok(())
    }

    /// Best-effort removal of the id pointer after the metadata record is
    /// gone. A leftover pointer resolves to a missing record, which the
    /// hooks treat as unauthorized, so staleness here fails closed.
    pub async fn remove_id_pointer(&self, namespace: &str, id: &str) {
        let _ = self
            .bucket
            .delete(&self.id_pointer_key(namespace, id))
            .await;
    }

    /// Resolve an id-based WAL slug segment to its repository name.
    pub async fn resolve_id(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<Option<String>, ArtifactsError> {
        validate_namespace(namespace)?;
        let key = self.id_pointer_key(namespace, id);
        match self
            .bucket
            .get(&key)
            .await
            .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
        {
            Some((bytes, _)) => {
                let pointer: IdPointer = serde_json::from_slice(&bytes).map_err(|error| {
                    ArtifactsError::internal(format!("corrupt repo id pointer: {error}"))
                })?;
                Ok(Some(pointer.name))
            }
            None => Ok(None),
        }
    }

    pub async fn read(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<Option<(RepoMeta, String)>, ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        match self.bucket.get(&key).await {
            Ok(Some((bytes, version))) => {
                let meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                    ArtifactsError::internal(format!("corrupt repo record: {error}"))
                })?;
                Ok(Some((meta, version)))
            }
            Ok(None) => Ok(None),
            Err(error) => Err(ArtifactsError::internal(format!("{error:#}"))),
        }
    }

    pub async fn write_new(&self, namespace: &str, meta: &RepoMeta) -> Result<(), ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(&meta.name)?;
        let key = self.repo_key(namespace, &meta.name);
        let body = serde_json::to_vec(meta)
            .map_err(|error| ArtifactsError::internal(error.to_string()))?;
        match self.bucket.put_cas(&key, body, None).await {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(ArtifactsError::already_exists(format!(
                "repository {:?} already exists",
                meta.name
            ))),
            Err(error) => Err(ArtifactsError::internal(format!("{error:#}"))),
        }
    }

    pub async fn update<T, F>(
        &self,
        namespace: &str,
        name: &str,
        mut mutate: F,
    ) -> Result<T, ArtifactsError>
    where
        F: FnMut(&mut RepoMeta) -> Result<T, ArtifactsError>,
    {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        for _ in 0..16 {
            let Some((bytes, version)) = self
                .bucket
                .get(&key)
                .await
                .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
            else {
                return Err(ArtifactsError::not_found(format!(
                    "repository {name:?} was not found"
                )));
            };
            let mut meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                ArtifactsError::internal(format!("corrupt repo record: {error}"))
            })?;
            if meta.deleting {
                return Err(ArtifactsError::not_found(format!(
                    "repository {name:?} is being deleted"
                )));
            }
            let outcome = mutate(&mut meta)?;
            meta.updated_at = now_iso();
            let body = serde_json::to_vec(&meta)
                .map_err(|error| ArtifactsError::internal(error.to_string()))?;
            match self.bucket.put_cas(&key, body, Some(&version)).await {
                Ok(Some(_)) => return Ok(outcome),
                Ok(None) => continue,
                Err(error) => return Err(ArtifactsError::internal(format!("{error:#}"))),
            }
        }
        Err(ArtifactsError::internal(
            "repository metadata changed concurrently; retry",
        ))
    }

    pub async fn mark_ready(
        &self,
        namespace: &str,
        name: &str,
        id: &str,
    ) -> Result<(), ArtifactsError> {
        self.update(namespace, name, |meta| {
            if meta.id != id {
                return Err(ArtifactsError::not_found(format!(
                    "repository {name:?} changed during creation"
                )));
            }
            meta.status = REPO_STATUS_READY.to_string();
            meta.pending_since = None;
            Ok(())
        })
        .await
    }

    /// Atomically turn the metadata record into a delete tombstone. The
    /// metadata key stays present while the caller purges the WAL, so a
    /// concurrent create cannot reuse the slug until the purge finishes.
    ///
    /// `expected_id` limits the claim to one repository instance (cleanup of a
    /// failed create/import/fork); `None` is the public delete path, which
    /// refuses fresh pending operations and serializes concurrent deletes.
    pub async fn claim_delete(
        &self,
        namespace: &str,
        name: &str,
        expected_id: Option<&str>,
    ) -> Result<Option<RepoDeleteClaim>, ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        let now = now_unix();
        for _ in 0..16 {
            let Some((bytes, version)) = self
                .bucket
                .get(&key)
                .await
                .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
            else {
                return Ok(None);
            };
            let mut meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                ArtifactsError::internal(format!("corrupt repo record: {error}"))
            })?;
            match expected_id {
                Some(id) => {
                    if meta.id != id || meta.deleting {
                        return Ok(None);
                    }
                }
                None => {
                    if meta.deleting {
                        let orphaned = meta.deleting_token.is_none();
                        let stale = meta
                            .deleting_at
                            .is_none_or(|at| now.saturating_sub(at) >= DELETING_STALE_SECS);
                        if !orphaned && !stale {
                            return Ok(None);
                        }
                    } else if meta.status != REPO_STATUS_READY {
                        let stale = meta
                            .pending_since
                            .is_none_or(|at| now.saturating_sub(at) >= PENDING_STALE_SECS);
                        if !stale {
                            return Ok(None);
                        }
                    }
                }
            }
            let token = new_delete_token();
            meta.deleting = true;
            meta.deleting_at = Some(now);
            meta.deleting_token = Some(token.clone());
            meta.updated_at = now_iso();
            let body = serde_json::to_vec(&meta)
                .map_err(|error| ArtifactsError::internal(error.to_string()))?;
            match self.bucket.put_cas(&key, body, Some(&version)).await {
                Ok(Some(_)) => return Ok(Some(RepoDeleteClaim { id: meta.id, token })),
                Ok(None) => continue,
                Err(error) => return Err(ArtifactsError::internal(format!("{error:#}"))),
            }
        }
        Err(ArtifactsError::internal(
            "repository metadata changed concurrently; retry",
        ))
    }

    /// Mark the tombstone as safe to reclaim immediately after this owner's
    /// purge failed. The metadata stays present, so the name cannot be reused
    /// until a retry claims it and removes the WAL successfully.
    pub async fn release_delete_claim(
        &self,
        namespace: &str,
        name: &str,
        claim: &RepoDeleteClaim,
    ) -> Result<bool, ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        for _ in 0..16 {
            let Some((bytes, version)) = self
                .bucket
                .get(&key)
                .await
                .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
            else {
                return Ok(false);
            };
            let mut meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                ArtifactsError::internal(format!("corrupt repo record: {error}"))
            })?;
            if meta.id != claim.id
                || !meta.deleting
                || meta.deleting_token.as_deref() != Some(claim.token.as_str())
            {
                return Ok(false);
            }
            meta.deleting_token = None;
            meta.updated_at = now_iso();
            let body = serde_json::to_vec(&meta)
                .map_err(|error| ArtifactsError::internal(error.to_string()))?;
            match self.bucket.put_cas(&key, body, Some(&version)).await {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => continue,
                Err(error) => return Err(ArtifactsError::internal(format!("{error:#}"))),
            }
        }
        Err(ArtifactsError::internal(
            "repository metadata changed concurrently; retry",
        ))
    }

    /// Refresh a delete claim's liveness while a long purge is running so a
    /// concurrent delete does not take the claim over and purge the same
    /// prefix twice. Returns false when the claim is gone or belongs to
    /// someone else.
    pub async fn touch_delete_claim(
        &self,
        namespace: &str,
        name: &str,
        claim: &RepoDeleteClaim,
    ) -> Result<bool, ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        for _ in 0..16 {
            let Some((bytes, version)) = self
                .bucket
                .get(&key)
                .await
                .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
            else {
                return Ok(false);
            };
            let mut meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                ArtifactsError::internal(format!("corrupt repo record: {error}"))
            })?;
            if meta.id != claim.id
                || !meta.deleting
                || meta.deleting_token.as_deref() != Some(claim.token.as_str())
            {
                return Ok(false);
            }
            meta.deleting_at = Some(now_unix());
            meta.updated_at = now_iso();
            let body = serde_json::to_vec(&meta)
                .map_err(|error| ArtifactsError::internal(error.to_string()))?;
            match self.bucket.put_cas(&key, body, Some(&version)).await {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => continue,
                Err(error) => return Err(ArtifactsError::internal(format!("{error:#}"))),
            }
        }
        Err(ArtifactsError::internal(
            "repository metadata changed concurrently; retry",
        ))
    }

    /// Refresh a pending operation's liveness so a public delete does not
    /// reclaim a long import/fork while it is still running.
    pub async fn touch_pending(
        &self,
        namespace: &str,
        name: &str,
        id: &str,
    ) -> Result<bool, ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        for _ in 0..16 {
            let Some((bytes, version)) = self
                .bucket
                .get(&key)
                .await
                .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
            else {
                return Ok(false);
            };
            let mut meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                ArtifactsError::internal(format!("corrupt repo record: {error}"))
            })?;
            if meta.id != id || meta.deleting || meta.status == REPO_STATUS_READY {
                return Ok(false);
            }
            meta.pending_since = Some(now_unix());
            meta.updated_at = now_iso();
            let body = serde_json::to_vec(&meta)
                .map_err(|error| ArtifactsError::internal(error.to_string()))?;
            match self.bucket.put_cas(&key, body, Some(&version)).await {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => continue,
                Err(error) => return Err(ArtifactsError::internal(format!("{error:#}"))),
            }
        }
        Err(ArtifactsError::internal(
            "repository metadata changed concurrently; retry",
        ))
    }

    /// Remove the metadata tombstone owned by `claim`. A stale claim takeover
    /// replaces the token, so an old owner cannot delete the newer deletion.
    /// The version-checked touch before the unconditional delete closes the
    /// window where a stale takeover could otherwise replace the tombstone
    /// between our read and the delete.
    pub async fn finish_delete(
        &self,
        namespace: &str,
        name: &str,
        claim: &RepoDeleteClaim,
    ) -> Result<bool, ArtifactsError> {
        validate_namespace(namespace)?;
        validate_repo_name(name)?;
        let key = self.repo_key(namespace, name);
        let Some((bytes, version)) = self
            .bucket
            .get(&key)
            .await
            .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
        else {
            return Ok(false);
        };
        let mut meta: RepoMeta = serde_json::from_slice(&bytes)
            .map_err(|error| ArtifactsError::internal(format!("corrupt repo record: {error}")))?;
        if meta.id != claim.id
            || !meta.deleting
            || meta.deleting_token.as_deref() != Some(claim.token.as_str())
        {
            return Ok(false);
        }
        meta.deleting_at = Some(now_unix());
        meta.updated_at = now_iso();
        let body = serde_json::to_vec(&meta)
            .map_err(|error| ArtifactsError::internal(error.to_string()))?;
        match self.bucket.put_cas(&key, body, Some(&version)).await {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(false),
            Err(error) => return Err(ArtifactsError::internal(format!("{error:#}"))),
        }
        self.bucket
            .delete(&key)
            .await
            .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?;
        Ok(true)
    }

    pub async fn list(&self, namespace: &str) -> Result<Vec<RepoMeta>, ArtifactsError> {
        validate_namespace(namespace)?;
        let prefix = self.repo_prefix(namespace);
        let objects = self
            .bucket
            .list(&prefix)
            .await
            .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?;
        let mut repos = Vec::new();
        for object in objects {
            let key = object.location.as_ref().to_string();
            if !key.ends_with(".json") {
                continue;
            }
            // Only direct repo records belong to this listing. Nested keys
            // (a foreign prefix sharing ours, or a stray object) are skipped
            // instead of failing the whole call.
            let Some(relative) = key.strip_prefix(&prefix) else {
                continue;
            };
            if relative.contains('/') {
                continue;
            }
            let Some((bytes, _)) = self
                .bucket
                .get(&key)
                .await
                .map_err(|error| ArtifactsError::internal(format!("{error:#}")))?
            else {
                continue;
            };
            let meta: RepoMeta = serde_json::from_slice(&bytes).map_err(|error| {
                ArtifactsError::internal(format!("corrupt repo record: {error}"))
            })?;
            if meta.deleting {
                continue;
            }
            repos.push(meta);
        }
        repos.sort_by(|left, right| {
            right
                .created_at
                .cmp(&left.created_at)
                .then_with(|| left.name.cmp(&right.name))
        });
        Ok(repos)
    }
}

pub fn new_repo_id() -> String {
    let mut bytes = [0u8; 12];
    getrandom::fill(&mut bytes).expect("OS CSPRNG unavailable");
    format!("repo_{}", hex::encode(bytes))
}

fn new_delete_token() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("OS CSPRNG unavailable");
    hex::encode(bytes)
}

pub fn create_token_record(
    scope: &str,
    ttl: Option<u64>,
) -> Result<(TokenRecord, CreateTokenResult), ArtifactsError> {
    let scope = match scope {
        "read" | "write" => scope.to_string(),
        other => {
            return Err(ArtifactsError::invalid_input(format!(
                "invalid token scope {other:?}"
            )))
        }
    };
    let ttl = ttl.unwrap_or(DEFAULT_TOKEN_TTL);
    if !(MIN_TOKEN_TTL..=MAX_TOKEN_TTL).contains(&ttl) {
        return Err(ArtifactsError::invalid_ttl(format!(
            "token ttl must be between {MIN_TOKEN_TTL} and {MAX_TOKEN_TTL} seconds"
        )));
    }
    let mut secret_bytes = [0u8; 20];
    getrandom::fill(&mut secret_bytes).expect("OS CSPRNG unavailable");
    let secret = hex::encode(secret_bytes);
    let mut id_bytes = [0u8; 8];
    getrandom::fill(&mut id_bytes).expect("OS CSPRNG unavailable");
    let id = hex::encode(id_bytes);
    let expires_unix = now_unix().saturating_add(ttl);
    // The stored hash covers the exact token prefix a client presents (the
    // `?expires=` suffix is metadata checked separately), so both
    // `revokeToken(plaintext)` and Git authorization hash the same string.
    let token_prefix = format!("art_v2_{TOKEN_ROUTE}_{secret}");
    let plaintext = format!("{token_prefix}?expires={expires_unix}");
    let expires_at = iso_from_unix(expires_unix);
    let record = TokenRecord {
        id: id.clone(),
        scope: scope.clone(),
        created_at: now_iso(),
        expires_at: expires_at.clone(),
        expires_unix,
        secret_hash: token_hash(&token_prefix),
        revoked: false,
    };
    let result = CreateTokenResult {
        id,
        plaintext,
        scope,
        expires_at,
    };
    Ok((record, result))
}

pub fn token_hash(secret: &str) -> String {
    hex::encode(Sha256::digest(secret.as_bytes()))
}

fn token_hash_matches(expected: &str, actual: &str) -> bool {
    expected.len() == actual.len()
        && bool::from(subtle::ConstantTimeEq::ct_eq(
            expected.as_bytes(),
            actual.as_bytes(),
        ))
}

fn token_secret(token: &str) -> Option<&str> {
    let secret = token.split('?').next().unwrap_or(token);
    (!secret.is_empty()).then_some(secret)
}

fn presented_secret(headers: &HeaderMap) -> Option<String> {
    let raw = match credentials(headers)? {
        Credentials::Bearer { token } => token,
        Credentials::Basic { password, .. } => password,
    };
    let secret = token_secret(&raw)?;
    if let Some((_, expires)) = raw.split_once("?expires=") {
        if let Ok(expires) = expires.parse::<u64>() {
            if expires <= now_unix() {
                return None;
            }
        } else {
            return None;
        }
    }
    Some(secret.to_string())
}

fn token_active(record: &TokenRecord, now: u64) -> bool {
    !record.revoked && record.expires_unix > now
}

pub fn token_info(record: &TokenRecord, now: u64) -> TokenInfo {
    let state = if record.revoked {
        "revoked"
    } else if record.expires_unix <= now {
        "expired"
    } else {
        "active"
    };
    TokenInfo {
        id: record.id.clone(),
        scope: record.scope.clone(),
        state,
        created_at: record.created_at.clone(),
        expires_at: record.expires_at.clone(),
    }
}

pub fn authorize_meta(
    meta: &RepoMeta,
    need: Access,
    headers: &HeaderMap,
) -> Result<Grant, AuthError> {
    let Some(secret) = presented_secret(headers) else {
        return Err(AuthError::unauthorized());
    };
    let hash = token_hash(&secret);
    let now = now_unix();
    let mut matching = None;
    for record in &meta.tokens {
        if token_active(record, now) && token_hash_matches(&record.secret_hash, &hash) {
            matching = Some(record);
            break;
        }
    }
    let Some(record) = matching else {
        return Err(AuthError::unauthorized());
    };
    match need {
        Access::View => Ok(Grant::view().with_principal(record.id.clone())),
        Access::Push => {
            if meta.read_only {
                return Err(AuthError::forbidden("repository is read-only"));
            }
            if record.scope != "write" {
                return Err(AuthError::forbidden("write token required"));
            }
            Ok(Grant::push().with_principal(record.id.clone()))
        }
    }
}

pub fn revoke_in_meta(meta: &mut RepoMeta, token_or_id: &str) -> Result<bool, ArtifactsError> {
    if token_or_id.is_empty() {
        return Err(ArtifactsError::invalid_input(
            "token id or token must not be empty",
        ));
    }
    let secret = token_secret(token_or_id);
    let hash = secret.map(token_hash);
    for record in &mut meta.tokens {
        let matches = record.id == token_or_id
            || hash
                .as_deref()
                .is_some_and(|hash| token_hash_matches(&record.secret_hash, hash));
        if matches {
            record.revoked = true;
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn parse_ttl(value: Option<&serde_json::Value>) -> Result<Option<u64>, ArtifactsError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(number) = value.as_u64() else {
        return Err(ArtifactsError::invalid_ttl(
            "token ttl must be a positive integer",
        ));
    };
    Ok(Some(number))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{header, HeaderValue};

    fn repo_with(scope: &str, read_only: bool) -> (RepoMeta, CreateTokenResult) {
        let (record, created) = create_token_record(scope, Some(3600)).expect("token");
        let now = now_iso();
        (
            RepoMeta {
                id: new_repo_id(),
                name: "demo".into(),
                description: None,
                default_branch: "main".into(),
                created_at: now.clone(),
                updated_at: now,
                last_push_at: None,
                source: None,
                read_only,
                status: REPO_STATUS_READY.to_string(),
                pending_since: None,
                deleting: false,
                deleting_at: None,
                deleting_token: None,
                tokens: vec![record],
            },
            created,
        )
    }

    fn bearer(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        headers
    }

    #[test]
    fn branch_names_follow_git_check_ref_format_and_slugs_fit_the_wal_limit() {
        for valid in ["main", "feature/topic", "release.v1_x", "@"] {
            validate_branch_name(valid).unwrap_or_else(|error| panic!("{valid}: {error}"));
        }
        for invalid in [
            "feature/.hidden",
            "release.lock",
            "release.",
            "/topic",
            "topic/",
            "a..b",
            "a@{b",
            "a b",
            "a~b",
            "a^b",
            "a:b",
            "a?b",
            "a*b",
            "a[b",
            "a\\b",
            "HEAD",
            "-topic",
            ".hidden",
            "topic/.x",
            "topic/ok.lock/ok",
            "topic//x",
        ] {
            assert!(
                validate_branch_name(invalid).is_err(),
                "{invalid:?} must be rejected"
            );
        }
        let namespace = "a".repeat(63);
        validate_repo_slug(&namespace, &"b".repeat(64)).expect("128-byte slug fits");
        let error = validate_repo_slug(&namespace, &"b".repeat(65)).unwrap_err();
        assert_eq!(error.code, "INVALID_INPUT");
    }

    #[test]
    fn pending_and_deleting_metadata_are_not_ready() {
        let (mut meta, _) = repo_with("write", false);
        assert!(meta.is_ready());
        meta.status = REPO_STATUS_IMPORTING.to_string();
        assert_eq!(
            meta.ensure_ready().expect_err("pending").code,
            "IMPORT_IN_PROGRESS"
        );
        meta.status = REPO_STATUS_FORKING.to_string();
        assert_eq!(
            meta.ensure_ready().expect_err("forking").code,
            "FORK_IN_PROGRESS"
        );
        meta.status = REPO_STATUS_CREATING.to_string();
        assert_eq!(
            meta.ensure_ready().expect_err("creating").code,
            "CREATE_IN_PROGRESS"
        );
        meta.deleting = true;
        assert_eq!(meta.ensure_ready().expect_err("deleting").code, "NOT_FOUND");
        assert!(!meta.is_ready());
    }

    #[test]
    fn token_authorization_enforces_scope_readonly_revocation_and_expiry() {
        let (mut meta, write) = repo_with("write", false);
        assert!(write.plaintext.starts_with("art_v2_x_"));
        assert!(authorize_meta(&meta, Access::Push, &bearer(&write.plaintext)).is_ok());

        let read_token = create_token_record("read", Some(3600)).unwrap();
        meta.tokens.push(read_token.0.clone());
        assert!(authorize_meta(&meta, Access::View, &bearer(&read_token.1.plaintext)).is_ok());
        assert!(authorize_meta(&meta, Access::Push, &bearer(&read_token.1.plaintext)).is_err());

        let (mut readonly_meta, readonly_write) = repo_with("write", true);
        assert!(authorize_meta(
            &readonly_meta,
            Access::View,
            &bearer(&readonly_write.plaintext)
        )
        .is_ok());
        assert!(authorize_meta(
            &readonly_meta,
            Access::Push,
            &bearer(&readonly_write.plaintext)
        )
        .is_err());

        assert!(revoke_in_meta(&mut readonly_meta, &readonly_write.plaintext).unwrap());
        assert!(authorize_meta(
            &readonly_meta,
            Access::View,
            &bearer(&readonly_write.plaintext)
        )
        .is_err());
        // Revocation is idempotent while the record still names the token.
        assert!(revoke_in_meta(&mut readonly_meta, &readonly_write.plaintext).unwrap());

        let (mut expired, expired_token) = repo_with("write", false);
        expired.tokens[0].expires_unix = 1;
        assert!(authorize_meta(&expired, Access::View, &bearer(&expired_token.plaintext)).is_err());
        // An expired embedded `?expires=` suffix is refused even when the
        // stored record would otherwise still be active.
        let suffix_expired = format!(
            "{}?expires=1",
            expired_token.plaintext.split('?').next().unwrap()
        );
        assert!(authorize_meta(&expired, Access::View, &bearer(&suffix_expired)).is_err());
    }
}
