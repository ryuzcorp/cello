// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Artifacts service: repository lifecycle, content reads, token auth, and
//! the Git smart-HTTP boundary backed by `git`.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use base64::Engine as _;
use futures_util::stream::{self, StreamExt as _};
use git::git::local::LocalRepo;
use git::git::{run_git, run_git_raw, QUICK_TIMEOUT};
use git::http::{Access, AuthError, GitHooks, GitHttp, Grant};
use git::store::DynStore;
use git::{GitError, Layout, RefsCodec, StorageMode, Wal, WalConfig, WalError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::meta::{
    authorize_meta, create_token_record, now_iso, now_unix, parse_ttl, revoke_in_meta, token_info,
    validate_branch_name, validate_namespace, validate_repo_slug, ArtifactsError, ArtifactsMeta,
    CreateRepoResult, CreateTokenResult, RepoDeleteClaim, RepoListItem, RepoMeta, TokenInfo,
    TokenListResult, INITIAL_TOKEN_TTL, REPO_STATUS_CREATING, REPO_STATUS_FORKING,
    REPO_STATUS_IMPORTING,
};
use super::store::BucketStore;
use crate::bucket::Bucket;

const DEFAULT_LIST_LIMIT: usize = 50;
const MAX_LIST_LIMIT: usize = 200;
const MAX_REFS_LIMIT: usize = 100;
const MAX_LOG_LIMIT: usize = 1000;
const MAX_TREE_LIMIT: usize = 1000;
const MAX_TREE_DEPTH: usize = 64;
/// Content reads return base64 inside a JSON envelope to the isolate, so the
/// object must fit comfortably within one isolate's heap. Larger files stay
/// reachable through Git or `readTree` + streaming clients.
const MAX_CONTENT_READ_BYTES: u64 = 32 * 1024 * 1024;
const PENDING_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
const DELETE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const COMMIT_METADATA_CONCURRENCY: usize = 8;
/// Smart-HTTP request bodies (negotiation frames and pushed packs) larger
/// than this are refused before they are buffered. Pushes carrying more pack
/// data than this must arrive over several smaller pushes. This is the
/// default; `CELLO_ARTIFACTS_MAX_PUSH_BYTES` raises or lowers it.
const MAX_GIT_BODY_BYTES: u64 = 32 * 1024 * 1024;
/// Smallest accepted `CELLO_ARTIFACTS_MAX_PUSH_BYTES`: below this even a
/// negotiation frame plus a small pack would not fit, so the value is a
/// misconfiguration rather than a policy.
const MIN_MAX_PUSH_BYTES: u64 = 1024 * 1024;
/// Largest accepted `CELLO_ARTIFACTS_MAX_PUSH_BYTES`: one push must never
/// exceed one repository's whole durable-object ceiling.
const MAX_MAX_PUSH_BYTES: u64 = MAX_REPO_BYTES;
/// Uploaded bundle bodies (`import-bundle`) are streamed to disk and capped
/// here. Bundles carry full histories, so the cap is the repository ceiling,
/// not the push cap.
pub const MAX_BUNDLE_UPLOAD_BYTES: u64 = MAX_REPO_BYTES;

/// Parse `CELLO_ARTIFACTS_MAX_PUSH_BYTES`. `None` (unset or blank) selects
/// the default; anything else must be a byte count in
/// `MIN_MAX_PUSH_BYTES..=MAX_MAX_PUSH_BYTES`.
pub fn parse_max_push_bytes(raw: Option<&str>) -> Result<u64, String> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(MAX_GIT_BODY_BYTES);
    };
    let parsed: u64 = raw
        .parse()
        .map_err(|_| format!("CELLO_ARTIFACTS_MAX_PUSH_BYTES={raw:?} is not a byte count"))?;
    if !(MIN_MAX_PUSH_BYTES..=MAX_MAX_PUSH_BYTES).contains(&parsed) {
        return Err(format!(
            "CELLO_ARTIFACTS_MAX_PUSH_BYTES={parsed} is outside {MIN_MAX_PUSH_BYTES}..={MAX_MAX_PUSH_BYTES}"
        ));
    }
    Ok(parsed)
}

/// Read the push cap from the environment, refusing the boot on a bad value.
/// A silent fallback would cap pushes at a limit nobody configured; a loud
/// boot failure names the variable instead.
fn max_push_bytes_from_env() -> u64 {
    match parse_max_push_bytes(
        std::env::var("CELLO_ARTIFACTS_MAX_PUSH_BYTES")
            .ok()
            .as_deref(),
    ) {
        Ok(limit) => limit,
        Err(reason) => panic!("{reason}"),
    }
}
/// Ceiling for one repository's durable objects plus a single import clone's
/// scratch space. The import clone is killed when its temp dir passes this.
const MAX_REPO_BYTES: u64 = 1024 * 1024 * 1024;
/// How many import clones may run at once process-wide.
const MAX_CONCURRENT_IMPORTS: usize = 2;
/// `http.curloptResolve` needs git >= 2.37; older git silently ignores the
/// pin, so imports are refused there.
const MIN_GIT_VERSION: (u64, u64) = (2, 37);
/// Shallow import depth ceiling; deeper histories must be fetched over Git.
const MAX_IMPORT_DEPTH: u64 = 100;
/// How often the import-clone watcher polls the temp dir size.
const CLONE_POLL_INTERVAL: Duration = Duration::from_millis(200);

struct PendingHeartbeat {
    task: Option<crate::asyncrt::TaskHandle<()>>,
}

impl Drop for PendingHeartbeat {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[derive(Clone)]
pub struct ArtifactsHooks {
    meta: ArtifactsMeta,
    operator: Option<crate::operator_token::OperatorToken>,
    webhook: Option<std::sync::Arc<super::host::WebhookPump>>,
}

/// Request header selecting the push policy for one operator-authenticated
/// smart-HTTP push. `fast-forward` pins create plus fast-forward-only
/// updates (no non-FF, no deletes); `any` grants admin semantics (force
/// updates and deletions allowed) for hosts that authorized the operation
/// themselves. From non-operator credentials the header is ignored:
/// minted tokens keep their repo-scoped rules. Unknown values fail the
/// request (400), never silently widen it.
pub const PUSH_POLICY_HEADER: &str = "X-Artifacts-Push-Policy";
/// The `X-Artifacts-Push-Policy` value pinning fast-forward-only pushes.
pub const PUSH_POLICY_FAST_FORWARD: &str = "fast-forward";
/// The `X-Artifacts-Push-Policy` value granting admin push semantics.
pub const PUSH_POLICY_ANY: &str = "any";

/// Whether the presented `Authorization` header carries the operator token,
/// either as `Bearer <token>` or as an HTTP Basic password (any username).
/// Both spellings grant the same host access; anything else falls through
/// to the per-repo token check below and its uniform 401.
fn operator_presented(
    operator: &Option<crate::operator_token::OperatorToken>,
    headers: &HeaderMap,
) -> bool {
    let Some(token) = operator else {
        return false;
    };
    if token.verify(headers) {
        return true;
    }
    match git::http::auth::credentials(headers) {
        Some(git::http::auth::Credentials::Basic { password, .. }) => {
            token.verify_password(&password)
        }
        _ => false,
    }
}

/// Whether a smart-HTTP slug segment is an incarnation id (`repo_<24 hex>`)
/// rather than a repository name. Only id-shaped segments are valid hook
/// input: the pre-routing rewrite maps repository names (including names
/// starting with `repo_`) to their record id before routing, and the hooks
/// refuse anything else without a bucket read.
fn is_repo_id(segment: &str) -> bool {
    segment.len() == 29
        && segment.starts_with("repo_")
        && segment[5..].bytes().all(|byte| byte.is_ascii_hexdigit())
}

impl ArtifactsHooks {
    /// Resolve an id-based WAL slug segment (`<namespace>/<id>`) to its
    /// repository record through the id pointer, verifying the record's id
    /// matches the segment. Anything else resolves to `None`: a segment
    /// that is not an id (an unrewritten name reaching the handler means
    /// the rewrite found no such repo), a missing pointer, a stale pointer
    /// whose record is gone, a pointer whose record carries a different id
    /// (stale pointer after delete+recreate), or a name chosen to look like
    /// an id. The Git handlers only ever serve incarnation ids, so refusing
    /// here can never break a legitimate request — and it keeps a deleted
    /// incarnation's mirror from being addressed through another record.
    async fn resolve_hook_meta(
        &self,
        namespace: &str,
        segment: &str,
    ) -> Result<Option<RepoMeta>, ArtifactsError> {
        if !is_repo_id(segment) {
            return Ok(None);
        }
        let Some(name) = self.meta.resolve_id(namespace, segment).await? else {
            return Ok(None);
        };
        let meta = self
            .meta
            .read(namespace, &name)
            .await?
            .map(|(meta, _)| meta);
        Ok(meta.filter(|meta| meta.id == segment))
    }
}

#[async_trait::async_trait]
impl GitHooks for ArtifactsHooks {
    async fn authorize(&self, _repo: &str, _need: Access) -> Result<Grant, AuthError> {
        Err(AuthError::unauthorized())
    }

    async fn authorize_request(
        &self,
        repo: &str,
        need: Access,
        headers: &HeaderMap,
    ) -> Result<Grant, AuthError> {
        // Every failure below answers the same 401 (with the Basic
        // challenge), whether the repository is missing, not ready,
        // malformed, or the credential is wrong, so unauthenticated probes
        // cannot enumerate namespaces or repository names.
        let Some((namespace, segment)) = repo.split_once('/') else {
            return Err(AuthError::unauthorized());
        };
        // No credentials: refuse before any bucket I/O, so unauthenticated
        // probes cannot drive fleet-bucket reads through the hooks.
        if git::http::auth::credentials(headers).is_none() {
            return Err(AuthError::unauthorized());
        }
        let meta = match self.resolve_hook_meta(namespace, segment).await {
            Ok(Some(meta)) => meta,
            Ok(None) => {
                // Same 401 as every other refusal (see above); the debug
                // line names the branch server-side so an operator can tell
                // a rewrite miss from a wrong token.
                tracing::debug!(
                    namespace = %namespace,
                    "artifacts: smart-HTTP auth refused (unknown incarnation id)"
                );
                return Err(AuthError::unauthorized());
            }
            Err(error) => {
                tracing::warn!(repo = %repo, %error, "artifacts: hook metadata read failed");
                return Err(AuthError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "metadata unavailable",
                ));
            }
        };
        if !meta.is_ready() {
            tracing::debug!(
                namespace = %namespace,
                ready = false,
                "artifacts: smart-HTTP auth refused (repository not ready)"
            );
            return Err(AuthError::unauthorized());
        }
        // The host platform (Noite runner) holds the operator token, not a
        // per-repo token, and drives every repository through stock git over
        // smart-HTTP. It authenticates after the metadata lookup on purpose:
        // an unknown, unready, or malformed slug still answers the same 401
        // as a wrong token, so the operator spelling leaks nothing. A
        // presented operator token grants push on any ready repo, including
        // read-only ones: the operator owns the node, not one repository.
        if operator_presented(&self.operator, headers) {
            tracing::debug!(
                namespace = %namespace,
                "artifacts: smart-HTTP operator grant"
            );
            // The policy header only gates pushes: fetches never consult it,
            // so a stale header on a clone must not fail the fetch.
            if need != Access::Push {
                return Ok(Grant::push().with_principal("operator".to_string()));
            }
            // Absent (or empty) stays today's fast-forward-only behavior, so
            // the default is safe; the host opts into admin semantics per
            // request, after its own authorization.
            return match headers
                .get(PUSH_POLICY_HEADER)
                .map(|value| value.to_str().unwrap_or_default().trim())
            {
                None | Some("") => Ok(Grant::push().with_principal("operator".to_string())),
                Some(PUSH_POLICY_FAST_FORWARD) => Ok(Grant::push()
                    .with_principal("operator".to_string())
                    .with_fast_forward_only()),
                Some(PUSH_POLICY_ANY) => Ok(Grant::admin().with_principal("operator".to_string())),
                Some(unknown) => Err(AuthError::new(
                    StatusCode::BAD_REQUEST,
                    format!("unknown {PUSH_POLICY_HEADER} {unknown:?}"),
                )),
            };
        }
        let outcome = authorize_meta(&meta, need, headers);
        tracing::debug!(
            namespace = %namespace,
            granted = outcome.is_ok(),
            "artifacts: smart-HTTP per-repo token verdict"
        );
        outcome
    }

    async fn refs_moved(&self, repo: &str, _outcome: &git::RecordOutcome) {
        let Some((namespace, segment)) = repo.split_once('/') else {
            return;
        };
        let name = match self.resolve_hook_meta(namespace, segment).await {
            Ok(Some(meta)) => meta.name,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(repo = %repo, %error, "artifacts: refs_moved lookup failed");
                return;
            }
        };
        let now = now_iso();
        if let Err(error) = self
            .meta
            .update(namespace, &name, |meta| {
                meta.last_push_at = Some(now.clone());
                meta.updated_at = now.clone();
                Ok(())
            })
            .await
        {
            tracing::warn!(repo = %repo, %error, "artifacts: update last_push_at failed");
        }
        // Wake the webhook pump for this incarnation slug (`namespace/id` is
        // exactly the WAL slug the pump delivers from). The durable cursor
        // only advances on a 2xx, so a missed kick is repaired by the next
        // push or the periodic sweep, never by retrying here.
        if let Some(pump) = self.webhook.as_ref() {
            // A boot without a runtime queued the pump unstarted; a kick
            // always has one, so start it here if the constructor could not.
            pump.ensure_worker();
            pump.kick(repo.to_string());
        }
    }
}

/// The Git smart-HTTP router with the incarnation-slug rewrite applied
/// *before* routing. A plain axum middleware (`Router::layer`) runs after
/// path matching and cannot change the captured `{repo}` params, so the
/// rewrite wraps the whole router at the tower level instead.
#[derive(Clone)]
pub struct RewriteRouter {
    inner: axum::Router,
    meta: ArtifactsMeta,
    /// Bounds concurrent pre-routing metadata lookups. The inner Git router
    /// applies its own limiter after routing, but the rewrite runs before
    /// it, so without this cap any request bearing an `Authorization`
    /// header (even garbage) could fan out unbounded bucket GETs.
    rewrite_permits: std::sync::Arc<tokio::sync::Semaphore>,
}

/// Pre-routing rewrite lookups allowed in flight at once. Matches the inner
/// router's request ceiling order so the rewrite can never admit more than
/// the inner limiter would serve.
const MAX_CONCURRENT_REWRITES: usize = 64;

impl tower::Service<axum::http::Request<axum::body::Body>> for RewriteRouter {
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future =
        std::pin::Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        <axum::Router as tower::Service<axum::http::Request<axum::body::Body>>>::poll_ready(
            &mut self.inner,
            cx,
        )
    }

    fn call(&mut self, mut request: axum::http::Request<axum::body::Body>) -> Self::Future {
        let inner = self.inner.clone();
        let meta = self.meta.clone();
        let permits = self.rewrite_permits.clone();
        Box::pin(async move {
            // Requests the hooks would refuse for lack of credentials
            // skip the pre-routing metadata lookup entirely: otherwise
            // every probe, including ones with garbage `Authorization`
            // values, would drive a fleet-bucket GET ahead of the limiter.
            // The permit cap bounds even credential-bearing floods; on
            // timeout or exhaustion the URI stays unrewritten and the
            // hooks fail closed with the same 401.
            if git::http::auth::credentials(request.headers()).is_some() {
                // Queue behind the rewrite cap first; either timeout leaves
                // the URI unrewritten and the hooks fail closed.
                match crate::asyncrt::timeout(Duration::from_secs(5), permits.acquire()).await {
                    Ok(Ok(_permit)) => {
                        let before = request.uri().path().to_string();
                        let lookup_ok = crate::asyncrt::timeout(
                            Duration::from_secs(5),
                            rewrite_request_uri(&meta, request.uri_mut()),
                        )
                        .await
                        .is_ok();
                        let after = request.uri().path().to_string();
                        tracing::debug!(
                            before = %before,
                            after = %after,
                            lookup_ok,
                            changed = before != after,
                            "artifacts: pre-routing rewrite outcome"
                        );
                    }
                    _ => {
                        tracing::debug!(
                            path = %request.uri().path(),
                            "artifacts: pre-routing rewrite skipped (permits exhausted)"
                        );
                    }
                }
            } else {
                tracing::debug!(
                    path = %request.uri().path(),
                    "artifacts: pre-routing rewrite skipped (no credentials)"
                );
            }
            use tower::ServiceExt as _;
            inner.oneshot(request).await
        })
    }
}

pub struct ArtifactsService {
    meta: ArtifactsMeta,
    public_url: String,
    git: Arc<GitHttp<RefsCodec, ArtifactsHooks>>,
    router: RewriteRouter,
    webhook: Option<std::sync::Arc<super::host::WebhookPump>>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoOptions {
    description: Option<String>,
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    set_default_branch: Option<String>,
}

impl RepoOptions {
    /// Build options from the host control API's `defaultBranch` spelling.
    pub fn from_host(
        description: Option<&str>,
        read_only: Option<bool>,
        default_branch: Option<&str>,
    ) -> Self {
        Self {
            description: description.map(str::to_string),
            read_only: read_only.unwrap_or(false),
            set_default_branch: default_branch.map(str::to_string),
        }
    }
}

struct CopiedRepoSpec {
    name: String,
    description: Option<String>,
    read_only: bool,
    default_branch: String,
    source: Option<String>,
    bare: std::path::PathBuf,
    pending_status: &'static str,
    failure: (&'static str, u16),
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CommitMetadata {
    hash: String,
    tree_hash: String,
    message: String,
    author: Identity,
    committer: Identity,
    parents: Vec<String>,
    authored_at: i64,
    committed_at: i64,
}

#[derive(Clone, Debug, Serialize)]
struct Identity {
    name: String,
    email: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TreeEntry {
    name: String,
    mode: String,
    hash: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TreePathEntry {
    name: String,
    path: String,
    mode: String,
    hash: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TreeListing {
    tree_hash: String,
    path: String,
    truncated: bool,
    entries: Vec<TreePathEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    incomplete: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct GitRefEntry {
    name: String,
    short_name: String,
    kind: String,
    hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    peeled_hash: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
struct GitHeadRef {
    target: String,
    hash: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ListRefsResult {
    head: GitHeadRef,
    refs: Vec<GitRefEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
}

#[derive(Clone, Debug)]
struct TreeOptions {
    reference: String,
    path: String,
    recursive: bool,
    limit: usize,
    max_depth: usize,
    cursor: Option<String>,
}

impl ArtifactsService {
    pub fn new(bucket: Bucket, work_dir: PathBuf, public_url: String) -> Self {
        let meta = ArtifactsMeta::new(bucket.clone());
        let store: DynStore = Arc::new(BucketStore::new(bucket));
        let mut config = WalConfig::new(work_dir.join("git"), Layout::new(super::meta::WAL_ROOT))
            .with_storage(StorageMode::Bundle);
        // The generic 512 MiB default lets one unauthenticated request hold
        // half a gigabyte before auth runs; negotiation frames are KiB-scale
        // and pushes carry bounded packs (see MAX_GIT_BODY_BYTES).
        config.limits.max_body_bytes = max_push_bytes_from_env();
        config.limits.max_repo_bytes = MAX_REPO_BYTES;
        let config = Arc::new(config);
        // The operator token is environment configuration, like the push cap
        // above: the host platform authenticates smart-HTTP with it, so the
        // hooks read it here instead of threading it through every caller.
        // A malformed value refuses the boot rather than serving a node the
        // operator believes is guarded.
        let operator = crate::operator_token::from_env().unwrap_or_else(|error| {
            panic!("{error:#}");
        });
        // The webhook pump delivers from the WAL directly, so build one WAL
        // handle for it up front. The pump only reads the immutable log and
        // CAS-advances its own cursor object, so it needs no slug locks and
        // a second handle is safe.
        let codec = Arc::new(RefsCodec);
        let webhook = super::host::WebhookPump::spawn_from_env(
            meta.clone(),
            Wal::new(store.clone(), config.clone(), codec.clone()),
        );
        let git = Arc::new(GitHttp::new(
            store,
            config,
            codec,
            ArtifactsHooks {
                meta: meta.clone(),
                operator,
                webhook: webhook.clone(),
            },
        ));
        // Rewrite `/<namespace>/<name>.git/...` to the incarnation's id-based
        // WAL slug before the Git router matches the path, so every node
        // serves, mirrors, and stores exactly one incarnation per slug. An
        // unresolvable name passes through untouched; the hooks answer the
        // same 401 there, so the rewrite never leaks existence.
        let router = RewriteRouter {
            inner: git::http::router(git.clone()),
            meta: meta.clone(),
            rewrite_permits: std::sync::Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_REWRITES,
            )),
        };
        Self {
            meta,
            public_url,
            git,
            router,
            webhook,
        }
    }

    pub fn router(&self) -> RewriteRouter {
        self.router.clone()
    }

    pub fn public_url(&self) -> &str {
        &self.public_url
    }

    fn wal(&self) -> Wal<RefsCodec> {
        self.git.wal()
    }

    /// WAL slug for one repository incarnation. The id is immutable and
    /// unique per create/import/fork, so a deleted-then-recreated name never
    /// reuses another incarnation's bucket prefix or local mirror.
    fn wal_slug(namespace: &str, id: &str) -> String {
        format!("{namespace}/{id}")
    }

    /// WAL slug for the caller's current incarnation of `name`.
    async fn resolve_wal_slug(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<String, ArtifactsError> {
        let meta = self.require_repo(namespace, name).await?;
        Ok(Self::wal_slug(namespace, &meta.id))
    }
}

/// Map `/ns/<name>[.git]/...` to `/ns/<repo-id>[.git]/...` using the current
/// metadata record, so the Git router's WAL slug is the incarnation id. The
/// URI is left untouched when the path is not a two-segment repository path
/// or the name does not resolve.
async fn rewrite_request_uri(meta: &ArtifactsMeta, uri: &mut axum::http::Uri) {
    let path = uri.path().to_string();
    let mut segments = path.split('/').skip(1);
    let (Some(namespace), Some(second)) = (segments.next(), segments.next()) else {
        return;
    };
    if namespace.is_empty() || second.is_empty() {
        return;
    }
    let name = second.strip_suffix(".git").unwrap_or(second);
    if super::meta::validate_namespace(namespace).is_err()
        || super::meta::validate_repo_name(name).is_err()
    {
        return;
    }
    let Ok(Some((record, _))) = meta.read(namespace, name).await else {
        return;
    };
    let suffix = second.strip_suffix(".git").map(|_| ".git").unwrap_or("");
    // `rest` keeps its leading `/` (or is empty for a bare repo path), so no
    // extra separator is added here.
    let rest = &path[namespace.len() + second.len() + 2..];
    let query = uri
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    let rewritten = format!("/{}/{}{suffix}{rest}{query}", namespace, record.id);
    if let Ok(target) = rewritten.parse() {
        *uri = target;
    }
}

impl ArtifactsService {
    fn remote(&self, namespace: &str, meta: &RepoMeta) -> String {
        meta.remote_url(&self.public_url, namespace)
    }

    async fn require_repo(&self, namespace: &str, name: &str) -> Result<RepoMeta, ArtifactsError> {
        validate_repo_slug(namespace, name)?;
        let meta = self
            .meta
            .read(namespace, name)
            .await?
            .map(|(meta, _)| meta)
            .ok_or_else(|| {
                ArtifactsError::not_found(format!("repository {name:?} was not found"))
            })?;
        meta.ensure_ready()?;
        Ok(meta)
    }

    /// Keep `pending_since` fresh while a create/import/fork is doing durable
    /// WAL work so the stale-pending delete recovery cannot interrupt it.
    fn start_pending_heartbeat(&self, namespace: &str, name: &str, id: &str) -> PendingHeartbeat {
        let meta = self.meta.clone();
        let namespace = namespace.to_string();
        let name = name.to_string();
        let id = id.to_string();
        let task = crate::asyncrt::spawn(async move {
            loop {
                crate::asyncrt::sleep(PENDING_HEARTBEAT_INTERVAL).await;
                match meta.touch_pending(&namespace, &name, &id).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        tracing::warn!(
                            repo = %format!("{namespace}/{name}"),
                            %error,
                            "artifacts: pending repository heartbeat failed"
                        );
                    }
                }
            }
        });
        PendingHeartbeat { task: Some(task) }
    }

    /// Keep `deleting_at` fresh while a purge is running so a concurrent
    /// delete cannot take the claim over mid-purge and purge the prefix a
    /// second time. Per-incarnation WAL prefixes already make a takeover
    /// harmless to new data; this just avoids duplicate work.
    fn start_delete_heartbeat(
        &self,
        namespace: &str,
        name: &str,
        claim: &RepoDeleteClaim,
    ) -> PendingHeartbeat {
        let meta = self.meta.clone();
        let namespace = namespace.to_string();
        let name = name.to_string();
        let claim = claim.clone();
        let task = crate::asyncrt::spawn(async move {
            loop {
                crate::asyncrt::sleep(DELETE_HEARTBEAT_INTERVAL).await;
                match meta.touch_delete_claim(&namespace, &name, &claim).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        tracing::warn!(
                            repo = %format!("{namespace}/{name}"),
                            %error,
                            "artifacts: delete heartbeat failed"
                        );
                    }
                }
            }
        });
        PendingHeartbeat { task: Some(task) }
    }

    /// Purge a failed create/import/fork only while its metadata record still
    /// belongs to this operation. A failed cleanup leaves the delete tombstone
    /// for a later public delete to recover after its claim goes stale.
    async fn cleanup_failed_repo(&self, namespace: &str, name: &str, id: &str) {
        let slug = Self::wal_slug(namespace, id);
        let claim = match self.meta.claim_delete(namespace, name, Some(id)).await {
            Ok(Some(claim)) => claim,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(repo = %slug, %error, "artifacts: failed to claim repository cleanup");
                return;
            }
        };
        match self.wal().purge(&slug).await {
            Ok(()) => {
                if let Err(error) = self.meta.finish_delete(namespace, name, &claim).await {
                    tracing::warn!(repo = %slug, %error, "artifacts: failed to finish repository cleanup");
                } else {
                    self.meta.remove_id_pointer(namespace, id).await;
                }
            }
            Err(error) => {
                if let Err(release_error) = self
                    .meta
                    .release_delete_claim(namespace, name, &claim)
                    .await
                {
                    tracing::warn!(repo = %slug, %release_error, "artifacts: failed to release cleanup claim");
                }
                tracing::warn!(repo = %slug, %error, "artifacts: repository cleanup purge failed");
            }
        }
    }

    async fn bare(&self, namespace: &str, name: &str) -> Result<PathBuf, ArtifactsError> {
        let slug = self.resolve_wal_slug(namespace, name).await?;
        self.wal().ensure_synced(&slug).await.map_err(map_wal)
    }

    pub async fn create_repo(
        &self,
        namespace: &str,
        name: &str,
        opts: RepoOptions,
    ) -> Result<CreateRepoResult, ArtifactsError> {
        validate_repo_slug(namespace, name)?;
        let default_branch = opts
            .set_default_branch
            .clone()
            .unwrap_or_else(|| "main".to_string());
        validate_branch_name(&default_branch)?;
        let (token_record, token_result) = create_token_record("write", Some(INITIAL_TOKEN_TTL))?;
        let now = now_iso();
        let meta = RepoMeta {
            id: super::meta::new_repo_id(),
            name: name.to_string(),
            description: opts.description.clone(),
            default_branch: default_branch.clone(),
            created_at: now.clone(),
            updated_at: now,
            last_push_at: None,
            source: None,
            read_only: opts.read_only,
            status: REPO_STATUS_CREATING.to_string(),
            pending_since: Some(now_unix()),
            deleting: false,
            deleting_at: None,
            deleting_token: None,
            tokens: vec![token_record],
        };
        self.meta.write_new(namespace, &meta).await?;
        if let Err(error) = self.meta.write_id_pointer(namespace, name, &meta.id).await {
            self.cleanup_failed_repo(namespace, name, &meta.id).await;
            return Err(error);
        }
        let _heartbeat = self.start_pending_heartbeat(namespace, name, &meta.id);
        let slug = Self::wal_slug(namespace, &meta.id);
        let wal = self.wal();
        if let Err(error) = initialize_repo_wal(&wal, &slug, &default_branch).await {
            self.cleanup_failed_repo(namespace, name, &meta.id).await;
            return Err(error);
        }
        if let Err(error) = self.meta.mark_ready(namespace, name, &meta.id).await {
            self.cleanup_failed_repo(namespace, name, &meta.id).await;
            return Err(error);
        }
        let remote = self.remote(namespace, &meta);
        self.emit_repo_event(
            namespace,
            &meta.name,
            &meta.id,
            super::host::RepoEventKind::Created,
        );
        Ok(CreateRepoResult {
            id: meta.id,
            name: meta.name,
            description: meta.description,
            default_branch: meta.default_branch,
            remote,
            token: token_result.plaintext,
        })
    }

    /// Best-effort repository lifecycle event for the webhook pump. Ref
    /// events are durable (the cursor only advances on a 2xx); created and
    /// deleted are not, so they send once with a short retry and drop on
    /// failure. Never fails the lifecycle operation itself.
    fn emit_repo_event(
        &self,
        namespace: &str,
        name: &str,
        id: &str,
        kind: super::host::RepoEventKind,
    ) {
        if let Some(pump) = self.webhook.as_ref() {
            pump.emit_repo(
                namespace.to_string(),
                name.to_string(),
                id.to_string(),
                kind,
            );
        }
    }

    /// Import an uploaded git bundle file into a repository. A missing
    /// repository is created (the bundle may hold full history or be empty,
    /// in which case an empty repository is created); an existing repository
    /// is filled only when it has no refs yet, so an import can seed initial
    /// content without ever overwriting history. Anything else is a 409.
    /// The bundle file stays on disk: bodies are streamed to it by the
    /// caller, and every step below shells out to git against paths.
    pub async fn import_bundle_upload(
        &self,
        namespace: &str,
        name: &str,
        bundle_file: &std::path::Path,
    ) -> Result<(bool, Value), ArtifactsError> {
        validate_repo_slug(namespace, name)?;
        let staged = tempfile::tempdir()
            .map_err(|error| ArtifactsError::internal(format!("temp dir: {error}")))?;
        let bare = staged.path().join("source.git");
        let bare_arg = path_arg(&bare)?;
        run_git(&["init", "--bare", &bare_arg], &[], QUICK_TIMEOUT)
            .await
            .map_err(map_git)?;
        let git_dir = format!("--git-dir={}", bare.display());
        let bundle_arg = path_arg(bundle_file)?;
        run_git(
            &[
                git_dir.as_str(),
                "fetch",
                "--force",
                bundle_arg.as_str(),
                "+refs/heads/*:refs/heads/*",
                "+refs/tags/*:refs/tags/*",
            ],
            &[],
            git::git::BUNDLE_TIMEOUT,
        )
        .await
        .map_err(|error| ArtifactsError::invalid_input(format!("bundle fetch failed: {error}")))?;
        // A bundle may record HEAD; otherwise point it at the first branch
        // so the imported incarnation has a usable default.
        if clone_head_branch(&bare).await.is_none() {
            if let Some(branch) = first_bare_branch(&bare).await {
                set_symbolic_head(&bare, &branch).await.map_err(map_git)?;
            }
        }
        if self.meta.read(namespace, name).await?.is_some() {
            let slug = self.resolve_wal_slug(namespace, name).await?;
            let existing = self.bare(namespace, name).await?;
            if bare_has_refs(&existing).await? {
                return Err(ArtifactsError::already_exists(format!(
                    "repository {name:?} already has commits; import-bundle only fills a new or empty repository"
                )));
            }
            let wal = self.wal();
            git::import::import_repo(
                &wal,
                &slug,
                &bare,
                &git::import::ImportOptions {
                    verify: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(map_bundle_import_error)?;
            return self
                .repo_info(namespace, name)
                .await
                .map(|info| (false, info));
        }
        let default_branch = clone_head_branch(&bare)
            .await
            .unwrap_or_else(|| "main".to_string());
        self.finish_copied_repo(
            namespace,
            CopiedRepoSpec {
                name: name.to_string(),
                description: None,
                read_only: false,
                default_branch,
                source: Some("bundle:upload".to_string()),
                bare,
                pending_status: REPO_STATUS_IMPORTING,
                failure: ("IMPORT_FAILED", 10301),
            },
        )
        .await
        .map(|created| (true, created))
    }

    pub async fn repo_info(&self, namespace: &str, name: &str) -> Result<Value, ArtifactsError> {
        let meta = self.require_repo(namespace, name).await?;
        serde_json::to_value(meta.info(self.remote(namespace, &meta)))
            .map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn get_repo(&self, namespace: &str, name: &str) -> Result<Value, ArtifactsError> {
        let meta = self.require_repo(namespace, name).await?;
        Ok(json!({ "name": meta.name, "id": meta.id }))
    }

    pub async fn list_repos(
        &self,
        namespace: &str,
        limit: Option<usize>,
        cursor: Option<&str>,
    ) -> Result<Value, ArtifactsError> {
        validate_namespace(namespace)?;
        let limit = limit.unwrap_or(DEFAULT_LIST_LIMIT);
        if limit == 0 || limit > MAX_LIST_LIMIT {
            return Err(ArtifactsError::invalid_input(format!(
                "limit must be between 1 and {MAX_LIST_LIMIT}"
            )));
        }
        let offset = decode_offset(cursor)?;
        let repos = self.meta.list(namespace).await?;
        let total = repos.len();
        let page: Vec<RepoListItem> = repos
            .iter()
            .skip(offset)
            .take(limit)
            .map(RepoMeta::list_item)
            .collect();
        let next = offset.saturating_add(page.len());
        let mut output = json!({
            "repos": page,
            "total": total,
        });
        if next < total && !page.is_empty() {
            output["cursor"] = json!(encode_offset(next));
        }
        Ok(output)
    }

    pub async fn delete_repo(&self, namespace: &str, name: &str) -> Result<Value, ArtifactsError> {
        validate_repo_slug(namespace, name)?;
        let Some(claim) = self.meta.claim_delete(namespace, name, None).await? else {
            return Ok(json!(false));
        };
        let slug = Self::wal_slug(namespace, &claim.id);
        let _heartbeat = self.start_delete_heartbeat(namespace, name, &claim);
        if let Err(error) = self.wal().purge(&slug).await {
            if let Err(release_error) = self
                .meta
                .release_delete_claim(namespace, name, &claim)
                .await
            {
                tracing::warn!(repo = %slug, %release_error, "artifacts: failed to release delete claim");
            }
            tracing::warn!(repo = %slug, %error, "artifacts: repository purge failed");
            return Err(ArtifactsError::upstream(format!(
                "repository purge failed: {error:#}"
            )));
        }
        let removed = self.meta.finish_delete(namespace, name, &claim).await?;
        if removed {
            // The pointer is keyed by this incarnation's id, so removing it
            // can never strand a recreated repository's pointer.
            self.meta.remove_id_pointer(namespace, &claim.id).await;
            self.emit_repo_event(
                namespace,
                name,
                &claim.id,
                super::host::RepoEventKind::Deleted,
            );
        }
        Ok(json!(removed))
    }

    pub async fn create_token(
        &self,
        namespace: &str,
        name: &str,
        scope: Option<&str>,
        ttl: Option<u64>,
    ) -> Result<Value, ArtifactsError> {
        let scope = scope.unwrap_or("write").to_string();
        let mut created: Option<CreateTokenResult> = None;
        self.meta
            .update(namespace, name, |meta| {
                meta.ensure_ready()?;
                let (record, result) = create_token_record(&scope, ttl)?;
                meta.tokens.push(record);
                created = Some(result.clone());
                Ok(())
            })
            .await?;
        let result = created.ok_or_else(|| ArtifactsError::internal("token was not created"))?;
        serde_json::to_value(result).map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn list_tokens(&self, namespace: &str, name: &str) -> Result<Value, ArtifactsError> {
        let meta = self.require_repo(namespace, name).await?;
        let now = now_unix();
        let tokens: Vec<TokenInfo> = meta
            .tokens
            .iter()
            .map(|record| token_info(record, now))
            .collect();
        let result = TokenListResult {
            total: tokens.len(),
            tokens,
        };
        serde_json::to_value(result).map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn revoke_token(
        &self,
        namespace: &str,
        name: &str,
        token_or_id: &str,
    ) -> Result<Value, ArtifactsError> {
        let mut revoked = false;
        self.meta
            .update(namespace, name, |meta| {
                meta.ensure_ready()?;
                revoked = revoke_in_meta(meta, token_or_id)?;
                Ok(())
            })
            .await?;
        Ok(json!(revoked))
    }

    pub async fn import_repo(
        &self,
        namespace: &str,
        params: &Value,
    ) -> Result<Value, ArtifactsError> {
        validate_namespace(namespace)?;
        let source = params
            .get("source")
            .and_then(Value::as_object)
            .ok_or_else(|| ArtifactsError::invalid_input("import requires source"))?;
        let url = source
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| ArtifactsError::invalid_input("import source.url is required"))?;
        let parsed = validate_import_url(url)?;
        // The normalized serialization is what git dials. The raw string is
        // never passed to git: WHATWG parsing (which the `url` crate
        // follows) and curl disagree on raw `\`, whitespace, and control
        // characters in the authority, so the preflight below must see the
        // same host git connects to. Raw differentials are refused above.
        let normalized_url = parsed.as_str().to_string();
        let host = parsed
            .host_str()
            .ok_or_else(|| ArtifactsError::invalid_url("import source has no host"))?;
        let port = parsed.port_or_known_default().unwrap_or(443);
        let host_for_check = host.trim_start_matches('[').trim_end_matches(']');
        let policy = crate::egress::EgressPolicy::public();
        let mut pinned_addresses: Option<Vec<std::net::IpAddr>> = None;
        if let Ok(ip) = host_for_check.parse::<std::net::IpAddr>() {
            if let Err(refusal) = policy.check_public_ip(host_for_check, ip) {
                return Err(ArtifactsError::invalid_url(format!(
                    "import source must be a public host: {refusal}"
                )));
            }
        } else {
            match policy.check_public_host(host_for_check).await {
                Ok(addresses) => pinned_addresses = Some(addresses),
                Err(crate::egress::HostCheckError::Refused(refusal)) => {
                    return Err(ArtifactsError::invalid_url(format!(
                        "import source must be a public host: {refusal}"
                    )));
                }
                Err(crate::egress::HostCheckError::Resolve(error)) => {
                    return Err(ArtifactsError::invalid_url(format!(
                        "import source host does not resolve: {error}"
                    )));
                }
            }
        }
        let branch = source
            .get("branch")
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Some(branch) = &branch {
            validate_branch_name(branch)?;
        }
        // Refuse imports on git too old to honor the DNS pin: the unknown
        // `http.curloptResolve` key would be silently ignored.
        ensure_git_curlopt_resolve().await?;
        let depth = match source.get("depth") {
            Some(Value::Number(number)) => number
                .as_u64()
                .filter(|depth| (1..=MAX_IMPORT_DEPTH).contains(depth))
                .ok_or_else(|| {
                    ArtifactsError::invalid_input(format!(
                        "import depth must be between 1 and {MAX_IMPORT_DEPTH}"
                    ))
                })?,
            Some(_) => {
                return Err(ArtifactsError::invalid_input(format!(
                    "import depth must be between 1 and {MAX_IMPORT_DEPTH}"
                )))
            }
            None => 0,
        };
        let target = params
            .get("target")
            .and_then(Value::as_object)
            .ok_or_else(|| ArtifactsError::invalid_input("import requires target"))?;
        let name = target
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| ArtifactsError::invalid_input("import target.name is required"))?;
        validate_repo_slug(namespace, name)?;
        let target_opts = target.get("opts").cloned().unwrap_or(Value::Null);
        let description = target_opts
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string);
        let read_only = target_opts
            .get("readOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        // Fail before cloning if the target already exists.
        if self.meta.read(namespace, name).await?.is_some() {
            return Err(ArtifactsError::already_exists(format!(
                "repository {name:?} already exists"
            )));
        }
        // Bound how many attacker-chosen clones run at once, and refuse to
        // start when they are all busy long enough that the caller goes away.
        let _permit = IMPORT_SEMAPHORE
            .acquire()
            .await
            .map_err(|error| ArtifactsError::internal(format!("import limiter: {error}")))?;
        let temp = tempfile::tempdir()
            .map_err(|error| ArtifactsError::internal(format!("temp dir: {error}")))?;
        let bare = temp.path().join("source.git");
        let bare_arg = path_arg(&bare)?;
        let args = build_clone_args(
            &normalized_url,
            host_for_check,
            port,
            pinned_addresses.as_deref(),
            branch.as_deref(),
            depth,
            &bare_arg,
        );
        let ceiling = self.git.config.limits.max_repo_bytes;
        run_clone_capped(&args, temp.path(), ceiling)
            .await
            .map_err(|error| map_clone_error(&error, host_for_check))?;
        let default_branch = clone_head_branch(&bare)
            .await
            .unwrap_or_else(|| "main".to_string());
        let source_label = Some(normalized_url);
        self.finish_copied_repo(
            namespace,
            CopiedRepoSpec {
                name: name.to_string(),
                description,
                read_only,
                default_branch,
                source: source_label,
                bare,
                pending_status: REPO_STATUS_IMPORTING,
                failure: ("IMPORT_FAILED", 10301),
            },
        )
        .await
    }

    pub async fn fork_repo(
        &self,
        namespace: &str,
        source_name: &str,
        params: &Value,
    ) -> Result<Value, ArtifactsError> {
        validate_namespace(namespace)?;
        let source_meta = self.require_repo(namespace, source_name).await?;
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| ArtifactsError::invalid_input("fork requires name"))?;
        validate_repo_slug(namespace, name)?;
        let opts = params.get("opts").cloned().unwrap_or(Value::Null);
        let description = opts
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string);
        let read_only = opts
            .get("readOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let default_branch_only = opts
            .get("defaultBranchOnly")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if self.meta.read(namespace, name).await?.is_some() {
            return Err(ArtifactsError::already_exists(format!(
                "repository {name:?} already exists"
            )));
        }
        let source_bare = self.bare(namespace, source_name).await?;
        let source_slug = Self::wal_slug(namespace, &source_meta.id);
        let source_manifest = self
            .wal()
            .read_manifest(&source_slug)
            .await
            .map_err(map_wal)?
            .unwrap_or_default();
        let source_has_refs = !source_manifest.refs.is_empty();
        let default_ref = format!("refs/heads/{}", source_meta.default_branch);
        let has_default_branch = source_manifest.refs.contains_key(&default_ref);
        let temp = tempfile::tempdir()
            .map_err(|error| ArtifactsError::internal(format!("temp dir: {error}")))?;
        let target_bare = temp.path().join("fork.git");
        let source_arg = path_arg(&source_bare)?;
        let target_arg = path_arg(&target_bare)?;
        let mut args: Vec<String> = vec!["clone".into(), "--bare".into(), "--no-hardlinks".into()];
        // An empty source has no default branch to pass to `clone --branch`;
        // clone it bare and let the per-repository default branch stand. A
        // non-empty default-only fork requires the configured default branch;
        // silently copying every branch would violate defaultBranchOnly.
        if default_branch_only {
            if source_has_refs && !has_default_branch {
                return Err(ArtifactsError::branch_not_found(format!(
                    "source repository has no branch {:?}",
                    source_meta.default_branch
                )));
            }
            if has_default_branch {
                args.push("--single-branch".into());
                args.push("--branch".into());
                args.push(source_meta.default_branch.clone());
            }
        }
        args.push("--".into());
        args.push(source_arg);
        args.push(target_arg);
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        run_git(
            &arg_refs,
            &[("GIT_TERMINAL_PROMPT", "0"), ("GIT_CONFIG_NOSYSTEM", "1")],
            Duration::from_secs(300),
        )
        .await
        .map_err(|error| {
            ArtifactsError::new("FORK_FAILED", 10300, format!("fork clone failed: {error}"))
        })?;
        let default_branch = if source_has_refs {
            clone_head_branch(&target_bare)
                .await
                .unwrap_or_else(|| source_meta.default_branch.clone())
        } else {
            source_meta.default_branch.clone()
        };
        if !source_has_refs && default_branch != "main" {
            set_symbolic_head(&target_bare, &default_branch)
                .await
                .map_err(map_git)?;
        }
        let source_label = Some(format!("artifacts:{namespace}/{source_name}"));
        self.finish_copied_repo(
            namespace,
            CopiedRepoSpec {
                name: name.to_string(),
                description,
                read_only,
                default_branch,
                source: source_label,
                bare: target_bare,
                pending_status: REPO_STATUS_FORKING,
                failure: ("FORK_FAILED", 10300),
            },
        )
        .await
    }

    async fn finish_copied_repo(
        &self,
        namespace: &str,
        spec: CopiedRepoSpec,
    ) -> Result<Value, ArtifactsError> {
        let CopiedRepoSpec {
            name,
            description,
            read_only,
            default_branch,
            source,
            bare,
            pending_status,
            failure,
        } = spec;
        validate_branch_name(&default_branch)?;
        let (token_record, token_result) = create_token_record("write", Some(INITIAL_TOKEN_TTL))?;
        let now = now_iso();
        let meta = RepoMeta {
            id: super::meta::new_repo_id(),
            name: name.clone(),
            description,
            default_branch,
            created_at: now.clone(),
            updated_at: now,
            last_push_at: None,
            source,
            read_only,
            status: pending_status.to_string(),
            pending_since: Some(now_unix()),
            deleting: false,
            deleting_at: None,
            deleting_token: None,
            tokens: vec![token_record],
        };
        self.meta.write_new(namespace, &meta).await?;
        if let Err(error) = self.meta.write_id_pointer(namespace, &name, &meta.id).await {
            self.cleanup_failed_repo(namespace, &name, &meta.id).await;
            return Err(error);
        }
        let _heartbeat = self.start_pending_heartbeat(namespace, &name, &meta.id);
        let slug = Self::wal_slug(namespace, &meta.id);
        let wal = self.wal();
        let has_refs = match bare_has_refs(&bare).await {
            Ok(has_refs) => has_refs,
            Err(error) => {
                self.cleanup_failed_repo(namespace, &name, &meta.id).await;
                return Err(error);
            }
        };
        let imported = if has_refs {
            git::import::import_repo(
                &wal,
                &slug,
                &bare,
                &git::import::ImportOptions {
                    verify: true,
                    ..Default::default()
                },
            )
            .await
            .map(|_| ())
            .map_err(|error| {
                ArtifactsError::new(failure.0, failure.1, format!("import failed: {error}"))
            })
        } else {
            initialize_repo_wal(&wal, &slug, &meta.default_branch).await
        };
        if let Err(error) = imported {
            self.cleanup_failed_repo(namespace, &name, &meta.id).await;
            return Err(error);
        }
        if let Err(error) = self.meta.mark_ready(namespace, &name, &meta.id).await {
            self.cleanup_failed_repo(namespace, &name, &meta.id).await;
            return Err(error);
        }
        let remote = self.remote(namespace, &meta);
        self.emit_repo_event(
            namespace,
            &meta.name,
            &meta.id,
            super::host::RepoEventKind::Created,
        );
        serde_json::to_value(CreateRepoResult {
            id: meta.id,
            name: meta.name,
            description: meta.description,
            default_branch: meta.default_branch,
            remote,
            token: token_result.plaintext,
        })
        .map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn list_refs(
        &self,
        namespace: &str,
        name: &str,
        prefix: Option<&str>,
        limit: Option<usize>,
        cursor: Option<&str>,
    ) -> Result<Value, ArtifactsError> {
        let meta = self.require_repo(namespace, name).await?;
        if let Some(prefix) = prefix {
            if !prefix.starts_with("refs/") {
                return Err(ArtifactsError::invalid_input(
                    "listRefs prefix must start with refs/",
                ));
            }
            if prefix.len() > 256 {
                return Err(ArtifactsError::invalid_input(
                    "listRefs prefix must be at most 256 UTF-8 bytes",
                ));
            }
        }
        let limit = limit.unwrap_or(MAX_REFS_LIMIT);
        if limit == 0 || limit > MAX_REFS_LIMIT {
            return Err(ArtifactsError::invalid_input(format!(
                "listRefs limit must be between 1 and {MAX_REFS_LIMIT}"
            )));
        }
        let offset = decode_refs_cursor(cursor, prefix)?;
        let slug = Self::wal_slug(namespace, &meta.id);
        let manifest = self
            .wal()
            .read_manifest(&slug)
            .await
            .map_err(map_wal)?
            .unwrap_or_default();
        let head_target = manifest
            .head
            .clone()
            .unwrap_or_else(|| format!("refs/heads/{}", meta.default_branch));
        let head_hash = manifest
            .refs
            .get(&head_target)
            .map(|entry| entry.sha.clone());
        let mut refs: Vec<GitRefEntry> = manifest
            .refs
            .iter()
            .filter(|(refname, _)| prefix.is_none_or(|prefix| refname.starts_with(prefix)))
            .map(|(refname, entry)| {
                let kind = if refname.starts_with("refs/heads/") {
                    "branch"
                } else if refname.starts_with("refs/tags/") {
                    "tag"
                } else {
                    "other"
                };
                let short_name = refname
                    .strip_prefix("refs/heads/")
                    .or_else(|| refname.strip_prefix("refs/tags/"))
                    .unwrap_or(refname.as_str())
                    .to_string();
                GitRefEntry {
                    name: refname.clone(),
                    short_name,
                    kind: kind.to_string(),
                    hash: entry.sha.clone(),
                    peeled_hash: manifest.peeled.get(refname).cloned(),
                }
            })
            .collect();
        refs.sort_by(|left, right| left.name.cmp(&right.name));
        let total = refs.len();
        let page: Vec<GitRefEntry> = refs.into_iter().skip(offset).take(limit).collect();
        let next = offset.saturating_add(page.len());
        let result = ListRefsResult {
            head: GitHeadRef {
                target: head_target,
                hash: head_hash,
            },
            refs: page,
            cursor: (next < total).then(|| encode_refs_cursor(prefix, next)),
        };
        serde_json::to_value(result).map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn read_commit(
        &self,
        namespace: &str,
        name: &str,
        hash: &str,
    ) -> Result<Value, ArtifactsError> {
        self.require_repo(namespace, name).await?;
        let hash = validate_oid(hash)?;
        let bare = self.bare(namespace, name).await?;
        let Some(commit) = read_commit_metadata(&bare, &hash).await? else {
            return Ok(Value::Null);
        };
        serde_json::to_value(commit).map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn log(
        &self,
        namespace: &str,
        name: &str,
        reference: Option<&str>,
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Result<Value, ArtifactsError> {
        self.require_repo(namespace, name).await?;
        let reference = reference.unwrap_or("HEAD");
        validate_ref_arg(reference)?;
        let limit = limit.unwrap_or(50).min(MAX_LOG_LIMIT);
        let offset = offset.unwrap_or(0);
        if limit == 0 {
            return Ok(json!([]));
        }
        let bare = self.bare(namespace, name).await?;
        let Some(commit) = resolve_spec(&bare, &format!("{reference}^{{commit}}")).await? else {
            return Ok(json!([]));
        };
        let git_dir = path_arg(&bare)?;
        let skip_arg = format!("--skip={offset}");
        let count_arg = format!("--max-count={limit}");
        let out = run_git(
            &[
                &format!("--git-dir={git_dir}"),
                "rev-list",
                "--first-parent",
                &skip_arg,
                &count_arg,
                &commit,
            ],
            &[],
            QUICK_TIMEOUT,
        )
        .await
        .map_err(map_git)?;
        let hashes: Vec<String> = out
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect();
        let results: Vec<Result<Option<CommitMetadata>, ArtifactsError>> = stream::iter(hashes)
            .map(|hash| {
                let bare = bare.clone();
                async move { read_commit_metadata(&bare, &hash).await }
            })
            .buffered(COMMIT_METADATA_CONCURRENCY)
            .collect()
            .await;
        let mut commits = Vec::with_capacity(results.len());
        for result in results {
            if let Some(commit) = result? {
                commits.push(commit);
            }
        }
        serde_json::to_value(commits).map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn read_tree(
        &self,
        namespace: &str,
        name: &str,
        request: &Value,
    ) -> Result<Value, ArtifactsError> {
        self.require_repo(namespace, name).await?;
        let bare = self.bare(namespace, name).await?;
        if let Some(hash) = request.get("hash").and_then(Value::as_str) {
            let hash = validate_oid(hash)?;
            let Some(kind) = object_type(&bare, &hash).await? else {
                return Ok(Value::Null);
            };
            let tree = match kind.as_str() {
                "tree" => hash,
                "commit" => match resolve_spec(&bare, &format!("{hash}^{{tree}}")).await? {
                    Some(tree) => tree,
                    None => return Ok(Value::Null),
                },
                _ => {
                    return Err(ArtifactsError::invalid_input(
                        "readTree object is not a tree or commit",
                    ))
                }
            };
            let entries = list_tree_entries(&bare, &tree).await?;
            let entries: Vec<TreeEntry> = entries
                .into_iter()
                .map(|entry| TreeEntry {
                    name: entry.name,
                    mode: entry.mode,
                    hash: entry.hash,
                    kind: entry.kind,
                    size: entry.size,
                })
                .collect();
            return serde_json::to_value(entries)
                .map_err(|error| ArtifactsError::internal(error.to_string()));
        }
        let opts = parse_tree_options(request.get("opts").unwrap_or(&Value::Null))?;
        let (tree, offset, recursive, max_depth, cursor_path) = if let Some(cursor) = &opts.cursor {
            let cursor = decode_tree_cursor(cursor)?;
            (
                cursor.tree,
                cursor.offset,
                cursor.recursive,
                cursor.max_depth,
                Some(cursor.path),
            )
        } else {
            let base = resolve_spec(&bare, &format!("{}^{{tree}}", opts.reference)).await?;
            let Some(base_tree) = base else {
                return Ok(Value::Null);
            };
            let tree = if opts.path.is_empty() {
                base_tree
            } else {
                let Some(oid) = resolve_spec(&bare, &format!("{base_tree}:{}", opts.path)).await?
                else {
                    return Ok(Value::Null);
                };
                if object_type(&bare, &oid).await?.as_deref() != Some("tree") {
                    return Ok(Value::Null);
                }
                oid
            };
            (tree, 0, opts.recursive, opts.max_depth, None)
        };
        let output_path = cursor_path.unwrap_or_else(|| opts.path.clone());
        let mut page = Vec::new();
        let mut walker = TreeWalker {
            bare: &bare,
            recursive,
            max_depth,
            skip: offset,
            limit: opts.limit,
            seen: 0,
            has_more: false,
            truncated_by_depth: false,
        };
        walker.collect(&tree, "", 1, &mut page).await?;
        let has_more = walker.has_more;
        let truncated_by_depth = walker.truncated_by_depth;
        let truncated = has_more || truncated_by_depth;
        let listing = TreeListing {
            tree_hash: tree.clone(),
            path: output_path.clone(),
            truncated,
            entries: page,
            cursor: has_more.then(|| {
                encode_tree_cursor(
                    &tree,
                    offset.saturating_add(opts.limit),
                    recursive,
                    max_depth,
                    &output_path,
                )
            }),
            incomplete: truncated_by_depth.then_some(true),
        };
        serde_json::to_value(listing).map_err(|error| ArtifactsError::internal(error.to_string()))
    }

    pub async fn read_blob(
        &self,
        namespace: &str,
        name: &str,
        hash: &str,
    ) -> Result<Value, ArtifactsError> {
        self.require_repo(namespace, name).await?;
        let hash = validate_oid(hash)?;
        let bare = self.bare(namespace, name).await?;
        let Some(kind) = object_type(&bare, &hash).await? else {
            return Ok(Value::Null);
        };
        if kind != "blob" {
            return Ok(Value::Null);
        }
        let repo = LocalRepo::open(&bare).map_err(map_git)?;
        if let Some(size) = repo.object_size(&hash).await.map_err(map_git)? {
            if size > MAX_CONTENT_READ_BYTES {
                return Err(ArtifactsError::memory_limit(format!(
                    "blob {hash} is {size} bytes; content reads are limited to {MAX_CONTENT_READ_BYTES} bytes"
                )));
            }
        }
        let bytes = repo.cat_blob(&hash).await.map_err(map_git)?;
        Ok(json!({
            "base64": base64::engine::general_purpose::STANDARD.encode(bytes),
            "mime": "application/octet-stream",
        }))
    }

    pub async fn read_file(
        &self,
        namespace: &str,
        name: &str,
        reference: &str,
        path: &str,
    ) -> Result<Value, ArtifactsError> {
        self.require_repo(namespace, name).await?;
        if reference.is_empty() || path.is_empty() {
            return Err(ArtifactsError::invalid_input(
                "readFile requires non-empty ref and path",
            ));
        }
        validate_ref_arg(reference)?;
        validate_relative_path(path)?;
        let bare = self.bare(namespace, name).await?;
        let spec = format!("{reference}:{path}");
        let Some(oid) = resolve_spec(&bare, &spec).await? else {
            return Ok(Value::Null);
        };
        if object_type(&bare, &oid).await?.as_deref() != Some("blob") {
            return Ok(Value::Null);
        }
        let repo = LocalRepo::open(&bare).map_err(map_git)?;
        if let Some(size) = repo.object_size(&oid).await.map_err(map_git)? {
            if size > MAX_CONTENT_READ_BYTES {
                return Err(ArtifactsError::memory_limit(format!(
                    "file {path:?} is {size} bytes; content reads are limited to {MAX_CONTENT_READ_BYTES} bytes"
                )));
            }
        }
        let bytes = repo.cat_blob(&oid).await.map_err(map_git)?;
        Ok(json!({
            "base64": base64::engine::general_purpose::STANDARD.encode(bytes),
            "mime": guess_mime(path),
        }))
    }

    pub async fn call(
        &self,
        namespace: &str,
        operation: &str,
        request: &Value,
    ) -> Result<Value, ArtifactsError> {
        validate_namespace(namespace)?;
        let name = request.get("name").and_then(Value::as_str);
        match operation {
            "create" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_repo_name("create requires name"))?;
                let opts: RepoOptions = match request.get("opts") {
                    None | Some(Value::Null) => RepoOptions::default(),
                    Some(value) => serde_json::from_value(value.clone()).map_err(|error| {
                        ArtifactsError::invalid_input(format!("invalid repo options: {error}"))
                    })?,
                };
                serde_json::to_value(self.create_repo(namespace, name, opts).await?)
                    .map_err(|error| ArtifactsError::internal(error.to_string()))
            }
            "get" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_repo_name("get requires name"))?;
                self.get_repo(namespace, name).await
            }
            "list" => {
                let limit = request
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize);
                let cursor = request.get("cursor").and_then(Value::as_str);
                self.list_repos(namespace, limit, cursor).await
            }
            "import" => self.import_repo(namespace, request).await,
            "delete" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_repo_name("delete requires name"))?;
                self.delete_repo(namespace, name).await
            }
            "info" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("info requires name"))?;
                self.repo_info(namespace, name).await
            }
            "create_token" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("createToken requires name"))?;
                let scope = match request.get("scope") {
                    None => None,
                    Some(Value::String(scope)) => Some(scope.as_str()),
                    Some(_) => {
                        return Err(ArtifactsError::invalid_input(
                            "token scope must be \"read\" or \"write\"",
                        ))
                    }
                };
                let ttl = parse_ttl(request.get("ttl"))?;
                self.create_token(namespace, name, scope, ttl).await
            }
            "list_tokens" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("listTokens requires name"))?;
                self.list_tokens(namespace, name).await
            }
            "revoke_token" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("revokeToken requires name"))?;
                let token_or_id = request
                    .get("tokenOrId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        ArtifactsError::invalid_input("revokeToken requires tokenOrId")
                    })?;
                self.revoke_token(namespace, name, token_or_id).await
            }
            "fork" => {
                let source =
                    name.ok_or_else(|| ArtifactsError::invalid_input("fork requires source name"))?;
                let target = request
                    .get("target")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ArtifactsError::invalid_input("fork requires target"))?;
                let params = json!({
                    "name": target,
                    "opts": request.get("opts").cloned().unwrap_or(Value::Null),
                });
                self.fork_repo(namespace, source, &params).await
            }
            "info_repo" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("info requires name"))?;
                self.repo_info(namespace, name).await
            }
            "log" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("log requires name"))?;
                let opts = request.get("opts").cloned().unwrap_or(Value::Null);
                let reference = opts.get("ref").and_then(Value::as_str);
                let limit = opts
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize);
                let offset = opts
                    .get("offset")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize);
                self.log(namespace, name, reference, limit, offset).await
            }
            "list_refs" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("listRefs requires name"))?;
                let opts = request.get("opts").cloned().unwrap_or(Value::Null);
                let prefix = opts.get("prefix").and_then(Value::as_str);
                let limit = opts
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize);
                let cursor = opts.get("cursor").and_then(Value::as_str);
                self.list_refs(namespace, name, prefix, limit, cursor).await
            }
            "read_commit" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("readCommit requires name"))?;
                let hash = request
                    .get("hash")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ArtifactsError::invalid_input("readCommit requires hash"))?;
                self.read_commit(namespace, name, hash).await
            }
            "read_tree" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("readTree requires name"))?;
                self.read_tree(namespace, name, request).await
            }
            "read_blob" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("readBlob requires name"))?;
                let hash = request
                    .get("hash")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ArtifactsError::invalid_input("readBlob requires hash"))?;
                self.read_blob(namespace, name, hash).await
            }
            "read_file" => {
                let name =
                    name.ok_or_else(|| ArtifactsError::invalid_input("readFile requires name"))?;
                let reference = request
                    .get("ref")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ArtifactsError::invalid_input("readFile requires ref"))?;
                let path = request
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ArtifactsError::invalid_input("readFile requires path"))?;
                self.read_file(namespace, name, reference, path).await
            }
            other => Err(ArtifactsError::invalid_input(format!(
                "unknown Artifacts operation {other:?}"
            ))),
        }
    }
}

/// At most this many import clones run at once process-wide. The clone source
/// is attacker-chosen (a Worker-supplied URL), so an unbounded burst is disk
/// and egress budget, and a 300 s clone holds a temp dir the whole time.
static IMPORT_SEMAPHORE: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(MAX_CONCURRENT_IMPORTS);

/// Cached `git --version`; `http.curloptResolve` is only honored by git >= 2.37.
static GIT_VERSION: tokio::sync::OnceCell<(u64, u64)> = tokio::sync::OnceCell::const_new();

/// Reject raw import URLs before WHATWG parsing. The `url` crate treats `\`
/// in a special-scheme authority as a path separator and strips ASCII
/// tabs/newlines, while curl treats a backslash as a userinfo/host separator
/// and keeps the whitespace: `https://good.example\@10.0.0.5/…` validates as
/// public `good.example` here but curl dials `10.0.0.5`. Callers must pass
/// the returned normalized serialization (the same bytes curl resolves
/// against) to git, never the raw string.
fn validate_import_url(url: &str) -> Result<url::Url, ArtifactsError> {
    if url
        .bytes()
        .any(|byte| byte == b'\\' || byte.is_ascii_whitespace() || byte.is_ascii_control())
    {
        return Err(ArtifactsError::invalid_input(
            "import source URL must not contain backslashes, whitespace, or control characters",
        ));
    }
    let parsed = url::Url::parse(url)
        .map_err(|_| ArtifactsError::invalid_input(format!("invalid import URL {url:?}")))?;
    if parsed.scheme() != "https" || parsed.host_str().is_none() {
        return Err(ArtifactsError::invalid_input(
            "import source must be a public HTTPS Git URL",
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ArtifactsError::new(
            "REMOTE_AUTH_REQUIRED",
            10106,
            "import source must not carry credentials",
        ));
    }
    Ok(parsed)
}

/// Build the `git clone` argv from the normalized URL and the preflight's
/// DNS answers. The `-c` entries are the only git configuration in effect
/// (the runner clears the environment and disables system/global config), so
/// the leading `http.curloptResolve=` reset only guards against a future git
/// merging another source in; today a pin always wins because the last value
/// takes precedence for multi-valued keys.
fn build_clone_args(
    normalized_url: &str,
    host: &str,
    port: u16,
    addresses: Option<&[std::net::IpAddr]>,
    branch: Option<&str>,
    depth: u64,
    bare: &str,
) -> Vec<String> {
    // Git performs its own DNS lookup and follows redirects by default.
    // Pin libcurl to the addresses the public-only preflight approved,
    // refuse redirects, and allow only HTTPS for the clone.
    let mut args: Vec<String> = vec![
        "-c".into(),
        "http.followRedirects=false".into(),
        "-c".into(),
        "protocol.allow=never".into(),
        "-c".into(),
        "protocol.https.allow=always".into(),
    ];
    if let Some(pin) = curlopt_resolve(host, port, addresses.unwrap_or(&[])) {
        args.push("-c".into());
        args.push("http.curloptResolve=".into());
        args.push("-c".into());
        args.push(format!("http.curloptResolve={pin}"));
    }
    args.push("clone".into());
    args.push("--bare".into());
    if let Some(branch) = branch {
        args.push("--branch".into());
        args.push(branch.to_string());
    }
    if depth > 0 {
        args.push("--depth".into());
        args.push(depth.to_string());
    }
    args.push("--".into());
    args.push(normalized_url.to_string());
    args.push(bare.to_string());
    args
}

fn curlopt_resolve(host: &str, port: u16, addresses: &[std::net::IpAddr]) -> Option<String> {
    if addresses.is_empty() {
        return None;
    }
    let addresses = addresses
        .iter()
        .map(|ip| match ip {
            std::net::IpAddr::V4(ip) => ip.to_string(),
            std::net::IpAddr::V6(ip) => format!("[{ip}]"),
        })
        .collect::<Vec<_>>()
        .join(",");
    // No `+` prefix: a `+HOST:PORT:ADDR` entry expires after libcurl's DNS
    // cache timeout and resolves again through system DNS, which lets a slow
    // malicious server rebind mid-clone. Without `+` the pin is permanent.
    Some(format!("{}:{port}:{addresses}", host.to_ascii_lowercase()))
}

fn parse_git_version(output: &str) -> Option<(u64, u64)> {
    let version = output
        .strip_prefix("git version ")?
        .split_whitespace()
        .next()?;
    let mut parts = version.split('.');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

async fn git_version() -> Result<(u64, u64), ArtifactsError> {
    GIT_VERSION
        .get_or_try_init(|| async {
            let output = tokio::process::Command::new("git")
                .arg("--version")
                .output()
                .await
                .map_err(|error| {
                    ArtifactsError::internal(format!("git is not available: {error}"))
                })?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            parse_git_version(stdout.trim()).ok_or_else(|| {
                ArtifactsError::internal(format!("cannot parse git version {stdout:?}"))
            })
        })
        .await
        .copied()
}

/// Refuse imports when git cannot honor the DNS pin: older git silently
/// ignores the unknown `http.curloptResolve` key and dials system DNS.
async fn ensure_git_curlopt_resolve() -> Result<(), ArtifactsError> {
    let (major, minor) = git_version().await?;
    if (major, minor) < MIN_GIT_VERSION {
        return Err(ArtifactsError::invalid_url(format!(
            "import requires git >= {}.{} for DNS pinning (found {major}.{minor})",
            MIN_GIT_VERSION.0, MIN_GIT_VERSION.1,
        )));
    }
    Ok(())
}

/// Recursive scratch-dir size on a blocking thread. The temp dir is
/// process-local clone scratch (written by the git child itself, which
/// bypasses any injected filesystem), never cello node storage, so the real
/// filesystem is the correct one here.
#[allow(clippy::disallowed_methods)]
fn dir_size_sync(path: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(_) => continue,
            };
            if file_type.is_dir() {
                stack.push(entry.path());
            } else if file_type.is_file() {
                total = total.saturating_add(entry.metadata().map(|meta| meta.len()).unwrap_or(0));
            }
        }
    }
    total
}

/// Run the import `git clone` with the same locked-down process setup as
/// `run_git` — cleared environment, no system or global config, HTTPS only —
/// killing the clone when its scratch dir passes `max_bytes` (`0` disables
/// the ceiling) or the 300 s deadline hits. Stdout is discarded; stderr is
/// drained (so a chatty clone never blocks on a full pipe) and kept only for
/// the host-side log, never returned to the Worker.
async fn run_clone_capped(
    args: &[String],
    scratch_dir: &Path,
    max_bytes: u64,
) -> Result<(), GitError> {
    use std::os::unix::process::CommandExt as _;
    use std::process::Stdio;

    fn kill_group(pid: u32) {
        unsafe {
            let _ = libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }

    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut command = tokio::process::Command::new("git");
    command
        .args(&arg_refs)
        .env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("LANG", "C.UTF-8")
        .env("HOME", "/nonexistent")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ALLOW_PROTOCOL", "https")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command.as_std_mut().process_group(0);
    let mut child = command.spawn().map_err(GitError::from)?;
    let pid = child.id();
    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take();
    crate::asyncrt::spawn(async move {
        if let Some(mut out) = stdout.take() {
            let _ = tokio::io::copy(&mut out, &mut tokio::io::sink()).await;
        }
    })
    .detach();
    let stderr_task = crate::asyncrt::spawn(async move {
        use tokio::io::AsyncReadExt as _;
        let mut tail = Vec::new();
        if let Some(err) = stderr.take() {
            let mut limited = err.take(64 * 1024);
            let _ = limited.read_to_end(&mut tail).await;
            let mut rest = limited.into_inner();
            let _ = tokio::io::copy(&mut rest, &mut tokio::io::sink()).await;
        }
        tail
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    let status = loop {
        if let Some(status) = child.try_wait().map_err(GitError::from)? {
            break status;
        }
        let scratch_bytes = {
            let scratch = scratch_dir.to_path_buf();
            crate::asyncrt::blocking(move || dir_size_sync(&scratch))
                .await
                .unwrap_or(u64::MAX)
        };
        if max_bytes > 0 && scratch_bytes > max_bytes {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.wait().await;
            let _ = stderr_task.await;
            return Err(GitError::Other(anyhow::anyhow!(
                "clone exceeded the {max_bytes}-byte ceiling"
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.wait().await;
            let _ = stderr_task.await;
            return Err(GitError::Timeout(format!("{arg_refs:?}")));
        }
        crate::asyncrt::sleep(CLONE_POLL_INTERVAL).await;
    };
    let stderr_tail = stderr_task.await.unwrap_or_default();
    if !status.success() {
        return Err(GitError::Subprocess {
            command: format!("{arg_refs:?}"),
            status: status.to_string(),
            stderr: String::from_utf8_lossy(&stderr_tail).into_owned(),
        });
    }
    Ok(())
}

fn map_clone_error(error: &GitError, host: &str) -> ArtifactsError {
    // Classify without echoing git's stderr: it carries the remote's
    // banners, URLs, and timing details, which would give the Worker a
    // port-scan oracle. Only the class and the preflight-approved host reach
    // the host log, never the URL or its query string.
    let lower = error.to_string().to_ascii_lowercase();
    let (kind, classified) = if lower.contains("remote branch") && lower.contains("not found") {
        (
            "branch",
            ArtifactsError::branch_not_found(
                "the requested branch does not exist in the source repository",
            ),
        )
    } else if lower.contains("authentication failed")
        || lower.contains("could not read username")
        || lower.contains("terminal prompts disabled")
    {
        (
            "auth",
            ArtifactsError::new(
                "REMOTE_AUTH_REQUIRED",
                10106,
                "the remote repository requires authentication",
            ),
        )
    } else if lower.contains("repository not found") {
        (
            "missing",
            ArtifactsError::not_found("the remote repository does not exist"),
        )
    } else if lower.contains("could not resolve host")
        || lower.contains("failed to connect")
        || lower.contains("connection timed out")
        || lower.contains("network is unreachable")
        || matches!(error, GitError::Timeout(_))
    {
        (
            "unreachable",
            ArtifactsError::upstream("the remote repository cannot be reached"),
        )
    } else {
        (
            "invalid",
            ArtifactsError::invalid_url("the source does not point to a valid Git repository"),
        )
    };
    tracing::warn!(host = %host, kind = kind, "artifacts: import clone failed");
    classified
}

fn map_wal(error: WalError) -> ArtifactsError {
    match error {
        WalError::Store(git::StoreError::NotFound { .. }) => {
            ArtifactsError::not_found(error.to_string())
        }
        WalError::Git(GitError::InvalidInput(_)) => {
            ArtifactsError::invalid_input(error.to_string())
        }
        other => ArtifactsError::internal(other.to_string()),
    }
}

fn map_git(error: GitError) -> ArtifactsError {
    match error {
        GitError::InvalidInput(message) => ArtifactsError::invalid_input(message),
        GitError::MissingObject { oid } => {
            ArtifactsError::not_found(format!("missing object {oid}"))
        }
        other => ArtifactsError::internal(other.to_string()),
    }
}

/// Map a bundle-upload import failure to the host-facing error. An empty
/// bundle is a bad request; a ref that moved or would not fast-forward
/// under a concurrent push is the same conflict as pushing into a
/// non-empty repository (the pre-check already 409s that case, this covers
/// the race).
fn map_bundle_import_error(error: git::import::ImportError) -> ArtifactsError {
    use git::import::ImportError::*;
    match error {
        EmptySource => ArtifactsError::invalid_input("bundle has no refs to import"),
        NotFastForward { refname, .. } | TargetMoved { refname, .. } => {
            ArtifactsError::already_exists(format!(
                "repository already has commits at {refname:?}; import-bundle only fills a new or empty repository"
            ))
        }
        other => ArtifactsError::internal(format!("bundle import failed: {other}")),
    }
}

fn path_arg(path: &std::path::Path) -> Result<String, ArtifactsError> {
    path.to_str()
        .map(str::to_string)
        .ok_or_else(|| ArtifactsError::invalid_input("path is not UTF-8"))
}

fn validate_oid(hash: &str) -> Result<String, ArtifactsError> {
    let valid = hash.len() == 40
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if !valid {
        return Err(ArtifactsError::invalid_input(format!(
            "invalid object id {hash:?}"
        )));
    }
    Ok(hash.to_string())
}

fn validate_ref_arg(reference: &str) -> Result<(), ArtifactsError> {
    if reference.is_empty()
        || reference.starts_with('-')
        || reference.contains('\0')
        || reference.contains('\n')
        || reference.contains('\r')
    {
        return Err(ArtifactsError::invalid_input(format!(
            "invalid ref {reference:?}"
        )));
    }
    Ok(())
}

fn validate_relative_path(path: &str) -> Result<(), ArtifactsError> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains('\0')
        || path.contains('\\')
    {
        return Err(ArtifactsError::invalid_input(format!(
            "invalid repository path {path:?}"
        )));
    }
    for component in path.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(ArtifactsError::invalid_input(format!(
                "invalid repository path {path:?}"
            )));
        }
    }
    Ok(())
}

/// Initialize an empty WAL repository and persist a non-default branch as its
/// symbolic HEAD before the first push. `init_repo` only creates a manifest;
/// a fresh node otherwise rehydrates HEAD from the WAL's global default.
async fn initialize_repo_wal(
    wal: &Wal<RefsCodec>,
    slug: &str,
    default_branch: &str,
) -> Result<(), ArtifactsError> {
    wal.init_repo(slug).await.map_err(map_wal)?;
    let Some((mut manifest, version)) = wal.load_manifest(slug).await.map_err(map_wal)? else {
        return Err(ArtifactsError::internal(
            "repository manifest disappeared during initialization",
        ));
    };
    if default_branch != "main" {
        let bare = wal.mirror_path(slug);
        set_symbolic_head(&bare, default_branch)
            .await
            .map_err(map_git)?;
        manifest.head = Some(format!("refs/heads/{default_branch}"));
        wal.write_manifest(slug, &manifest, git::PutMode::Update(version))
            .await
            .map_err(map_wal)?;
    }
    Ok(())
}

async fn bare_has_refs(bare: &std::path::Path) -> Result<bool, ArtifactsError> {
    let git_dir = format!("--git-dir={}", bare.display());
    let out = run_git(&[&git_dir, "for-each-ref", "--count=1"], &[], QUICK_TIMEOUT)
        .await
        .map_err(map_git)?;
    Ok(!out.trim().is_empty())
}

/// First branch in a bare repository, short name, if it has any refs.
async fn first_bare_branch(bare: &std::path::Path) -> Option<String> {
    let git_dir = format!("--git-dir={}", bare.display());
    let output = run_git(
        &[
            &git_dir,
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/",
        ],
        &[],
        QUICK_TIMEOUT,
    )
    .await
    .ok()?;
    let branch = output.lines().next()?.trim();
    (!branch.is_empty()).then(|| branch.to_string())
}

async fn set_symbolic_head(bare: &std::path::Path, branch: &str) -> Result<(), GitError> {
    let git_dir = format!("--git-dir={}", bare.display());
    run_git(
        &[
            &git_dir,
            "symbolic-ref",
            "HEAD",
            &format!("refs/heads/{branch}"),
        ],
        &[],
        QUICK_TIMEOUT,
    )
    .await
    .map(|_| ())
}

async fn clone_head_branch(bare: &std::path::Path) -> Option<String> {
    let git_dir = format!("--git-dir={}", bare.display());
    let output = run_git(
        &[&git_dir, "symbolic-ref", "--short", "HEAD"],
        &[],
        QUICK_TIMEOUT,
    )
    .await
    .ok()?;
    let branch = output.trim();
    (!branch.is_empty()).then(|| branch.to_string())
}

fn is_missing_rev(error: &GitError) -> bool {
    matches!(
        error,
        GitError::Subprocess { status, stderr, .. }
            if status == "exit status: 1" && stderr.trim().is_empty()
    )
}

fn is_missing_object(error: &GitError) -> bool {
    matches!(
        error,
        GitError::Subprocess { status, stderr, .. }
            if status == "exit status: 128"
                && (stderr.contains("could not get object info")
                    || stderr.contains("Not a valid object name"))
    )
}

async fn resolve_spec(
    bare: &std::path::Path,
    spec: &str,
) -> Result<Option<String>, ArtifactsError> {
    if spec.is_empty() || spec.starts_with('-') {
        return Ok(None);
    }
    let git_dir = format!("--git-dir={}", bare.display());
    match run_git(
        &[&git_dir, "rev-parse", "--verify", "--quiet", spec],
        &[],
        QUICK_TIMEOUT,
    )
    .await
    {
        Ok(out) => {
            let value = out.trim();
            Ok((!value.is_empty()).then(|| value.to_string()))
        }
        Err(error) if is_missing_rev(&error) => Ok(None),
        Err(error) => Err(map_git(error)),
    }
}

async fn object_type(bare: &std::path::Path, oid: &str) -> Result<Option<String>, ArtifactsError> {
    let git_dir = format!("--git-dir={}", bare.display());
    match run_git(&[&git_dir, "cat-file", "-t", oid], &[], QUICK_TIMEOUT).await {
        Ok(out) => Ok(Some(out.trim().to_string())),
        Err(error) if is_missing_object(&error) => Ok(None),
        Err(error) => Err(map_git(error)),
    }
}

async fn read_commit_metadata(
    bare: &std::path::Path,
    hash: &str,
) -> Result<Option<CommitMetadata>, ArtifactsError> {
    if object_type(bare, hash).await?.as_deref() != Some("commit") {
        return Ok(None);
    }
    let git_dir = format!("--git-dir={}", bare.display());
    let raw = run_git_raw(&[&git_dir, "cat-file", "commit", hash], &[], QUICK_TIMEOUT)
        .await
        .map_err(map_git)?;
    let text = String::from_utf8_lossy(&raw);
    let (headers, message) = text.split_once("\n\n").unwrap_or((&text, ""));
    let message = message.strip_suffix('\n').unwrap_or(message).to_string();
    let mut tree_hash = String::new();
    let mut parents = Vec::new();
    let mut author_line = None;
    let mut committer_line = None;
    for line in headers.lines() {
        if let Some(value) = line.strip_prefix("tree ") {
            tree_hash = value.trim().to_string();
        } else if let Some(value) = line.strip_prefix("parent ") {
            parents.push(value.trim().to_string());
        } else if let Some(value) = line.strip_prefix("author ") {
            author_line = Some(value.to_string());
        } else if let Some(value) = line.strip_prefix("committer ") {
            committer_line = Some(value.to_string());
        }
    }
    let (author, authored_at) = parse_identity(&author_line.unwrap_or_default());
    let (committer, committed_at) = parse_identity(&committer_line.unwrap_or_default());
    Ok(Some(CommitMetadata {
        hash: hash.to_string(),
        tree_hash,
        message,
        author,
        committer,
        parents,
        authored_at,
        committed_at,
    }))
}

fn parse_identity(line: &str) -> (Identity, i64) {
    let Some(open) = line.rfind(" <") else {
        return (
            Identity {
                name: line.to_string(),
                email: String::new(),
            },
            0,
        );
    };
    let name = line[..open].to_string();
    let rest = &line[open + 2..];
    let Some(close) = rest.find('>') else {
        return (
            Identity {
                name,
                email: String::new(),
            },
            0,
        );
    };
    let email = rest[..close].to_string();
    let timestamp = rest[close + 1..]
        .split_whitespace()
        .next()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or_default();
    (Identity { name, email }, timestamp)
}

async fn list_tree_entries(
    bare: &std::path::Path,
    tree: &str,
) -> Result<Vec<TreePathEntry>, ArtifactsError> {
    let git_dir = format!("--git-dir={}", bare.display());
    let raw = run_git_raw(&[&git_dir, "ls-tree", "-z", "-l", tree], &[], QUICK_TIMEOUT)
        .await
        .map_err(map_git)?;
    let mut entries = Vec::new();
    for record in raw.split(|byte| *byte == 0) {
        if record.is_empty() {
            continue;
        }
        let record = String::from_utf8_lossy(record);
        let Some((info, name)) = record.split_once('\t') else {
            continue;
        };
        let mut parts = info.split_whitespace();
        let Some(mode) = parts.next() else {
            continue;
        };
        let Some(kind) = parts.next() else {
            continue;
        };
        let Some(hash) = parts.next() else {
            continue;
        };
        let size = parts.next().and_then(|value| value.parse::<u64>().ok());
        let kind = match mode {
            "40000" | "040000" => "tree",
            "120000" => "symlink",
            "160000" => "gitlink",
            "100755" => "exec",
            _ => {
                if kind == "tree" {
                    "tree"
                } else {
                    "blob"
                }
            }
        };
        entries.push(TreePathEntry {
            name: name.to_string(),
            path: name.to_string(),
            mode: mode.to_string(),
            hash: hash.to_string(),
            kind: kind.to_string(),
            size: if kind == "tree" || kind == "gitlink" {
                None
            } else {
                size
            },
        });
    }
    Ok(entries)
}

struct TreeWalker<'a> {
    bare: &'a std::path::Path,
    recursive: bool,
    max_depth: usize,
    skip: usize,
    limit: usize,
    seen: usize,
    has_more: bool,
    truncated_by_depth: bool,
}

impl TreeWalker<'_> {
    async fn collect(
        &mut self,
        tree: &str,
        prefix: &str,
        depth: usize,
        out: &mut Vec<TreePathEntry>,
    ) -> Result<(), ArtifactsError> {
        let entries = list_tree_entries(self.bare, tree).await?;
        for mut entry in entries {
            if self.has_more {
                break;
            }
            let relative = if prefix.is_empty() {
                entry.name.clone()
            } else {
                format!("{prefix}/{}", entry.name)
            };
            entry.path = relative.clone();
            let is_tree = entry.kind == "tree";
            self.seen += 1;
            if self.seen > self.skip {
                if out.len() >= self.limit {
                    self.has_more = true;
                    break;
                }
                out.push(entry.clone());
            }
            if self.recursive && is_tree {
                if depth < self.max_depth {
                    Box::pin(self.collect(&entry.hash, &relative, depth + 1, out)).await?;
                } else {
                    self.truncated_by_depth = true;
                }
            }
        }
        Ok(())
    }
}

fn parse_tree_options(value: &Value) -> Result<TreeOptions, ArtifactsError> {
    let reference = value
        .get("ref")
        .and_then(Value::as_str)
        .unwrap_or("HEAD")
        .to_string();
    validate_ref_arg(&reference)?;
    let path = value
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim_matches('/')
        .to_string();
    if !path.is_empty() {
        validate_relative_path(&path)?;
    }
    let recursive = value
        .get("recursive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let limit = value
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(MAX_TREE_LIMIT);
    if limit == 0 || limit > MAX_TREE_LIMIT {
        return Err(ArtifactsError::invalid_input(format!(
            "readTree limit must be between 1 and {MAX_TREE_LIMIT}"
        )));
    }
    let max_depth = value
        .get("maxDepth")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(MAX_TREE_DEPTH);
    if max_depth == 0 || max_depth > MAX_TREE_DEPTH {
        return Err(ArtifactsError::invalid_input(format!(
            "readTree maxDepth must be between 1 and {MAX_TREE_DEPTH}"
        )));
    }
    let cursor = value
        .get("cursor")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(TreeOptions {
        reference,
        path,
        recursive,
        limit,
        max_depth,
        cursor,
    })
}

fn encode_offset(offset: usize) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("offset:{offset}"))
}

/// A listRefs cursor is bound to its prefix: the same opaque token with a
/// different prefix filter is an invalid request, not a page from another
/// listing.
fn encode_refs_cursor(prefix: Option<&str>, offset: usize) -> String {
    let payload = json!({
        "prefix": prefix.unwrap_or(""),
        "offset": offset,
    });
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload.to_string())
}

fn decode_refs_cursor(
    cursor: Option<&str>,
    expected_prefix: Option<&str>,
) -> Result<usize, ArtifactsError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| ArtifactsError::invalid_input("invalid listRefs cursor"))?;
    let value: Value = serde_json::from_slice(&decoded)
        .map_err(|_| ArtifactsError::invalid_input("invalid listRefs cursor"))?;
    let prefix = value
        .get("prefix")
        .and_then(Value::as_str)
        .ok_or_else(|| ArtifactsError::invalid_input("invalid listRefs cursor"))?;
    if prefix != expected_prefix.unwrap_or("") {
        return Err(ArtifactsError::invalid_input(
            "listRefs cursor does not match the prefix",
        ));
    }
    value
        .get("offset")
        .and_then(Value::as_u64)
        .and_then(|offset| usize::try_from(offset).ok())
        .ok_or_else(|| ArtifactsError::invalid_input("invalid listRefs cursor"))
}

fn decode_offset(cursor: Option<&str>) -> Result<usize, ArtifactsError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| ArtifactsError::invalid_input("invalid cursor"))?;
    let decoded =
        String::from_utf8(decoded).map_err(|_| ArtifactsError::invalid_input("invalid cursor"))?;
    decoded
        .strip_prefix("offset:")
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or_else(|| ArtifactsError::invalid_input("invalid cursor"))
}

#[derive(Serialize, Deserialize)]
struct TreeCursor {
    tree: String,
    offset: usize,
    recursive: bool,
    #[serde(rename = "maxDepth")]
    max_depth: usize,
    path: String,
}

fn encode_tree_cursor(
    tree: &str,
    offset: usize,
    recursive: bool,
    max_depth: usize,
    path: &str,
) -> String {
    let payload = TreeCursor {
        tree: tree.to_string(),
        offset,
        recursive,
        max_depth,
        path: path.to_string(),
    };
    let encoded = serde_json::to_vec(&payload).expect("tree cursor serialization is infallible");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(encoded)
}

fn decode_tree_cursor(cursor: &str) -> Result<TreeCursor, ArtifactsError> {
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| ArtifactsError::invalid_input("invalid tree cursor"))?;
    let mut cursor: TreeCursor = serde_json::from_slice(&decoded)
        .map_err(|_| ArtifactsError::invalid_input("invalid tree cursor"))?;
    cursor.tree = validate_oid(&cursor.tree)?;
    if cursor.max_depth == 0 || cursor.max_depth > MAX_TREE_DEPTH {
        return Err(ArtifactsError::invalid_input("invalid tree cursor"));
    }
    if !cursor.path.is_empty() {
        validate_relative_path(&cursor.path)?;
    }
    Ok(cursor)
}

fn guess_mime(path: &str) -> &'static str {
    let extension = path
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase());
    match extension.as_deref() {
        Some(
            "md" | "txt" | "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" | "json" | "yaml" | "yml"
            | "toml" | "xml" | "svg" | "css" | "html" | "htm" | "csv" | "sql" | "sh",
        ) => "text/plain;charset=utf-8",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::disallowed_methods)]
    use super::*;

    #[test]
    fn path_and_ref_validation_reject_escape_forms() {
        assert!(validate_relative_path("src/index.ts").is_ok());
        assert!(validate_relative_path("../secret").is_err());
        assert!(validate_relative_path("/abs").is_err());
        assert!(validate_ref_arg("main").is_ok());
        assert!(validate_ref_arg("--upload-pack").is_err());
        assert!(validate_oid("abc").is_err());
        assert!(validate_oid(&"a".repeat(40)).is_ok());
    }

    #[test]
    fn a_parse_identity_handles_git_headers() {
        let (identity, timestamp) = parse_identity("Ryuz <ryuz@example.com> 1700000000 +0000");
        assert_eq!(identity.name, "Ryuz");
        assert_eq!(identity.email, "ryuz@example.com");
        assert_eq!(timestamp, 1_700_000_000);
    }

    async fn git_in(dir: &std::path::Path, args: &[&str]) -> std::process::Output {
        tokio::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .await
            .expect("run git")
    }

    async fn git_ok(dir: &std::path::Path, args: &[&str]) {
        let output = git_in(dir, args).await;
        assert!(
            output.status.success(),
            "git {args:?} failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_repository_refuses_reads_delete_and_create_until_ready() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let service = ArtifactsService::new(
            crate::bucket::Bucket::for_test(),
            temp.path().join("artifacts"),
            "http://127.0.0.1".to_string(),
        );
        let (record, _) = create_token_record("write", Some(60)).expect("token");
        let now = now_iso();
        let pending = RepoMeta {
            id: super::super::meta::new_repo_id(),
            name: "demo".into(),
            description: None,
            default_branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            last_push_at: None,
            source: None,
            read_only: false,
            status: REPO_STATUS_CREATING.to_string(),
            pending_since: Some(now_unix()),
            deleting: false,
            deleting_at: None,
            deleting_token: None,
            tokens: vec![record],
        };
        service
            .meta
            .write_new("default", &pending)
            .await
            .expect("write pending repo");
        assert!(service
            .meta
            .touch_pending("default", "demo", &pending.id)
            .await
            .expect("touch pending"));

        let error = service
            .call("default", "get", &json!({"name": "demo"}))
            .await
            .expect_err("pending repo must not be readable");
        assert_eq!(error.code, "CREATE_IN_PROGRESS");
        let list = service
            .call("default", "list", &json!({}))
            .await
            .expect("list");
        assert_eq!(list["repos"][0]["status"], "importing");
        assert_eq!(
            service
                .call("default", "delete", &json!({"name": "demo"}))
                .await
                .expect("delete pending"),
            false
        );

        // A delete tombstone keeps the name reserved until metadata removal,
        // so a concurrent create cannot reuse the WAL slug during purge.
        let claim = service
            .meta
            .claim_delete("default", "demo", Some(&pending.id))
            .await
            .expect("claim pending cleanup")
            .expect("cleanup claim");
        assert!(service
            .meta
            .release_delete_claim("default", "demo", &claim)
            .await
            .expect("release failed purge claim"));
        assert!(!service
            .meta
            .finish_delete("default", "demo", &claim)
            .await
            .expect("released claim cannot finish delete"));
        let claim = service
            .meta
            .claim_delete("default", "demo", None)
            .await
            .expect("reclaim released delete")
            .expect("released delete is immediately retryable");
        let (replacement_record, _) = create_token_record("write", Some(60)).expect("token");
        let mut replacement = pending.clone();
        replacement.id = super::super::meta::new_repo_id();
        replacement.tokens = vec![replacement_record];
        replacement.status = REPO_STATUS_FORKING.to_string();
        let error = service
            .meta
            .write_new("default", &replacement)
            .await
            .expect_err("deleting repo must keep its name reserved");
        assert_eq!(error.code, "ALREADY_EXISTS");
        assert!(service
            .meta
            .finish_delete("default", "demo", &claim)
            .await
            .expect("finish delete"));
        service
            .meta
            .write_new("default", &pending)
            .await
            .expect("recreate after tombstone removal");
        service
            .meta
            .mark_ready("default", "demo", &pending.id)
            .await
            .expect("mark ready");
        assert!(!service
            .meta
            .touch_pending("default", "demo", &pending.id)
            .await
            .expect("ready repo stops heartbeat"));
        let got = service
            .call("default", "get", &json!({"name": "demo"}))
            .await
            .expect("ready repo");
        assert_eq!(got["name"], "demo");
        let long_namespace = "a".repeat(63);
        let error = service
            .call(&long_namespace, "create", &json!({"name": "b".repeat(65)}))
            .await
            .expect_err("overlong slug must be refused before metadata");
        assert_eq!(error.code, "INVALID_INPUT");
        let bad_scope = service
            .call(
                "default",
                "create_token",
                &json!({"name": "demo", "scope": 7, "ttl": 60}),
            )
            .await
            .expect_err("non-string token scope must be rejected");
        assert_eq!(bad_scope.code, "INVALID_INPUT");
        assert_eq!(
            service
                .call("default", "delete", &json!({"name": "demo"}))
                .await
                .expect("delete ready"),
            true
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shallow_import_and_missing_git_diagnostics() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        git_ok(&source, &["init", "-b", "main"]).await;
        std::fs::write(source.join("first.txt"), "one\n").unwrap();
        git_ok(&source, &["add", "first.txt"]).await;
        git_ok(
            &source,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-m",
                "first",
            ],
        )
        .await;
        std::fs::write(source.join("second.txt"), "two\n").unwrap();
        git_ok(&source, &["add", "second.txt"]).await;
        git_ok(
            &source,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-m",
                "second",
            ],
        )
        .await;

        let shallow = temp.path().join("shallow.git");
        let source_url = format!("file://{}", source.display());
        git_ok(
            temp.path(),
            &[
                "clone",
                "--bare",
                "--depth=1",
                &source_url,
                shallow.to_str().unwrap(),
            ],
        )
        .await;
        let service = ArtifactsService::new(
            crate::bucket::Bucket::for_test(),
            temp.path().join("artifacts"),
            "http://127.0.0.1".to_string(),
        );
        let imported = service
            .finish_copied_repo(
                "default",
                CopiedRepoSpec {
                    name: "shallow".to_string(),
                    description: None,
                    read_only: false,
                    default_branch: "main".to_string(),
                    source: None,
                    bare: shallow.clone(),
                    pending_status: REPO_STATUS_IMPORTING,
                    failure: ("IMPORT_FAILED", 10301),
                },
            )
            .await
            .expect("shallow WAL import");
        assert_eq!(imported["name"], "shallow");
        let log = service
            .call(
                "default",
                "log",
                &json!({"name": "shallow", "opts": {"ref": "main"}}),
            )
            .await
            .expect("shallow log");
        assert_eq!(log.as_array().unwrap().len(), 1);

        let missing_repo = temp.path().join("missing.git");
        assert!(resolve_spec(&missing_repo, "HEAD").await.is_err());
        assert!(object_type(&missing_repo, &"0".repeat(40)).await.is_err());
        assert!(resolve_spec(&shallow, "missing-ref")
            .await
            .expect("missing ref")
            .is_none());
        assert!(object_type(&shallow, &"0".repeat(40))
            .await
            .expect("missing object")
            .is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn binding_lifecycle_and_git_smart_http_round_trip() {
        // `git` publishes push bundles through `PutBody::File`, which
        // reads through the injected whole-node filesystem and therefore
        // needs the process execution domain installed.
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let bucket = crate::bucket::Bucket::for_test();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("addr");
        let service = ArtifactsService::new(
            bucket,
            temp.path().join("artifacts"),
            format!("http://{addr}"),
        );
        let router = axum::Router::new().nest_service("/git", service.router());
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("serve artifacts");
        });

        let created = service
            .call(
                "default",
                "create",
                &json!({"name": "demo", "opts": {"setDefaultBranch": "main"}}),
            )
            .await
            .expect("create repo");
        let token = created["token"].as_str().expect("token").to_string();
        let remote = created["remote"].as_str().expect("remote").to_string();
        assert_eq!(remote, format!("http://{addr}/git/default/demo.git"));
        assert_eq!(created["defaultBranch"], "main");

        let seed = temp.path().join("seed");
        tokio::fs::create_dir(&seed).await.unwrap();
        git_ok(&seed, &["init", "-b", "main"]).await;
        tokio::fs::write(seed.join("README.md"), "hello artifacts\n")
            .await
            .unwrap();
        tokio::fs::create_dir(seed.join("src")).await.unwrap();
        tokio::fs::write(seed.join("src/app.ts"), "export const x = 1;\n")
            .await
            .unwrap();
        git_ok(&seed, &["add", "."]).await;
        git_ok(
            &seed,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-m",
                "initial commit",
            ],
        )
        .await;
        git_ok(&seed, &["remote", "add", "origin", &remote]).await;
        let auth = format!("http.extraHeader=Authorization: Bearer {token}");
        git_ok(&seed, &["-c", &auth, "push", "-u", "origin", "main"]).await;
        git_ok(&seed, &["branch", "topic"]).await;
        git_ok(&seed, &["-c", &auth, "push", "origin", "topic"]).await;

        let info = service
            .call("default", "info", &json!({"name": "demo"}))
            .await
            .expect("info");
        assert_eq!(info["name"], "demo");
        assert_eq!(info["readOnly"], false);
        assert!(info["lastPushAt"].is_string(), "info: {info}");

        let repos = service
            .call("default", "list", &json!({}))
            .await
            .expect("list");
        assert_eq!(repos["total"], 1);
        assert_eq!(repos["repos"][0]["name"], "demo");
        assert_eq!(repos["repos"][0]["status"], "ready");

        let commits = service
            .call(
                "default",
                "log",
                &json!({"name": "demo", "opts": {"ref": "main", "limit": 10}}),
            )
            .await
            .expect("log");
        let commits = commits.as_array().expect("commit list");
        assert_eq!(commits.len(), 1);
        let commit_hash = commits[0]["hash"].as_str().unwrap().to_string();
        assert_eq!(commits[0]["message"], "initial commit");

        let commit = service
            .call(
                "default",
                "read_commit",
                &json!({"name": "demo", "hash": commit_hash}),
            )
            .await
            .expect("read commit");
        assert_eq!(commit["message"], "initial commit");

        let tree = service
            .call(
                "default",
                "read_tree",
                &json!({"name": "demo", "opts": {"ref": "main", "recursive": true}}),
            )
            .await
            .expect("read tree");
        assert_eq!(tree["truncated"], false);
        let entries = tree["entries"].as_array().expect("entries");
        let readme = entries
            .iter()
            .find(|entry| entry["path"] == "README.md")
            .expect("README.md entry");
        assert_eq!(readme["type"], "blob");
        let app = entries
            .iter()
            .find(|entry| entry["path"] == "src/app.ts")
            .expect("src/app.ts entry");
        assert_eq!(app["type"], "blob");

        let first_page = service
            .call(
                "default",
                "read_tree",
                &json!({"name": "demo", "opts": {"ref": "main", "limit": 1}}),
            )
            .await
            .expect("first tree page");
        assert_eq!(first_page["truncated"], true);
        assert_eq!(first_page["entries"].as_array().unwrap().len(), 1);
        let cursor = first_page["cursor"].as_str().expect("tree cursor");
        let second_page = service
            .call(
                "default",
                "read_tree",
                &json!({
                    "name": "demo",
                    "opts": {"ref": "main", "limit": 1, "cursor": cursor}
                }),
            )
            .await
            .expect("second tree page");
        assert_eq!(second_page["entries"][0]["path"], "src");
        assert_eq!(second_page["cursor"], serde_json::Value::Null);
        assert_eq!(second_page["truncated"], false);

        let file = service
            .call(
                "default",
                "read_file",
                &json!({"name": "demo", "ref": "main", "path": "README.md"}),
            )
            .await
            .expect("read file");
        assert_eq!(file["mime"], "text/plain;charset=utf-8");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(file["base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(bytes, b"hello artifacts\n");

        let blob_hash = readme["hash"].as_str().unwrap();
        let blob = service
            .call(
                "default",
                "read_blob",
                &json!({"name": "demo", "hash": blob_hash}),
            )
            .await
            .expect("read blob");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(blob["base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(bytes, b"hello artifacts\n");

        let refs = service
            .call(
                "default",
                "list_refs",
                &json!({"name": "demo", "opts": {"prefix": "refs/heads/"}}),
            )
            .await
            .expect("list refs");
        assert_eq!(refs["head"]["target"], "refs/heads/main");
        assert_eq!(refs["head"]["hash"], commit_hash);
        assert_eq!(refs["refs"][0]["shortName"], "main");

        // Clone with a read token succeeds; pushing with it is refused.
        let read_token = service
            .call(
                "default",
                "create_token",
                &json!({"name": "demo", "scope": "read", "ttl": 3600}),
            )
            .await
            .expect("create read token");
        let read_plain = read_token["plaintext"].as_str().unwrap().to_string();
        let clone_dir = temp.path().join("clone");
        let read_auth = format!("http.extraHeader=Authorization: Bearer {read_plain}");
        git_ok(
            temp.path(),
            &[
                "-c",
                &read_auth,
                "clone",
                &remote,
                clone_dir.to_str().unwrap(),
            ],
        )
        .await;
        assert_eq!(
            tokio::fs::read(clone_dir.join("README.md")).await.unwrap(),
            b"hello artifacts\n"
        );
        git_ok(
            &clone_dir,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "--allow-empty",
                "-m",
                "read token must not push",
            ],
        )
        .await;
        let push = git_in(&clone_dir, &["-c", &read_auth, "push", "origin", "main"]).await;
        assert!(
            !push.status.success(),
            "read token push unexpectedly succeeded"
        );

        let revoked = service
            .call(
                "default",
                "revoke_token",
                &json!({"name": "demo", "tokenOrId": read_plain}),
            )
            .await
            .expect("revoke");
        assert_eq!(revoked, true);
        let tokens = service
            .call("default", "list_tokens", &json!({"name": "demo"}))
            .await
            .expect("list tokens");
        assert_eq!(tokens["total"], 2);
        assert!(tokens["tokens"]
            .as_array()
            .unwrap()
            .iter()
            .any(|token| token["state"] == "revoked"));
        let clone_after_revoke = temp.path().join("clone-after-revoke");
        let clone = git_in(
            temp.path(),
            &[
                "-c",
                &read_auth,
                "clone",
                &remote,
                clone_after_revoke.to_str().unwrap(),
            ],
        )
        .await;
        assert!(!clone.status.success(), "revoked token clone succeeded");

        // Fork inherits the committed content under a new remote.
        let fork = service
            .call(
                "default",
                "fork",
                &json!({"name": "demo", "target": "forked", "opts": {"defaultBranchOnly": true}}),
            )
            .await
            .expect("fork");
        assert_eq!(fork["name"], "forked");
        let fork_log = service
            .call(
                "default",
                "log",
                &json!({"name": "forked", "opts": {"ref": "main"}}),
            )
            .await
            .expect("fork log");
        assert_eq!(fork_log.as_array().unwrap().len(), 1);
        let fork_refs = service
            .call(
                "default",
                "list_refs",
                &json!({"name": "forked", "opts": {"prefix": "refs/heads/"}}),
            )
            .await
            .expect("fork refs");
        let fork_names: Vec<&str> = fork_refs["refs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["name"].as_str().unwrap())
            .collect();
        assert_eq!(fork_names, vec!["refs/heads/main"]);
        let fork_all = service
            .call(
                "default",
                "fork",
                &json!({"name": "demo", "target": "forked-all", "opts": {"defaultBranchOnly": false}}),
            )
            .await
            .expect("fork all branches");
        assert_eq!(fork_all["name"], "forked-all");
        let fork_all_refs = service
            .call(
                "default",
                "list_refs",
                &json!({"name": "forked-all", "opts": {"prefix": "refs/heads/"}}),
            )
            .await
            .expect("fork all refs");
        let fork_all_names: Vec<&str> = fork_all_refs["refs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["name"].as_str().unwrap())
            .collect();
        assert_eq!(fork_all_names, vec!["refs/heads/main", "refs/heads/topic"]);

        // A custom default branch is persisted in the empty manifest and
        // survives the first push. Forking an empty repository keeps it.
        let custom = service
            .call(
                "default",
                "create",
                &json!({"name": "custom-default", "opts": {"setDefaultBranch": "trunk"}}),
            )
            .await
            .expect("custom default repo");
        assert_eq!(custom["defaultBranch"], "trunk");
        let empty_fork = service
            .call(
                "default",
                "fork",
                &json!({"name": "custom-default", "target": "custom-copy"}),
            )
            .await
            .expect("fork empty repo");
        assert_eq!(empty_fork["defaultBranch"], "trunk");
        let custom_token = custom["token"].as_str().unwrap();
        let custom_remote = custom["remote"].as_str().unwrap();
        let custom_work = temp.path().join("custom-work");
        std::fs::create_dir(&custom_work).unwrap();
        git_ok(&custom_work, &["init", "-b", "trunk"]).await;
        std::fs::write(custom_work.join("trunk.txt"), "trunk\n").unwrap();
        git_ok(&custom_work, &["add", "trunk.txt"]).await;
        git_ok(
            &custom_work,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-m",
                "trunk commit",
            ],
        )
        .await;
        git_ok(&custom_work, &["remote", "add", "origin", custom_remote]).await;
        let custom_auth = format!("http.extraHeader=Authorization: Bearer {custom_token}");
        git_ok(
            &custom_work,
            &["-c", &custom_auth, "push", "origin", "trunk"],
        )
        .await;
        let custom_refs = service
            .call(
                "default",
                "list_refs",
                &json!({"name": "custom-default", "opts": {"prefix": "refs/heads/"}}),
            )
            .await
            .expect("custom refs");
        assert_eq!(custom_refs["head"]["target"], "refs/heads/trunk");
        assert_eq!(custom_refs["refs"][0]["shortName"], "trunk");
        assert_eq!(
            service
                .call("default", "delete", &json!({"name": "custom-default"}))
                .await
                .expect("delete custom"),
            true
        );
        assert_eq!(
            service
                .call("default", "delete", &json!({"name": "custom-copy"}))
                .await
                .expect("delete custom copy"),
            true
        );
        assert_eq!(
            service
                .call("default", "delete", &json!({"name": "forked"}))
                .await
                .expect("delete forked"),
            true
        );
        assert_eq!(
            service
                .call("default", "delete", &json!({"name": "forked-all"}))
                .await
                .expect("delete forked-all"),
            true
        );

        let deleted = service
            .call("default", "delete", &json!({"name": "demo"}))
            .await
            .expect("delete");
        assert_eq!(deleted, true);
        let missing = service
            .call("default", "info", &json!({"name": "demo"}))
            .await
            .expect_err("deleted repo must be missing");
        assert_eq!(missing.code, "NOT_FOUND");

        for (url, code) in [
            ("http://github.com/example/repo.git", "INVALID_INPUT"),
            ("https://127.0.0.1/example/repo.git", "INVALID_URL"),
            ("https://10.0.0.1/example/repo.git", "INVALID_URL"),
            ("https://169.254.169.254/latest/meta-data", "INVALID_URL"),
            (
                "https://user:secret@github.com/example/repo.git",
                "REMOTE_AUTH_REQUIRED",
            ),
        ] {
            let error = service
                .call(
                    "default",
                    "import",
                    &json!({"source": {"url": url}, "target": {"name": "imported"}}),
                )
                .await
                .expect_err("invalid import source must be refused");
            assert_eq!(error.code, code, "url {url}");
        }

        server.abort();
    }

    #[test]
    fn import_url_validation_refuses_parser_differentials() {
        // WHATWG parsing and curl disagree on these; each would pass the
        // public-host preflight under one parser and dial an internal host
        // under the other.
        for raw in [
            "https://good.example\\@127.0.0.1:9/x",
            "https://example.com\\@127.0.0.1:9/x",
            "https://example.com/repo with space.git",
            "https://example.com/repo\twith-tab.git",
            "https://example.com/repo\nwith-newline.git",
            "https://example.com/repo\x7f.git",
            "https://example.com/\x01.git",
        ] {
            assert!(
                validate_import_url(raw).is_err(),
                "differential raw URL must be refused: {raw:?}"
            );
        }
        let parsed = validate_import_url("https://github.com/example/repo.git").expect("valid URL");
        assert_eq!(parsed.as_str(), "https://github.com/example/repo.git");
        // The normalized serialization (lowercased host, default port and
        // dot-segments resolved) is what git must dial.
        let parsed =
            validate_import_url("HTTPS://GitHub.COM:443/a/../b").expect("normalizable URL");
        assert_eq!(parsed.as_str(), "https://github.com/b");
        assert!(validate_import_url("http://github.com/example/repo.git").is_err());
        assert!(validate_import_url("https://user:secret@github.com/e/r.git").is_err());
    }

    #[test]
    fn clone_args_pin_dns_permanently_and_use_normalized_url() {
        let addresses: Vec<std::net::IpAddr> = vec!["93.184.216.34".parse().expect("test address")];
        let args = build_clone_args(
            "https://example.com/a/../b",
            "Example.COM",
            443,
            Some(&addresses),
            Some("main"),
            10,
            "/tmp/x.git",
        );
        let pin = args
            .iter()
            .find(|arg| arg.starts_with("http.curloptResolve=") && arg.len() > 20)
            .expect("pin entry");
        assert_eq!(pin, "http.curloptResolve=example.com:443:93.184.216.34");
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("http.curloptResolve=+")),
            "pin must not use the expiring `+` prefix: {args:?}"
        );
        assert!(
            args.iter().any(|arg| arg == "http.curloptResolve="),
            "inherited resolve entries must be cleared first: {args:?}"
        );
        // The argv carries the normalized URL, never a raw differential.
        assert!(args.iter().any(|arg| arg == "https://example.com/a/../b"));
        let position = args.iter().position(|arg| arg == "--").expect("separator");
        assert_eq!(args[position + 1], "https://example.com/a/../b");

        let unpinned = build_clone_args(
            "https://example.com/b",
            "example.com",
            443,
            None,
            None,
            0,
            "/tmp/x.git",
        );
        assert!(
            !unpinned.join(" ").contains("curloptResolve"),
            "literal-IP hosts need no pin: {unpinned:?}"
        );
    }

    #[test]
    fn git_version_parses_stock_output() {
        assert_eq!(parse_git_version("git version 2.56.1"), Some((2, 56)));
        assert_eq!(parse_git_version("git version 2.37.0\n"), Some((2, 37)));
        assert_eq!(parse_git_version("git version 1.9"), Some((1, 9)));
        assert_eq!(parse_git_version("garbage"), None);
        assert_eq!(parse_git_version("git version x"), None);
    }

    fn bearer_headers(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {token}").parse().expect("bearer"),
        );
        headers
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hook_probes_get_identical_401_for_missing_and_existing_repos() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let service = ArtifactsService::new(
            crate::bucket::Bucket::for_test(),
            temp.path().join("artifacts"),
            "http://127.0.0.1".to_string(),
        );
        let created = service
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("create");
        let token = created["token"].as_str().expect("token").to_string();
        let hook_id = created["id"].as_str().expect("id").to_string();

        // Missing, malformed, not-ready, and unauthenticated probes are
        // indistinguishable: 401 with the Basic challenge, never 404 or 500.
        for (repo, headers) in [
            ("default/no-such-repo".to_string(), HeaderMap::new()),
            ("noslash".to_string(), HeaderMap::new()),
            ("default/demo".to_string(), HeaderMap::new()),
            ("default/demo".to_string(), bearer_headers("art_v2_x_wrong")),
        ] {
            let error = service
                .git
                .hooks
                .authorize_request(&repo, Access::View, &headers)
                .await
                .expect_err("probe must be refused");
            assert_eq!(error.status, StatusCode::UNAUTHORIZED, "repo {repo}");
        }
        // A valid token on the existing repo's rewritten id slug still passes.
        service
            .git
            .hooks
            .authorize_request(
                &format!("default/{hook_id}"),
                Access::View,
                &bearer_headers(&token),
            )
            .await
            .expect("valid token");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_then_recreate_gets_a_fresh_wal_prefix() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let bucket = crate::bucket::Bucket::for_test();
        let first = ArtifactsService::new(
            bucket.clone(),
            temp.path().join("node-a"),
            "http://127.0.0.1".to_string(),
        );
        let created = first
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("create");
        let id_a = created["id"].as_str().expect("id").to_string();
        let token_a = created["token"].as_str().expect("token").to_string();
        let bare_a = first.bare("default", "demo").await.expect("bare");
        assert!(bare_a.exists(), "first incarnation mirror exists");

        // The hook authorizes the rewritten id slug. A bare name
        // reaching the hooks is refused: names are rewritten to ids
        // before routing, so only id slugs are valid hook input.
        first
            .git
            .hooks
            .authorize_request(
                &format!("default/{id_a}"),
                Access::View,
                &bearer_headers(&token_a),
            )
            .await
            .expect("id slug authorizes");
        let error = first
            .git
            .hooks
            .authorize_request("default/demo", Access::View, &bearer_headers(&token_a))
            .await
            .expect_err("bare name slug must not authorize at the hook layer");
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            first
                .meta
                .resolve_id("default", &id_a)
                .await
                .expect("pointer"),
            Some("demo".to_string())
        );

        assert_eq!(
            first
                .call("default", "delete", &json!({"name": "demo"}))
                .await
                .expect("delete"),
            true
        );
        assert!(
            first
                .meta
                .resolve_id("default", &id_a)
                .await
                .expect("pointer read")
                .is_none(),
            "delete removes the id pointer"
        );
        assert!(
            first
                .wal()
                .read_manifest(&format!("default/{id_a}"))
                .await
                .expect("manifest read")
                .is_none(),
            "delete purges the old WAL prefix"
        );
        // The old id slug no longer authorizes even with the old token.
        let error = first
            .git
            .hooks
            .authorize_request(
                &format!("default/{id_a}"),
                Access::View,
                &bearer_headers(&token_a),
            )
            .await
            .expect_err("old incarnation must not authorize");
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);

        // A second node sharing the bucket recreates the name: new id, new
        // WAL prefix, new mirror path. The old mirror is never consulted.
        let second = ArtifactsService::new(
            bucket,
            temp.path().join("node-b"),
            "http://127.0.0.1".to_string(),
        );
        let recreated = second
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("recreate");
        let id_b = recreated["id"].as_str().expect("id").to_string();
        assert_ne!(id_a, id_b, "recreate mints a new incarnation id");
        let bare_b = second.bare("default", "demo").await.expect("bare");
        assert_ne!(bare_a, bare_b, "recreate uses a fresh mirror path");
        assert!(!bare_a.exists(), "old mirror stays purged");
        // Even the first node now syncs the new incarnation, not its old mirror.
        let bare_a_now = first.bare("default", "demo").await.expect("bare");
        assert_ne!(bare_a_now, bare_a);
        assert!(bare_a_now.to_string_lossy().contains(&id_b));
        // The old prefix holds no manifest a stale node could serve.
        assert!(second
            .wal()
            .read_manifest(&format!("default/{id_a}"))
            .await
            .expect("manifest read")
            .is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hook_rejects_id_mismatch_and_stale_pointer() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let bucket = crate::bucket::Bucket::for_test();
        let service = ArtifactsService::new(
            bucket,
            temp.path().join("artifacts"),
            "http://127.0.0.1".to_string(),
        );
        let created = service
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("create");
        let id = created["id"].as_str().expect("id").to_string();
        let token = created["token"].as_str().expect("token").to_string();

        // A valid token on a well-formed but unknown id slug is refused.
        let mut other_id = id.clone();
        let last = other_id.pop().expect("id");
        other_id.push(if last == 'a' { 'b' } else { 'a' });
        assert_ne!(other_id, id);
        let error = service
            .git
            .hooks
            .authorize_request(
                &format!("default/{other_id}"),
                Access::View,
                &bearer_headers(&token),
            )
            .await
            .expect_err("wrong id must not authorize");
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);

        // A stale pointer (id -> name) whose record now carries a different
        // id — the delete+recreate shape — must not authorize the old slug.
        service
            .call("default", "delete", &json!({"name": "demo"}))
            .await
            .expect("delete");
        let recreated = service
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("recreate");
        let new_token = recreated["token"].as_str().expect("token").to_string();
        assert_ne!(recreated["id"].as_str().expect("id"), id);
        // Re-point the old id at the name to simulate a stale pointer left
        // by a crashed delete, then confirm the old slug still refuses.
        service
            .meta
            .write_id_pointer("default", "demo", &id)
            .await
            .expect("stale pointer");
        let error = service
            .git
            .hooks
            .authorize_request(
                &format!("default/{id}"),
                Access::View,
                &bearer_headers(&new_token),
            )
            .await
            .expect_err("stale id slug must not authorize");
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);
        // The current incarnation's id slug still authorizes.
        service
            .git
            .hooks
            .authorize_request(
                &format!("default/{}", recreated["id"].as_str().expect("id")),
                Access::View,
                &bearer_headers(&new_token),
            )
            .await
            .expect("current id slug authorizes");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rewrite_skips_unauthenticated_requests() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let service = ArtifactsService::new(
            crate::bucket::Bucket::for_test(),
            temp.path().join("artifacts"),
            "http://127.0.0.1".to_string(),
        );
        service
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("create");
        // No Authorization header: the URI is left untouched so the hooks
        // refuse it before any bucket read.
        let router = service.router();
        use tower::ServiceExt as _;
        let request = axum::http::Request::builder()
            .uri("/default/demo.git/info/refs?service=git-upload-pack")
            .body(axum::body::Body::empty())
            .expect("request");
        let response = router.oneshot(request).await.expect("oneshot");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn list_ignores_keys_that_are_not_direct_repo_records() {
        let _ = crate::asyncrt::shared_test_runtime();
        let temp = tempfile::tempdir().expect("tempdir");
        let bucket = crate::bucket::Bucket::for_test();
        let service = ArtifactsService::new(
            bucket.clone(),
            temp.path().join("artifacts"),
            "http://127.0.0.1".to_string(),
        );
        service
            .call("default", "create", &json!({"name": "demo"}))
            .await
            .expect("create");
        // Stray nested keys under the metadata prefix (or a foreign WAL root
        // sharing the prefix) must not fail the whole listing.
        bucket
            .put(
                "artifacts/meta/default/repos/nested/deep.json",
                b"{}".to_vec(),
            )
            .await
            .expect("plant nested key");
        bucket
            .put("artifacts/meta/other/repos/demo.json", b"{}".to_vec())
            .await
            .expect("plant foreign key");
        let repos = service.meta.list("default").await.expect("list");
        assert_eq!(repos.len(), 1);
        assert_eq!(repos[0].name, "demo");
    }

    #[test]
    fn bundle_import_errors_map_to_host_statuses() {
        use git::import::ImportError;
        let empty = map_bundle_import_error(ImportError::EmptySource);
        assert_eq!(empty.code, "INVALID_INPUT");
        for error in [
            ImportError::NotFastForward {
                refname: "refs/heads/main".to_string(),
                old: "a".to_string(),
                new: "b".to_string(),
            },
            ImportError::TargetMoved {
                refname: "refs/heads/main".to_string(),
                expected: "a".to_string(),
                actual: "b".to_string(),
            },
        ] {
            let mapped = map_bundle_import_error(error);
            assert_eq!(mapped.code, "ALREADY_EXISTS");
            assert_eq!(
                super::super::host::error_status(&mapped),
                axum::http::StatusCode::CONFLICT
            );
        }
    }
}
