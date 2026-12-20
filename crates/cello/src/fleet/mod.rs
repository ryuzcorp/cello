// Modified by Ryuz Corp (Cello): staged activation; the serving bucket constructor; cello versions listing (upstream #181).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified by Ryuz Corp (Cello): deploy --sourcemap writes the bundle's external map.

// Fleet CLI and peer-diagnostic work executes outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]
// Diagnose used to split by verdict rather than by kind, so a redirect kept
// the passes and lost the failures. Every check now goes through `Output`.

//! Production bucket deployment adapters reused by the clean-sheet host.

pub mod control_plane;
pub mod dead_node_gc;
pub mod peer_auth;
pub mod peer_failure;
pub mod peer_probe;

use crate::bucket::{Bucket, StorageProbeVerdict};
use crate::deploy;
use crate::generation::ServingIdentity;
use crate::js::{ModuleSource, WorkerConfigOptions};
use crate::ownership_store::NodeLeaseWire;
use crate::protocol::{DeployPointer, Manifest, ModuleKind, Rollout};
use anyhow::{bail, Context};
use std::borrow::Cow;

use crate::cli_output::Format;
use crate::cli_output::Output;
use crate::cli_output::Record;
use crate::note;

/// What a deployment produced.
///
/// Deploy is a narrative, so its progress belongs on stderr — but the
/// version is the datum a release script reads back, so it stays a row on
/// stdout rather than a line to grep out of the prose.
pub(crate) struct Deployed {
    worker: String,
    version: String,
    location: String,
    dry_run: bool,
    staged: bool,
    oidc: Option<OidcIdentity>,
}

impl Record for Deployed {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "worker": self.worker,
            "version": self.version,
            "location": self.location,
            "dry_run": self.dry_run,
            "staged": self.staged,
            "oidc": self
                .oidc
                .as_ref()
                .map(OidcIdentity::json)
                .unwrap_or(serde_json::Value::Null),
        })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(if self.dry_run {
            format!(
                "Current Version ID: {} (dry run; nothing written)",
                self.version
            )
        } else if self.staged {
            format!(
                "Staged Version ID: {} (not serving; `cello activate {}={}` to serve it)",
                self.version, self.worker, self.version
            )
        } else {
            format!("Current Version ID: {}", self.version)
        })
    }
}

/// What an activation named: the primary and every component.
pub(crate) struct Activated {
    primary: String,
    version: String,
    prefix: String,
    components: Vec<(String, String)>,
    unchanged: bool,
}

impl Record for Activated {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "primary": self.primary,
            "version": self.version,
            "prefix": self.prefix,
            "components": self
                .components
                .iter()
                .map(|(script, version)| serde_json::json!({
                    "script": script,
                    "version": version,
                }))
                .collect::<Vec<_>>(),
            "unchanged": self.unchanged,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        let mut components: Vec<String> = self
            .components
            .iter()
            .map(|(script, version)| format!("{script}={version}"))
            .collect();
        components.sort();
        Cow::Owned(format!(
            "Activated generation: {} (primary {}; {})",
            components.join(" "),
            self.primary,
            if self.unchanged {
                "already serving"
            } else {
                "adopted at the next pointer poll"
            }
        ))
    }
}

/// One listed deployment version: the script and version a rollback or a
/// prune names, and whether the fleet-wide pointer serves it now.
pub(crate) struct Versioned {
    script: String,
    version: String,
    current: bool,
}

impl Record for Versioned {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "script": self.script,
            "version": self.version,
            "current": self.current,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(if self.current {
            format!("{} {} (current)", self.script, self.version)
        } else {
            format!("{} {}", self.script, self.version)
        })
    }
}

/// One secret name on the active deployment. Names only: a listing can
/// never carry a value.
pub(crate) struct SecretName {
    name: String,
}

impl Record for SecretName {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({ "name": self.name })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.name)
    }
}

/// What a `cello secret put|delete` activated.
pub(crate) struct SecretChanged {
    script: String,
    name: String,
    version: String,
    action: deploy::SecretAction,
}

impl Record for SecretChanged {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "script": self.script,
            "name": self.name,
            "version": self.version,
            "action": self.action.name(),
        })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(match self.action {
            deploy::SecretAction::Put => {
                format!(
                    "Set secret {} in {}={}",
                    self.name, self.script, self.version
                )
            }
            deploy::SecretAction::Delete => {
                format!(
                    "Deleted secret {} from {}={}",
                    self.name, self.script, self.version
                )
            }
        })
    }
}

/// What one fleet node is actually serving, from its lease — never the
/// pointer. A node behind the pointer is stale; a node whose lease predates
/// the `serving` field is unknown, not current.
pub(crate) struct NodeServing {
    pub node: String,
    /// False once the lease expired: the node is gone, whatever it last served.
    pub live: bool,
    /// The identity the node adopted. `None` on records older releases
    /// wrote, which read as unknown rather than as the pointer's version.
    pub serving: Option<ServingIdentity>,
    /// Whether the served identity differs from the fleet-wide pointer.
    /// `None` when there is nothing to compare against: a legacy lease, an
    /// expired lease, or a bucket with no pointer.
    pub stale: Option<bool>,
}

impl NodeServing {
    fn summary(&self) -> Option<String> {
        let serving = self.serving.as_ref()?;
        let script = serving.script_name.as_deref().unwrap_or("?");
        let mut summary = format!("{script}@{}", serving.version);
        if let Some(components) = serving.components.as_ref().filter(|map| !map.is_empty()) {
            summary.push_str(&format!(" (+{} more)", components.len()));
        }
        Some(summary)
    }
}

impl Record for NodeServing {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "node": self.node,
            "live": self.live,
            "serving": self.serving,
            "stale": self.stale,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        if !self.live {
            return Cow::Owned(match self.summary() {
                Some(summary) => format!("{} expired (last served {summary})", self.node),
                None => format!("{} expired", self.node),
            });
        }
        match (self.summary(), self.stale) {
            (None, _) => Cow::Owned(format!(
                "{} unknown (lease predates serving reports)",
                self.node
            )),
            (Some(summary), Some(false)) => {
                Cow::Owned(format!("{} {summary} (current)", self.node))
            }
            (Some(summary), Some(true)) => Cow::Owned(format!("{} {summary} (stale)", self.node)),
            (Some(summary), None) => Cow::Owned(format!("{} {summary} (no pointer)", self.node)),
        }
    }
}

/// What a discard removed.
pub(crate) struct Discarded {
    removed: Vec<(String, String)>,
    objects: usize,
}

impl Record for Discarded {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "removed": self
                .removed
                .iter()
                .map(|(script, version)| serde_json::json!({
                    "script": script,
                    "version": version,
                }))
                .collect::<Vec<_>>(),
            "objects": self.objects,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        let mut removed: Vec<String> = self
            .removed
            .iter()
            .map(|(script, version)| format!("{script}={version}"))
            .collect();
        removed.sort();
        Cow::Owned(format!(
            "Discarded {} ({} object{})",
            removed.join(" "),
            self.objects,
            if self.objects == 1 { "" } else { "s" }
        ))
    }
}

/// One diagnostic verdict.
///
/// Every check is a row, whatever its verdict. The old shape sent `ok` and
/// `skip` to stdout and `fail` to stderr, so `cello diagnose > report.txt`
/// saved the passes and lost the failures. The exit code still carries the
/// summary, so a redirect and `$?` together say everything.
pub struct Check {
    verdict: &'static str,
    subject: String,
    detail: String,
}

impl Check {
    fn new(verdict: &'static str, subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            verdict,
            subject: subject.into(),
            detail: detail.into(),
        }
    }

    pub fn ok(subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new("ok", subject, detail)
    }

    pub fn fail(subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new("fail", subject, detail)
    }

    pub fn skip(subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new("skip", subject, detail)
    }
}

impl Record for Check {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "verdict": self.verdict,
            "check": self.subject,
            "detail": self.detail,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        // The long-standing shape: `ok bucket ...`, `fail peer X: ...`.
        Cow::Owned(if self.detail.is_empty() {
            format!("{} {}", self.verdict, self.subject)
        } else {
            format!("{} {}: {}", self.verdict, self.subject, self.detail)
        })
    }
}
use std::time::Duration;
use tracing::info;

pub fn bucket_client(bucket: &str, endpoint: Option<&str>, region: &str) -> anyhow::Result<Bucket> {
    bucket_client_with_credentials(bucket, endpoint, region, None)
}

/// Build the authority-heartbeat client on its own HTTP connection pool.
///
/// Node lease traffic must not queue behind ordinary ownership, deployment,
/// or replica requests. Every `Bucket::open` builds its own transport, so a
/// dedicated instance keeps the safety lane isolated, and the `cello-lease`
/// app tag labels it in black-box storage traces.
pub fn lease_bucket_client_with_credentials(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
) -> anyhow::Result<Bucket> {
    open(bucket, endpoint, region, managed, Some("cello-lease"))
}

pub fn bucket_client_with_credentials(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
) -> anyhow::Result<Bucket> {
    open(bucket, endpoint, region, managed, None)
}

/// The serving node's bucket: [`bucket_client_with_credentials`] plus the
/// deployment read client when `CELLO_DEPLOY_AWS_*` is set (patch 0052).
///
/// Only the long-running node calls this. The operator commands — `cello
/// deploy`, `activate`, `discard`, and the rest — open through
/// [`bucket_client`] and keep the publishing credential, so an operator
/// environment that carries both credentials still publishes with `AWS_*`.
///
/// A control-plane node, managed storage or BYO bucket alike, writes the
/// deployment pointer and the bundles itself, so a read-only deployment
/// credential would leave those writes refused: the trio is a startup error
/// there.
pub fn serving_bucket_client_with_credentials(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    control_plane: bool,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
) -> anyhow::Result<Bucket> {
    let credentials = crate::env_vars::deploy_credentials()?;
    serving_bucket_client(
        bucket,
        endpoint,
        region,
        control_plane,
        managed,
        credentials,
    )
}

/// [`serving_bucket_client_with_credentials`] over an already-parsed
/// credential, so the refusal rule is testable without the process
/// environment.
fn serving_bucket_client(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    control_plane: bool,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
    credentials: Option<(String, String, Option<String>)>,
) -> anyhow::Result<Bucket> {
    let client = open(bucket, endpoint, region, managed, None)?;
    if control_plane || managed.is_some() {
        anyhow::ensure!(
            credentials.is_none(),
            "CELLO_DEPLOY_AWS_* is not supported on a control-plane node: its deploy \
             agent publishes deploy/ and deploy-blobs/ through this node's bucket \
             (managed storage or BYO alike), and a read-only deployment credential \
             would refuse those writes"
        );
        return Ok(client);
    }
    client.with_deploy_read_credentials(endpoint, region, None, credentials)
}

fn open(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
    app: Option<&str>,
) -> anyhow::Result<Bucket> {
    let credentials = managed.map(|managed| crate::bucket::StaticCredentials {
        access_key_id: managed.access_key_id.clone(),
        secret_access_key: managed.secret_access_key.clone(),
        session_token: managed.session_token.clone(),
    });
    Bucket::open(bucket, endpoint, region, credentials, app)
}

pub async fn validate_bucket(bucket: &Bucket) -> anyhow::Result<()> {
    bucket.validate().await.with_context(|| {
        format!(
            "bucket unavailable or inaccessible: {}://{}",
            bucket.scheme(),
            bucket.name
        )
    })
}

/// Validate storage issued by the Managed Control Plane and preserve the
/// operator-visible failure vocabulary. Newly issued provider credentials can
/// take a moment to propagate, so only the final rejection is authoritative.
pub async fn validate_managed_bucket(bucket: &Bucket) -> anyhow::Result<()> {
    const RETRIES: u32 = 5;
    for attempt in 1..=RETRIES {
        match validate_managed_bucket_once(bucket, attempt == RETRIES).await {
            Ok(()) => return Ok(()),
            Err(error) if attempt == RETRIES => return Err(error),
            Err(_) => {
                info!(
                    bucket = %bucket.name,
                    attempt,
                    "storage credential not accepted yet; retrying"
                );
                tokio::time::sleep(Duration::from_millis(500 * u64::from(attempt))).await;
            }
        }
    }
    unreachable!("loop returns on the final attempt")
}

async fn validate_managed_bucket_once(bucket: &Bucket, report: bool) -> anyhow::Result<()> {
    match bucket.validate().await {
        Ok(()) => Ok(()),
        Err(error) if crate::bucket::is_unauthorized(&error) => {
            if report {
                crate::control_plane::report_managed_runtime_state(
                    crate::control_plane::ManagedRuntimeState::CredentialRevoked,
                );
                bail!(
                    "managed storage credential was rejected or revoked for {}://{}",
                    bucket.scheme(),
                    bucket.name
                );
            }
            bail!(
                "managed storage credential was not accepted yet for {}://{}",
                bucket.scheme(),
                bucket.name
            );
        }
        Err(error) => {
            if report {
                crate::control_plane::report_managed_runtime_state(
                    crate::control_plane::ManagedRuntimeState::BucketUnavailable,
                );
            }
            Err(error).with_context(|| {
                format!(
                    "bucket unavailable or inaccessible: {}://{}",
                    bucket.scheme(),
                    bucket.name
                )
            })
        }
    }
}

/// Test the one bucket capability a fleet cannot run without.
///
/// A list proves the bucket answers a request. It does not prove the
/// store keeps the conditional write, and some stores accept the
/// precondition header and then ignore it. A fleet on such a store loses
/// a cell to two owners, or dies in a self-fence loop, minutes after an
/// operator read `ok bucket`. So diagnose provokes the rejections a
/// conforming store must produce.
///
/// The probe writes and deletes one small object, which a read-only
/// credential cannot do; `--read-only` skips it for that operator.
async fn probe_storage(out: &mut Output, bucket: &Bucket, read_only: bool) -> anyhow::Result<()> {
    if read_only {
        out.row(&Check::skip("bucket write probe", "--read-only"))?;
        return Ok(());
    }
    match bucket.probe_cas().await {
        Ok(()) => {
            out.row(&Check::ok(
                "bucket conditional write",
                "create, reject-create, update, reject-stale",
            ))?;
            Ok(())
        }
        Err(error) => {
            let detail = if crate::bucket::is_unauthorized(&error) {
                "the credential cannot write to the bucket, and a Cello node requires write \
                 access; pass --read-only to diagnose with a read-only credential"
                    .to_string()
            } else {
                format!("{error:#}")
            };
            out.row(&Check::fail("bucket conditional write", detail))?;
            bail!("bucket failed the storage conformance probe")
        }
    }
}

/// Test the required conditional writes and ranged reads before a node serves,
/// and refuse to start when the store proves it cannot support cello.
///
/// The two probe outcomes get different answers on purpose. A violation
/// is a property of the store: it never clears. A node that serves anyway can
/// share a cell with another owner or fail when it reads stored cell data.
/// Refusing to start reports the permanent problem before either failure.
///
/// An ambiguous error is not that. `put_cas` runs with transport retries off,
/// so a slow or dropped connection answers `Err`. The complete probe retries
/// with a fresh key twice, then preserves the existing warn-and-serve result.
///
/// `managed` reports the refusal to the Managed Control Plane, the way
/// [`validate_managed_bucket`] reports its own failures. Without it an
/// enrolled installation that refuses to serve leaves only local stderr
/// behind, so the operator who most needs the reason cannot read it.
pub async fn probe_storage_before_serving(bucket: &Bucket, managed: bool) -> anyhow::Result<()> {
    const ATTEMPTS: usize = 3;
    for attempt in 1..=ATTEMPTS {
        match bucket.probe_startup_storage_steps().await {
            Ok(StorageProbeVerdict::Conformant) => return Ok(()),
            Ok(StorageProbeVerdict::Violation(reason)) => {
                if managed {
                    crate::control_plane::report_managed_runtime_state(
                        crate::control_plane::ManagedRuntimeState::StorageContractViolated,
                    );
                }
                bail!(
                    "the bucket does not keep the storage contract, so cello cannot serve cells \
                     safely on it: {reason}. Use a store that supports the required operations"
                )
            }
            Err(error) if attempt < ATTEMPTS => {
                tracing::warn!(
                    attempt,
                    attempts = ATTEMPTS,
                    error = format!("{error:#}"),
                    "could not verify the bucket storage contract; retrying"
                );
            }
            Err(error) => {
                tracing::warn!(
                    attempts = ATTEMPTS,
                    error = format!("{error:#}"),
                    "could not verify the bucket storage contract; starting anyway"
                );
                return Ok(());
            }
        }
    }
    unreachable!("the storage probe loop always returns on its last attempt")
}

pub async fn diagnose(
    bucket: &Bucket,
    peers: Vec<String>,
    unsafe_public_advertise: bool,
    read_only: bool,
    json: bool,
    // Checks the caller already made, printed through this command's one
    // `Output`. The listener binds happen before a bucket is even opened,
    // and printing them from there put three text lines in front of the
    // JSON, which broke `cello diagnose --json | jq` at its first line.
    preamble: Vec<Check>,
) -> anyhow::Result<()> {
    let mut out = Output::new(if json { Format::Json } else { Format::Text });
    for check in &preamble {
        out.row(check)?;
    }
    // Every verdict is flushed before the exit status is decided, so a
    // failing diagnosis still leaves the operator the checks that passed.
    let verdict =
        diagnose_checks(&mut out, bucket, peers, unsafe_public_advertise, read_only).await;
    out.finish()?;
    verdict
}

async fn diagnose_checks(
    out: &mut Output,
    bucket: &Bucket,
    peers: Vec<String>,
    unsafe_public_advertise: bool,
    read_only: bool,
) -> anyhow::Result<()> {
    validate_bucket(bucket).await?;
    out.row(&Check::ok(
        format!("bucket {}://{}", bucket.scheme(), bucket.name),
        "",
    ))?;
    // A store that cannot fence makes every peer result moot, so the
    // storage verdict comes before the fleet walk.
    probe_storage(out, bucket, read_only).await?;

    let enumerated = peers.is_empty();
    let peers = if enumerated {
        let peers = node_lease_ids(bucket).await?;
        out.row(&Check::ok(
            "fleet",
            format!("{} node lease(s) enumerated", peers.len()),
        ))?;
        peers
    } else {
        peers
    };
    if peers.is_empty() {
        return Ok(());
    }
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build peer diagnostic client")?;
    let auth = crate::peer_auth::PeerAuth::new(
        crate::peer_auth::load_existing(bucket).await?,
        "diagnostic",
    )?;
    let mut failures = 0_usize;
    let mut expired = 0_usize;
    for peer in peers {
        let node = match live_node_lease(bucket, &peer).await {
            Ok(Some(node)) => node,
            Ok(None) if enumerated => {
                expired += 1;
                out.row(&Check::skip(format!("peer {peer}"), "lease is expired"))?;
                continue;
            }
            Ok(None) => {
                failures += 1;
                out.row(&Check::fail(
                    format!("peer {peer}"),
                    format!("node {peer} lease is expired"),
                ))?;
                continue;
            }
            Err(error) => {
                failures += 1;
                out.row(&Check::fail(format!("peer {peer}"), format!("{error}")))?;
                continue;
            }
        };
        let advertise = match crate::startup::parse_advertise(&node.addr) {
            Ok(advertise) => advertise,
            Err(error) => {
                failures += 1;
                out.row(&Check::fail(
                    format!("peer {peer}"),
                    format!("malformed advertise address {:?}: {error}", node.addr),
                ))?;
                continue;
            }
        };
        if advertise.is_public_ip() && !unsafe_public_advertise {
            failures += 1;
            out.row(&Check::fail(
                format!("peer {peer}"),
                format!(
                    "unsafe public advertise address {}; use a private overlay or \
                     --unsafe-public-advertise",
                    node.addr
                ),
            ))?;
            continue;
        }
        if let Err(error) = crate::peer_probe::probe(&http, &node, &auth).await {
            failures += 1;
            out.row(&Check::fail(
                format!("peer {peer} at {}", node.addr),
                format!("{error}"),
            ))?;
            continue;
        }
        let load_age_ms = if node.load.sampled_ms == 0 {
            "unknown".to_string()
        } else {
            crate::ownership_store::now_ms()
                .saturating_sub(node.load.sampled_ms)
                .to_string()
        };
        // A 1-byte RSS is the sentinel a platform without /proc leaves behind,
        // not a measurement. Report it the way the load age already reports a
        // missing sample, so no operator reads it as a real number.
        let rss_bytes = if node.load.rss_bytes <= 1 {
            "unknown".to_string()
        } else {
            node.load.rss_bytes.to_string()
        };
        // The shedding decision reads the in-use figure, not the resident set
        // size, so a diagnosis that prints only the latter cannot explain why
        // a node sheds. A node from before this field reports nothing, which
        // is not the same as zero.
        let in_use_bytes = node
            .load
            .in_use_bytes
            .map_or_else(|| "unknown".to_string(), |bytes| bytes.to_string());
        let owned_cells = node
            .load
            .owned_cells
            .map_or_else(|| "unknown".to_string(), |cells| cells.to_string());
        out.row(&Check::ok(
            format!("peer {} at {}", node.node, node.addr),
            format!(
                "(signed direct probe) protocol={} owned_cells={} resident_cells={} \
                 websockets={} rss_bytes={} in_use_bytes={} cpu_percent={:.2} fds={}/{} \
                 pressured={} shed_cells={} restoring={} load_age_ms={}",
                node.peer_protocol,
                owned_cells,
                node.load.resident_cells,
                node.load.host_websockets,
                rss_bytes,
                in_use_bytes,
                node.load.cpu_percent_x100 as f64 / 100.0,
                node.load.open_fds,
                node.load.fd_limit,
                node.load.pressured,
                node.load.shed_cells,
                node.load.restoring,
                load_age_ms,
            ),
        ))?;
    }
    if expired > 0 {
        out.row(&Check::ok(
            "fleet",
            format!("skipped {expired} expired node lease(s)"),
        ))?;
    }
    if failures > 0 {
        bail!("fleet diagnostics failed for {failures} peer(s)");
    }
    Ok(())
}

pub(crate) async fn live_node_lease(
    bucket: &Bucket,
    peer: &str,
) -> anyhow::Result<Option<NodeLeaseWire>> {
    let key = format!("nodes/{peer}.json");
    let node: NodeLeaseWire = serde_json::from_str(&get_string(bucket, &key).await?)
        .with_context(|| format!("decode {}://{}/{key}", bucket.scheme(), bucket.name))?;
    if node.node != peer {
        bail!(
            "node lease {key} identifies unexpected node {:?}",
            node.node
        );
    }
    if node.expires_ms <= crate::ownership_store::now_ms() {
        return Ok(None);
    }
    if node.addr.is_empty() {
        bail!("node {peer} lease has no advertised address");
    }
    Ok(Some(node))
}

pub(crate) async fn node_lease_ids(bucket: &Bucket) -> anyhow::Result<Vec<String>> {
    let mut nodes = Vec::new();
    for object in bucket
        .list("nodes/")
        .await
        .context("enumerate node leases")?
    {
        let Some(node) = object
            .location
            .as_ref()
            .strip_prefix("nodes/")
            .and_then(|key| key.strip_suffix(".json"))
        else {
            continue;
        };
        if !node.is_empty() {
            nodes.push(node.to_string());
        }
    }
    nodes.sort();
    nodes.dedup();
    Ok(nodes)
}

/// Per-node serving state for `cello versions`: every `nodes/<node>.json`
/// lease with the deployment that node actually adopted, judged against the
/// fleet-wide pointer. A node whose lease predates the `serving` field
/// reports `serving: None` (unknown, never the pointer's version); an
/// expired lease reports `live: false` with whatever it last served. One
/// unreadable lease does not hide the fleet: it is skipped with a stderr
/// note. Sorted by node.
pub(crate) async fn list_node_serving(bucket: &Bucket) -> anyhow::Result<Vec<NodeServing>> {
    let pointer = match bucket.get(CURRENT_POINTER_KEY).await? {
        Some((body, _)) => Some(
            serde_json::from_slice::<DeployPointer>(&body)
                .with_context(|| format!("decode {CURRENT_POINTER_KEY}"))?,
        ),
        None => None,
    };
    let target = pointer.as_ref().map(ServingIdentity::of_pointer);
    let mut nodes = Vec::new();
    for node in node_lease_ids(bucket).await? {
        let key = format!("nodes/{node}.json");
        let Some((body, _)) = bucket
            .get(&key)
            .await
            .with_context(|| format!("read {key}"))?
        else {
            continue;
        };
        let lease: NodeLeaseWire = match serde_json::from_slice(&body) {
            Ok(lease) => lease,
            Err(error) => {
                note!("skipping unreadable node lease {key}: {error:#}");
                continue;
            }
        };
        if lease.node != node {
            note!("skipping node lease {key}: names {:?}", lease.node);
            continue;
        }
        let live = lease.expires_ms > crate::ownership_store::now_ms();
        // An expired lease or a legacy one carries nothing to judge: only a
        // live lease with a serving field answers "behind the pointer?".
        // Unknown is not current, and it is not the pointer's version.
        let stale = match (&lease.serving, &target) {
            (Some(serving), Some(target)) if live => Some(serving != target),
            _ => None,
        };
        nodes.push(NodeServing {
            node,
            live,
            serving: lease.serving,
            stale,
        });
    }
    nodes.sort_by(|left, right| left.node.cmp(&right.node));
    Ok(nodes)
}

pub(crate) fn resolve_storage_location(
    bucket: &mut Option<String>,
    endpoint: &mut Option<String>,
    region: Option<&str>,
) -> String {
    let env = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
    };
    if bucket.is_none() {
        *bucket = crate::cli_options::bucket_from_environment();
    }
    if endpoint.is_none() {
        *endpoint = env("S3_ENDPOINT");
    }
    region
        .map(str::to_string)
        .or_else(|| env("AWS_REGION"))
        .or_else(|| env("AWS_DEFAULT_REGION"))
        .unwrap_or_else(|| "us-east-1".to_string())
}

/// The OIDC workload identity of one deployed Worker: the issuer URL a host
/// platform records for trust policies, and the `sub` claim the fleet's
/// tokens carry. `issuer` is set when the deployment declares
/// `oidc_tokens`, `federated_issuer` when it declares
/// `federated_credentials`; each is null when its binding is absent or the
/// deploy environment names no public origin. `None` means the deployment
/// declares no OIDC binding, or a bucketless dry run with no explicit
/// account id — there is nothing stable to report, so nothing is invented.
#[derive(Clone)]
pub(crate) struct OidcIdentity {
    issuer: Option<String>,
    federated_issuer: Option<String>,
    subject: String,
}

impl OidcIdentity {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "issuer": self.issuer,
            "federated_issuer": self.federated_issuer,
            "subject": self.subject,
        })
    }
}

fn oidc_identity(
    built: &deploy::Built,
    store: Option<&Bucket>,
) -> anyhow::Result<Option<OidcIdentity>> {
    let mut uses_oidc_tokens = false;
    let mut uses_federated = false;
    if let Some(bindings) = built
        .manifest
        .raw_metadata
        .get("bindings")
        .and_then(serde_json::Value::as_array)
    {
        for binding in bindings {
            match binding.get("type").and_then(serde_json::Value::as_str) {
                Some("oidc_tokens") => uses_oidc_tokens = true,
                Some("federated_credentials") => uses_federated = true,
                _ => {}
            }
        }
    }
    if !uses_oidc_tokens && !uses_federated {
        return Ok(None);
    }
    let account_id = match store {
        Some(store) => crate::oidc::account_id_for_bucket(store)?,
        None => match crate::oidc::explicit_account_id()? {
            Some(account_id) => account_id,
            None => return Ok(None),
        },
    };
    let subject = format!(
        "worker:{}",
        crate::oidc::worker_id_for(&account_id, &built.script_name)
    );
    let issuer = crate::oidc::deploy_issuer(&account_id)?;
    Ok(Some(OidcIdentity {
        issuer: uses_oidc_tokens.then(|| issuer.clone()).flatten(),
        federated_issuer: uses_federated
            .then(|| issuer.map(|issuer| format!("{issuer}/federated")))
            .flatten(),
        subject,
    }))
}

/// Print the issuer and subject for Workers that declare OIDC bindings,
/// mirroring Cloudflare's deploy output.
fn report_oidc_identity(identity: Option<&OidcIdentity>) {
    let Some(identity) = identity else {
        return;
    };
    note!("OIDC identity for this Worker:");
    match (&identity.issuer, &identity.federated_issuer) {
        (None, None) => note!(
            "  Issuer:  (set CELLO_PUBLIC_URL or CELLO_OIDC_ISSUER so nodes publish the issuer URL)"
        ),
        _ => {
            if let Some(issuer) = &identity.issuer {
                note!("  Issuer (oidc_tokens):            {issuer}");
            }
            if let Some(federated) = &identity.federated_issuer {
                note!("  Issuer (federated_credentials):  {federated}");
            }
        }
    }
    let subject = &identity.subject;
    note!("  Subject: {subject}");
}

pub async fn run_deploy(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(mut options) = deploy::options_from_arguments(arguments)? else {
        deploy::print_help();
        return Ok(());
    };
    let region = resolve_storage_location(
        &mut options.bucket,
        &mut options.endpoint,
        options.region.as_deref(),
    );
    if !options.dry_run && options.bucket.is_none() {
        bail!(
            "cello deploy requires --bucket s3://NAME, gs://NAME or az://CONTAINER \
             (or CELLO_BUCKET)"
        );
    }
    // Both a real deploy and a bounded dry run resolve inherited secrets
    // from the active deployment before building, so their manifests and
    // version ids agree. A bucketless dry run has nothing to read. Keep the
    // pointer snapshot so the real deploy's commit CASes on it: a deploy,
    // put, or delete that lands while this build is running must win instead
    // of having its secret change silently replaced by this stale snapshot.
    let mut deploy_baseline = None;
    let store = match options.bucket.clone() {
        Some(bucket) => {
            let store = bucket_client(&bucket, options.endpoint.as_deref(), &region)?;
            validate_bucket(&store).await?;
            Some(store)
        }
        None => None,
    };
    let snapshot = deploy::snapshot_config(options.config.clone())?;
    if let Some(store) = &store {
        deploy_baseline = Some(
            deploy::prepare_deploy_overrides_from_snapshot(store, &mut options, &snapshot).await?,
        );
    }
    let built = deploy::build_from_snapshot(&options, &snapshot)?;
    built.report();
    let oidc = oidc_identity(&built, store.as_ref())?;
    report_oidc_identity(oidc.as_ref());
    // A local file, before anything reaches the bucket: a bad path fails the
    // deploy without publishing, and dry runs emit the map too.
    deploy::write_sourcemap(&options, &built)?;
    let mut out = Output::new(if options.json {
        Format::Json
    } else {
        Format::Text
    });
    if options.dry_run {
        out.row(&Deployed {
            worker: built.script_name.clone(),
            version: built.version.clone(),
            location: String::new(),
            dry_run: true,
            staged: false,
            oidc: oidc.clone(),
        })?;
        return out.finish();
    }

    let store = store.expect("deployment bucket opened before the build");
    crate::wake_format::ensure_ready(&store).await?;
    let started = std::time::Instant::now();
    if options.no_activate {
        deploy::write_staged(&store, &built).await?;
    } else {
        let baseline = deploy_baseline
            .as_ref()
            .expect("deployment inheritance snapshot read before build");
        deploy::write_with_baseline(&store, &built, baseline).await?;
    }
    let location = format!(
        "{}://{}/{}{}",
        store.scheme(),
        store.name,
        store.prefix,
        built.prefix
    );
    note!(
        "Uploaded {} ({:.2} sec)",
        built.script_name,
        started.elapsed().as_secs_f64()
    );
    note!("  {location}");
    out.row(&Deployed {
        worker: built.script_name.clone(),
        version: built.version.clone(),
        location,
        dry_run: false,
        staged: options.no_activate,
        oidc: oidc.clone(),
    })?;
    if options.no_activate {
        note!(
            "Staged, not serving: `cello activate {}={}` to serve this version.",
            built.script_name,
            built.version
        );
    } else {
        note!("Nodes adopt this version at their next pointer poll, without a restart.");
    }
    out.finish()
}

pub async fn run_activate(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(mut options) = deploy::activate_options_from_arguments(arguments)? else {
        deploy::print_activate_help();
        return Ok(());
    };
    let region = resolve_storage_location(
        &mut options.bucket,
        &mut options.endpoint,
        options.region.as_deref(),
    );
    if options.bucket.is_none() {
        bail!(
            "cello activate requires --bucket s3://NAME, gs://NAME or az://CONTAINER \
             (or CELLO_BUCKET)"
        );
    }
    let bucket = options.bucket.expect("validated activation bucket");
    let store = bucket_client(&bucket, options.endpoint.as_deref(), &region)?;
    validate_bucket(&store).await?;
    let activated = deploy::activate(&store, &options.scripts, options.primary.as_deref()).await?;
    let mut out = Output::new(if options.json {
        Format::Json
    } else {
        Format::Text
    });
    out.row(&Activated {
        primary: activated.primary.clone(),
        version: activated.version.clone(),
        prefix: activated.prefix.clone(),
        components: activated
            .components
            .iter()
            .map(|(script, component)| (script.clone(), component.version.clone()))
            .collect(),
        unchanged: activated.unchanged,
    })?;
    if activated.unchanged {
        note!("This generation is already serving; nothing moved.");
    } else {
        note!("Nodes adopt this generation at their next pointer poll, without a restart.");
    }
    out.finish()
}

pub async fn run_discard(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(mut options) = deploy::discard_options_from_arguments(arguments)? else {
        deploy::print_discard_help();
        return Ok(());
    };
    let region = resolve_storage_location(
        &mut options.bucket,
        &mut options.endpoint,
        options.region.as_deref(),
    );
    if options.bucket.is_none() {
        bail!(
            "cello discard requires --bucket s3://NAME, gs://NAME or az://CONTAINER \
             (or CELLO_BUCKET)"
        );
    }
    let bucket = options.bucket.expect("validated discard bucket");
    let store = bucket_client(&bucket, options.endpoint.as_deref(), &region)?;
    validate_bucket(&store).await?;
    let discarded = deploy::discard(&store, &options.scripts).await?;
    let mut out = Output::new(if options.json {
        Format::Json
    } else {
        Format::Text
    });
    out.row(&Discarded {
        removed: discarded
            .removed
            .iter()
            .map(|reference| (reference.script.clone(), reference.version.clone()))
            .collect(),
        objects: discarded.objects,
    })?;
    out.finish()
}

pub async fn run_versions(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(mut options) = deploy::versions_options_from_arguments(arguments)? else {
        deploy::print_versions_help();
        return Ok(());
    };
    let region = resolve_storage_location(
        &mut options.bucket,
        &mut options.endpoint,
        options.region.as_deref(),
    );
    if options.bucket.is_none() {
        bail!(
            "cello versions requires --bucket s3://NAME, gs://NAME or az://CONTAINER \
             (or CELLO_BUCKET)"
        );
    }
    let bucket = options.bucket.expect("validated versions bucket");
    let store = bucket_client(&bucket, options.endpoint.as_deref(), &region)?;
    validate_bucket(&store).await?;
    let entries = deploy::list_versions(&store, options.script.as_deref()).await?;
    let mut out = Output::new(if options.json {
        Format::Json
    } else {
        Format::Text
    });
    for entry in &entries {
        out.row(&Versioned {
            script: entry.script.clone(),
            version: entry.version.clone(),
            current: entry.current,
        })?;
    }
    if entries.is_empty() {
        note!("No deployed versions.");
    }
    // What each node actually adopted, from its lease — never the pointer.
    // A node behind the pointer shows stale; a node whose lease predates
    // the serving field shows unknown. An orchestrator that only read the
    // pointer could not tell a correct deploy from a stale fleet.
    let nodes = list_node_serving(&store).await?;
    if !nodes.is_empty() {
        out.header("nodes:")?;
        for node in &nodes {
            out.row(node)?;
        }
    }
    out.finish()
}

pub async fn run_secret(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(mut options) = deploy::secret_options_from_arguments(arguments)? else {
        deploy::print_secret_help();
        return Ok(());
    };
    let region = resolve_storage_location(
        &mut options.bucket,
        &mut options.endpoint,
        options.region.as_deref(),
    );
    if options.bucket.is_none() {
        bail!(
            "cello secret requires --bucket s3://NAME, gs://NAME or az://CONTAINER \
             (or CELLO_BUCKET)"
        );
    }
    let bucket = options.bucket.clone().expect("validated secret bucket");
    let store = bucket_client(&bucket, options.endpoint.as_deref(), &region)?;
    validate_bucket(&store).await?;
    let script_name = deploy::secret_target_script(&options)?;
    let mut out = Output::new(if options.json {
        Format::Json
    } else {
        Format::Text
    });
    match options.command {
        deploy::SecretCommand::List => {
            let names = deploy::list_secrets(&store, &script_name).await?;
            if names.is_empty() {
                note!("No secrets.");
            }
            for name in names {
                out.row(&SecretName { name })?;
            }
        }
        deploy::SecretCommand::Delete => {
            let key = options.key.clone().expect("parser requires one KEY");
            let change = deploy::delete_secret(&store, &script_name, &key).await?;
            out.row(&SecretChanged {
                script: change.script,
                name: change.name,
                version: change.version,
                action: change.action,
            })?;
            note!("Nodes adopt this version at their next pointer poll, without a restart.");
        }
        deploy::SecretCommand::Put => {
            use std::io::{IsTerminal as _, Read as _};
            let key = options.key.clone().expect("parser requires one KEY");
            if std::io::stdin().is_terminal() {
                bail!(
                    "cello secret put reads the value from stdin; pipe it, for example \
                     `printf %s \"$VALUE\" | cello secret put {key} ...`"
                );
            }
            let mut value = String::new();
            std::io::stdin()
                .read_to_string(&mut value)
                .context("read secret value from stdin")?;
            // Wrangler trims trailing whitespace from a piped secret value.
            let value = value.trim_end().to_string();
            let change = deploy::put_secret(&store, &script_name, &key, &value).await?;
            out.row(&SecretChanged {
                script: change.script,
                name: change.name,
                version: change.version,
                action: change.action,
            })?;
            note!("Nodes adopt this version at their next pointer poll, without a restart.");
        }
    }
    out.finish()
}

async fn get_string(bucket: &Bucket, key: &str) -> anyhow::Result<String> {
    String::from_utf8(get_bytes(bucket, key).await?.into())
        .context("deployment module is not UTF-8")
}

async fn get_bytes(bucket: &Bucket, key: &str) -> anyhow::Result<bytes::Bytes> {
    let (bytes, _) = bucket.get(key).await?.with_context(|| {
        format!(
            "read {}://{}/{key}: no such key",
            bucket.scheme(),
            bucket.name
        )
    })?;
    Ok(bytes)
}

/// The fleet-wide pointer: the bucket's only application commit point.
pub const CURRENT_POINTER_KEY: &str = "deploy/current.json";

pub async fn load_current_worker(
    bucket: &Bucket,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    load_worker_from_pointer(bucket, CURRENT_POINTER_KEY, node).await
}

/// Block until the fleet-wide pointer exists, so a self-hosted node that
/// starts before its first `cello deploy` idles instead of exiting.
///
/// The boot path reads `deploy/current.json` and treats "no such key" as
/// fatal, so a node started against an empty bucket exits and systemd
/// restarts it in a loop until a deployment appears. The pointer is the
/// authority, so the node waits for it and then serves it, with no
/// operator restart. A bucket or transport error still returns `Err`, so
/// a misconfigured bucket fails the boot rather than waiting forever.
pub async fn wait_for_deployment_pointer(bucket: &Bucket) -> anyhow::Result<()> {
    let mut waited = false;
    loop {
        if bucket.get(CURRENT_POINTER_KEY).await?.is_some() {
            if waited {
                tracing::info!(event = "initial_deployment_found");
            }
            return Ok(());
        }
        if !waited {
            waited = true;
            tracing::info!(
                event = "awaiting_initial_deployment",
                "no deployment yet; run `cello deploy` and the node serves it \
                 without a restart"
            );
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Read the fleet-wide pointer without loading what it names. The watcher
/// compares it with the serving generation before it loads anything.
pub async fn read_current_pointer(bucket: &Bucket) -> anyhow::Result<DeployPointer> {
    serde_json::from_str(&get_string(bucket, CURRENT_POINTER_KEY).await?)
        .with_context(|| format!("decode {CURRENT_POINTER_KEY}"))
}

pub async fn load_named_worker(
    bucket: &Bucket,
    script: &str,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    load_worker_from_pointer(bucket, &format!("deploy/{script}/current.json"), node).await
}

pub async fn load_queue_consumer_attachment(
    bucket: &Bucket,
    queue: &str,
) -> anyhow::Result<Option<crate::protocol::QueueConsumerDeployment>> {
    let key = crate::protocol::queue_consumer_attachment_key(queue)
        .with_context(|| format!("invalid queue name {queue:?} in deployment manifest"))?;
    let Some((body, _)) = bucket.get(&key).await? else {
        return Ok(None);
    };
    let attachment: crate::protocol::QueueConsumerAttachment = serde_json::from_slice(&body)
        .with_context(|| format!("decode queue consumer attachment {key}"))?;
    crate::protocol::validate_queue_consumer_attachment(queue, &attachment)?;
    Ok(attachment.consumer)
}

pub async fn load_queue_consumer_worker(
    bucket: &Bucket,
    queue: &str,
    consumer: &crate::protocol::QueueConsumerDeployment,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    let pointer = DeployPointer {
        script_name: Some(consumer.script_name.clone()),
        version: consumer.version.clone(),
        prefix: consumer.prefix.clone(),
        rollout: Rollout { percent: 100 },
        components: None,
    };
    let pointer_key = format!("deploy/{}/current.json", consumer.script_name);
    let loaded = load_worker_at_pointer(bucket, pointer, &pointer_key, node).await?;
    anyhow::ensure!(
        loaded
            .options
            .queue_consumers
            .iter()
            .any(|config| config.queue == queue),
        "queue {queue:?} attachment resolved deployment {} of script {:?}, which does not consume that queue",
        consumer.version,
        consumer.script_name
    );
    Ok(loaded)
}

async fn load_worker_from_pointer(
    bucket: &Bucket,
    pointer_key: &str,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    let pointer: DeployPointer = serde_json::from_str(&get_string(bucket, pointer_key).await?)
        .with_context(|| format!("decode {pointer_key}"))?;
    load_worker_at_pointer(bucket, pointer, pointer_key, node).await
}

/// Load the exact deployment a pointer names, for a caller that already
/// holds the pointer rather than its key. The generation walk uses this
/// for components pinned by the fleet-wide pointer: the manifest checks
/// below still verify the version and script name, so a corrupt map
/// entry fails the adoption instead of serving the wrong code.
pub async fn load_pinned_worker(
    bucket: &Bucket,
    pointer: &DeployPointer,
    pointer_key: &str,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    load_worker_at_pointer(bucket, pointer.clone(), pointer_key, node).await
}

async fn load_worker_at_pointer(
    bucket: &Bucket,
    pointer: DeployPointer,
    pointer_key: &str,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    let manifest: Manifest = serde_json::from_str(
        &get_string(bucket, &format!("{}/manifest.json", pointer.prefix)).await?,
    )
    .context("decode deployment manifest")?;
    anyhow::ensure!(
        manifest.version == pointer.version,
        "deployment pointer for version {:?} resolved manifest version {:?}",
        pointer.version,
        manifest.version
    );
    if let Some(script_name) = &pointer.script_name {
        anyhow::ensure!(
            manifest.script_name == *script_name,
            "deployment pointer for script {script_name:?} resolved script {:?}",
            manifest.script_name
        );
    }
    crate::protocol::validate_required_features(&manifest.required_features)?;
    crate::protocol::validate_queue_manifest(&manifest)?;
    // The AI binding is backed by a named service; an old managed upload
    // carrying AI metadata without one cannot be served faithfully.
    anyhow::ensure!(
        bindings(&manifest, "ai").all(|binding| binding
            .get("service")
            .and_then(serde_json::Value::as_str)
            .is_some()),
        "AI bindings require a `service` backend"
    );
    let prefix = &pointer.prefix;
    let mut fetched =
        futures_util::future::try_join_all(manifest.modules.iter().map(|module| async move {
            let key = format!("{prefix}/{}", module.name);
            let bytes = get_bytes(bucket, &key).await?;
            module.verify(&bytes)?;
            anyhow::Ok((module, bytes))
        }))
        .await?;
    let src = match manifest.main_module.as_deref() {
        Some(main) => {
            let position = fetched
                .iter()
                .position(|(module, _)| module.name == main)
                .with_context(|| {
                    format!("main module {main:?} is absent from the manifest module list")
                })?;
            let (_, bytes) = fetched.remove(position);
            String::from_utf8(bytes.into()).context("deployment main module is not UTF-8")?
        }
        None if manifest.assets.is_some() => {
            // Ingress is handled by the immutable asset resolver. Keeping a
            // synthetic Worker makes the runtime construction path uniform
            // and is a fail-closed guard if an asset-only request escapes it.
            "export default { fetch() { return new Response('Not found', { status: 404 }); } };"
                .to_string()
        }
        None => bail!("deployment has neither a main module nor assets"),
    };
    let mut modules = Vec::new();
    for (module, bytes) in fetched {
        let entry = match module.kind {
            Some(ModuleKind::Wasm) => (module.name.clone(), ModuleSource::Wasm(bytes)),
            None => (
                format!("./{}", module.name),
                ModuleSource::Text(
                    String::from_utf8(bytes.into()).context("deployment module is not UTF-8")?,
                ),
            ),
        };
        modules.push(entry);
    }
    let do_bindings = bindings(&manifest, "durable_object_namespace")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("class_name")?.as_str()?.to_string(),
            ))
        })
        .collect();
    // (env name, bucket name). The bucket name is the key space the
    // binding owns inside the fleet bucket; see [[r2]].
    let r2_bindings = bindings(&manifest, "r2_bucket")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("bucket_name")?.as_str()?.to_string(),
            ))
        })
        .collect();
    // (env name, stable database identity). A Cloudflare database_id survives
    // Worker renames and lets several Workers share the resource. A cello-only
    // config without one falls back to the database name.
    let d1_bindings = bindings(&manifest, "d1")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding
                    .get("database_id")
                    .or_else(|| binding.get("database_name"))?
                    .as_str()?
                    .to_string(),
            ))
        })
        .collect();
    // (env name, namespace identity). The identity is the config's `id`
    // verbatim: upstream's `kv_namespaces` has no human-readable name field, so
    // there is no second key to fall back to and none is invented.
    let kv_bindings = bindings(&manifest, "kv")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("id")?.as_str()?.to_string(),
            ))
        })
        .collect();
    let queue_bindings = bindings(&manifest, "queue")
        .filter_map(|binding| {
            Some(crate::js::QueueBinding {
                environment: binding.get("name")?.as_str()?.to_string(),
                queue: binding.get("queue")?.as_str()?.to_string(),
                delivery_delay: binding
                    .get("delivery_delay")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|value| u32::try_from(value).ok())
                    .unwrap_or(0),
            })
        })
        .collect();
    let workflow_bindings = bindings(&manifest, "workflow")
        .filter_map(|binding| {
            Some(crate::js::WorkflowBinding {
                environment: binding.get("name")?.as_str()?.to_string(),
                workflow: binding.get("workflow_name")?.as_str()?.to_string(),
                class: binding.get("class_name")?.as_str()?.to_string(),
            })
        })
        .collect();
    let ai_binding = bindings(&manifest, "ai").find_map(|binding| {
        Some((
            binding.get("name")?.as_str()?.to_string(),
            binding.get("service")?.as_str()?.to_string(),
        ))
    });
    let send_email_bindings = bindings(&manifest, "send_email")
        .filter_map(|binding| {
            let string_list = |field: &str| {
                binding
                    .get(field)
                    .and_then(serde_json::Value::as_array)
                    .map(|values| {
                        values
                            .iter()
                            .filter_map(serde_json::Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
            };
            Some(crate::js::SendEmailBinding {
                environment: binding.get("name")?.as_str()?.to_string(),
                service: binding.get("service")?.as_str()?.to_string(),
                destination_address: binding
                    .get("destination_address")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                allowed_destination_addresses: string_list("allowed_destination_addresses"),
                allowed_sender_addresses: string_list("allowed_sender_addresses"),
            })
        })
        .collect();
    let version_metadata = bindings(&manifest, "version_metadata").find_map(|binding| {
        Some(crate::js::VersionMetadataBinding {
            environment: binding.get("name")?.as_str()?.to_string(),
            id: binding.get("id")?.as_str()?.to_string(),
            tag: binding.get("tag")?.as_str()?.to_string(),
            timestamp: binding.get("timestamp")?.as_str()?.to_string(),
        })
    });
    let artifacts_bindings = bindings(&manifest, "artifacts")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("namespace")?.as_str()?.to_string(),
            ))
        })
        .collect();
    let oidc_tokens = bindings(&manifest, "oidc_tokens")
        .map(crate::oidc::config::parse_oidc_token_metadata)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let federated_credentials = bindings(&manifest, "federated_credentials")
        .map(crate::oidc::config::parse_federated_credential_metadata)
        .collect::<anyhow::Result<Vec<_>>>()?;
    // The `worker_loaders` key of the deployed config. Every entry becomes a
    // binding of its own, because each loader caches the Workers it loaded.
    let loader_bindings = bindings(&manifest, "worker_loader")
        .filter_map(|binding| binding.get("name")?.as_str().map(str::to_string))
        .collect();
    let services = service_bindings(&manifest);
    let vars = worker_vars(&manifest);
    // Upgrade safety: manifests stored by older nodes may carry explicit
    // flags Cello cannot honour (they were accepted silently before). Warn
    // and serve with those features inert; new deploys and Worker Loader
    // loads still refuse them loudly.
    let unsupported = crate::unsupported_compat_flags_metadata(&manifest.raw_metadata);
    if !unsupported.is_empty() {
        let names: Vec<&str> = unsupported.iter().map(|(name, _)| *name).collect();
        tracing::warn!(
            script = %manifest.script_name,
            flags = ?names,
            "deployment lists compatibility flags cello cannot honour; serving with those features inert"
        );
    }
    let compat = crate::worker_compat(&manifest.raw_metadata);
    let assets = match &manifest.assets {
        Some(reference) => Some(
            crate::assets::AssetResolver::load(
                bucket,
                &pointer.prefix,
                reference,
                manifest.main_module.is_none(),
                // The resolver can consult this pointer again later: a
                // rolling restart serves new HTML from upgraded nodes while
                // this process still holds the boot index, and the fallback
                // is what keeps the new content-hashed assets servable
                // everywhere (denoland/celld#161).
                Some(crate::assets::FallbackSource {
                    pointer_key: pointer_key.to_string(),
                    boot_prefix: pointer.prefix.clone(),
                }),
            )
            .await?,
        ),
        None => None,
    };
    let asset_binding = assets
        .as_ref()
        .and_then(crate::assets::AssetResolver::binding_name)
        .map(str::to_string);
    let script_name = manifest.script_name.clone();
    let version = manifest.version.clone();
    let prefix = pointer.prefix.clone();
    let crons = manifest.crons.clone();
    let containers = manifest.containers.clone();
    let fence_image = manifest.fence_image.clone();
    let cpu_ms = crate::js::deployment_cpu_limit_ms(&manifest.raw_metadata, &manifest.script_name);
    let subrequests =
        crate::js::deployment_subrequests(&manifest.raw_metadata, &manifest.script_name);
    Ok(LoadedDeployment {
        options: WorkerConfigOptions {
            src,
            script_name: script_name.clone(),
            do_classes: manifest.do_classes,
            bindings: do_bindings,
            r2_bindings,
            d1_bindings,
            kv_bindings,
            artifacts_bindings,
            queue_bindings,
            queue_consumers: manifest.queue_consumers,
            workflow_bindings,
            ai_binding,
            send_email_bindings,
            version_metadata,
            oidc_tokens,
            federated_credentials,
            version: manifest.version.clone(),
            invocation_limits: Some(crate::WorkerInvocationLimits {
                cpu_ms: Some(cpu_ms),
                sub_requests: subrequests,
            }),
            vars,
            node,
            modules,
            compat,
        },
        script_name,
        version,
        prefix,
        asset_binding,
        loader_bindings,
        assets,
        services,
        crons,
        containers,
        fence_image,
        cpu_ms,
    })
}

pub struct LoadedDeployment {
    pub options: WorkerConfigOptions,
    pub script_name: String,
    pub version: String,
    pub prefix: String,
    pub asset_binding: Option<String>,
    /// `env` names of this script's Worker Loaders, from its
    /// `worker_loaders` config. A script reaches no loader that it does not
    /// declare, and each loader keeps a cache of its own loaded Workers.
    pub loader_bindings: Vec<String>,
    pub assets: Option<crate::assets::AssetResolver>,
    pub services: Vec<(String, String, Option<String>)>,
    /// `triggers.crons` from the manifest, driving the reserved cron cell.
    pub crons: Vec<String>,
    /// `containers` from the manifest: the classes whose cells supervise a
    /// container.
    pub containers: Vec<crate::container::ContainerSpec>,
    /// See `Manifest::fence_image`.
    pub fence_image: Option<String>,
    /// The per-invocation CPU limit in milliseconds: wrangler `limits.cpu_ms`
    /// resolved at load, defaulting to workerd's 30 s. Applied to the
    /// script's isolates at generation build; the shared runtime config
    /// keeps none.
    pub cpu_ms: u32,
}

fn bindings<'a>(
    manifest: &'a Manifest,
    kind: &'a str,
) -> impl Iterator<Item = &'a serde_json::Value> {
    manifest
        .raw_metadata
        .get("bindings")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter(move |binding| {
            binding.get("type").and_then(serde_json::Value::as_str) == Some(kind)
        })
}

fn service_bindings(manifest: &Manifest) -> Vec<(String, String, Option<String>)> {
    let mut services: Vec<_> = bindings(manifest, "service")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("service")?.as_str()?.to_string(),
                binding
                    .get("entrypoint")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
            ))
        })
        .collect();
    // An `ai` or `send_email` backend is a service target the runtime must
    // co-host, even though no `env` binding exposes it directly. An empty
    // binding name marks such an internal target for the environment builder.
    for binding in bindings(manifest, "ai").chain(bindings(manifest, "send_email")) {
        if let Some(service) = binding.get("service").and_then(serde_json::Value::as_str) {
            services.push((String::new(), service.to_string(), None));
        }
    }
    services
}

fn worker_vars(manifest: &Manifest) -> Vec<(String, String)> {
    bindings(manifest, "plain_text")
        .chain(bindings(manifest, "secret_text"))
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("text")?.as_str()?.to_string(),
            ))
        })
        .collect()
}

/// A control-plane node publishes deployment artifacts itself, so the
/// read-only deployment credential the serving node may use would refuse
/// its writes. The trio is refused there whether the bucket is managed or
/// BYO; a plain serving node still splits its reads.
#[cfg(test)]
mod serving_credential_tests {
    use super::*;

    const ENDPOINT: Option<&str> = Some("http://127.0.0.1:9");

    fn trio() -> Option<(String, String, Option<String>)> {
        Some(("deploy-key".into(), "deploy-secret".into(), None))
    }

    fn managed() -> crate::control_plane::ManagedStorageConfig {
        crate::control_plane::ManagedStorageConfig {
            bucket: "fleet".to_string(),
            endpoint: "http://127.0.0.1:9".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "managed-key".to_string(),
            secret_access_key: "managed-secret".to_string(),
            session_token: None,
        }
    }

    #[test]
    fn a_control_plane_node_refuses_the_deploy_credential() {
        let managed = managed();
        for (control_plane, storage) in [
            (true, None),
            (true, Some(&managed)),
            (false, Some(&managed)),
        ] {
            let error = serving_bucket_client(
                "s3://fleet",
                ENDPOINT,
                "us-east-1",
                control_plane,
                storage,
                trio(),
            )
            .err()
            .expect("the trio must be refused: the node writes deploy/ itself");
            assert!(
                format!("{error:#}").contains("control-plane node"),
                "the refusal must name the cause: {error:#}"
            );
        }
        // A BYO control-plane node with no trio keeps the publishing client.
        let client = serving_bucket_client("s3://fleet", ENDPOINT, "us-east-1", true, None, None)
            .expect("an unset trio is accepted");
        assert!(client.deploy_read().is_none());
    }

    #[test]
    fn a_serving_node_splits_its_reads() {
        let client =
            serving_bucket_client("s3://fleet", ENDPOINT, "us-east-1", false, None, trio())
                .expect("a serving node accepts the trio");
        assert!(
            client.deploy_read().is_some(),
            "a serving node reads deploy/ with the deployment credential"
        );
        let client = serving_bucket_client("s3://fleet", ENDPOINT, "us-east-1", false, None, None)
            .expect("an unset trio is accepted");
        assert!(
            client.deploy_read().is_none(),
            "an unset trio keeps one credential for everything"
        );
    }
}

#[cfg(test)]
mod node_serving_tests {
    use super::*;
    use crate::ownership_store::NodeLoadWire;

    const V1: &str = "aaaaaaaaaaaaaaaa";
    const V2: &str = "bbbbbbbbbbbbbbbb";

    fn identity(version: &str) -> ServingIdentity {
        ServingIdentity {
            script_name: Some("app".to_string()),
            version: version.to_string(),
            prefix: format!("deploy/app/{version}"),
            components: None,
        }
    }

    fn pointer(version: &str) -> DeployPointer {
        DeployPointer {
            script_name: Some("app".to_string()),
            version: version.to_string(),
            prefix: format!("deploy/app/{version}"),
            rollout: Rollout { percent: 100 },
            components: None,
        }
    }

    fn lease(node: &str, expires_ms: u64, serving: Option<ServingIdentity>) -> NodeLeaseWire {
        NodeLeaseWire {
            node: node.to_string(),
            expires_ms,
            addr: "127.0.0.1:9".to_string(),
            probe_public_key: "probe".to_string(),
            peer_protocol: 1,
            paced_handoff: true,
            generation: "gen1".to_string(),
            serving,
            log: None,
            load: NodeLoadWire::default(),
        }
    }

    async fn seed(bucket: &Bucket) {
        bucket
            .put(
                CURRENT_POINTER_KEY,
                serde_json::to_vec(&pointer(V2)).expect("pointer encodes"),
            )
            .await
            .expect("pointer publishes");
        let live = crate::ownership_store::now_ms() + 3_600_000;
        // A current node, a stale node, a legacy node without the field,
        // and an expired node: the fleet a rolling update leaves behind.
        for (node, expires, serving) in [
            ("node-a", live, Some(identity(V2))),
            ("node-b", live, Some(identity(V1))),
            ("node-c", live, None),
            ("node-d", 1, Some(identity(V1))),
        ] {
            bucket
                .put(
                    &format!("nodes/{node}.json"),
                    serde_json::to_vec(&lease(node, expires, serving)).expect("lease encodes"),
                )
                .await
                .expect("lease publishes");
        }
    }

    /// Fail-before: without per-node serving state an orchestrator reads the
    /// pointer (v2) and concludes the fleet serves v2, while node-b still
    /// serves v1 and node-c reports nothing at all.
    #[tokio::test]
    async fn mixed_leases_report_per_node_serving_against_the_pointer() {
        let bucket = Bucket::for_test();
        seed(&bucket).await;
        let nodes = list_node_serving(&bucket).await.expect("leases list");
        assert_eq!(nodes.len(), 4);
        let state = |node: &str| {
            nodes
                .iter()
                .find(|entry| entry.node == node)
                .unwrap_or_else(|| panic!("{node} listed"))
        };
        let current = state("node-a");
        assert!(current.live);
        assert_eq!(current.serving, Some(identity(V2)));
        assert_eq!(current.stale, Some(false));
        let stale = state("node-b");
        assert!(stale.live);
        // The node's lease names v1: the pointer's v2 is never misreported
        // as node state.
        assert_eq!(
            stale
                .serving
                .as_ref()
                .map(|serving| serving.version.as_str()),
            Some(V1)
        );
        assert_eq!(stale.stale, Some(true));
        let legacy = state("node-c");
        assert!(legacy.live);
        assert_eq!(legacy.serving, None);
        assert_eq!(legacy.stale, None);
        let expired = state("node-d");
        assert!(!expired.live);
        assert_eq!(expired.serving, Some(identity(V1)));
        assert_eq!(expired.stale, None);
    }

    #[test]
    fn node_rows_render_lease_state_never_pointer_state() {
        let stale = NodeServing {
            node: "node-b".to_string(),
            live: true,
            serving: Some(identity(V1)),
            stale: Some(true),
        };
        assert_eq!(stale.text(), format!("node-b app@{V1} (stale)"));
        assert_eq!(
            stale.json(),
            serde_json::json!({
                "node": "node-b",
                "live": true,
                "serving": {
                    "script_name": "app",
                    "version": V1,
                    "prefix": format!("deploy/app/{V1}"),
                },
                "stale": true,
            })
        );
        let legacy = NodeServing {
            node: "node-c".to_string(),
            live: true,
            serving: None,
            stale: None,
        };
        assert_eq!(
            legacy.text(),
            "node-c unknown (lease predates serving reports)"
        );
        assert_eq!(legacy.json()["serving"], serde_json::Value::Null);
        let expired = NodeServing {
            node: "node-d".to_string(),
            live: false,
            serving: Some(identity(V1)),
            stale: None,
        };
        assert_eq!(
            expired.text(),
            format!("node-d expired (last served app@{V1})")
        );
    }

    /// A generation change is adoption-relevant even when the primary
    /// version is unchanged: a node missing a component update is stale.
    #[tokio::test]
    async fn component_only_drift_is_stale() {
        use std::collections::BTreeMap;
        let bucket = Bucket::for_test();
        let mut components = BTreeMap::new();
        components.insert(
            "api".to_string(),
            crate::protocol::ComponentRef {
                version: "cccccccccccccccc".to_string(),
                prefix: "deploy/api/cccccccccccccccc".to_string(),
            },
        );
        let mut generation = pointer(V2);
        generation.components = Some(components);
        bucket
            .put(
                CURRENT_POINTER_KEY,
                serde_json::to_vec(&generation).expect("pointer encodes"),
            )
            .await
            .expect("pointer publishes");
        // Same primary, no components map: the component update never landed.
        bucket
            .put(
                "nodes/node-a.json",
                serde_json::to_vec(&lease(
                    "node-a",
                    crate::ownership_store::now_ms() + 3_600_000,
                    Some(identity(V2)),
                ))
                .expect("lease encodes"),
            )
            .await
            .expect("lease publishes");
        let nodes = list_node_serving(&bucket).await.expect("leases list");
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].stale, Some(true));
    }

    /// Without a fleet pointer there is nothing to judge freshness
    /// against: a live node with a serving identity renders unjudged,
    /// never as current.
    #[tokio::test]
    async fn node_without_pointer_renders_unjudged() {
        let bucket = Bucket::for_test();
        bucket
            .put(
                "nodes/node-a.json",
                serde_json::to_vec(&lease(
                    "node-a",
                    crate::ownership_store::now_ms() + 3_600_000,
                    Some(identity(V2)),
                ))
                .expect("lease encodes"),
            )
            .await
            .expect("lease publishes");
        let nodes = list_node_serving(&bucket).await.expect("leases list");
        assert_eq!(nodes.len(), 1);
        assert!(nodes[0].live);
        assert_eq!(nodes[0].stale, None);
        assert_eq!(nodes[0].text(), format!("node-a app@{V2} (no pointer)"));
    }
}

#[cfg(test)]
mod compat_load_tests {
    use super::*;
    use crate::protocol::{DeployPointer, Manifest, ModuleRef, Rollout};
    use sha2::{Digest, Sha256};

    /// Manifests stored by main may omit compatibility_date (deploy only
    /// persisted a configured date) or carry explicit flags main accepted
    /// silently. Adoption must warn and serve them after upgrade instead of
    /// failing the whole generation (P0 review).
    #[tokio::test]
    async fn stored_dateless_and_legacy_flag_manifests_still_adopt() {
        let bucket = Bucket::for_test();
        let script = "legacy-app";
        let src = "export default { fetch() { return new Response('ok'); } };";
        let cases = [
            (
                "aaaaaaaaaaaaaaaa",
                serde_json::json!({ "bindings": [] }),
                "dateless manifest",
            ),
            (
                "bbbbbbbbbbbbbbbb",
                serde_json::json!({
                    "bindings": [],
                    "compatibility_flags": [
                        "import_defer",
                        "wasm_esm_integration_builtins",
                        "connect_handler_starttls",
                        "connect_handler_immediate_tls",
                        "udp_ingress"
                    ]
                }),
                "stored explicit flags",
            ),
        ];
        for (version, raw_metadata, label) in cases {
            let prefix = format!("deploy/{script}/{version}");
            let manifest = Manifest {
                schema_version: 1,
                version: version.to_string(),
                script_name: script.to_string(),
                main_module: Some("index.js".to_string()),
                do_classes: Vec::new(),
                sqlite_classes: Vec::new(),
                modules: vec![ModuleRef {
                    name: "index.js".to_string(),
                    bytes: src.len(),
                    sha256: hex::encode(Sha256::digest(src.as_bytes())),
                    kind: None,
                }],
                assets: None,
                crons: Vec::new(),
                queue_consumers: Vec::new(),
                containers: Vec::new(),
                fence_image: None,
                required_features: Vec::new(),
                raw_metadata,
            };
            bucket
                .put(
                    &format!("{prefix}/manifest.json"),
                    serde_json::to_vec(&manifest).expect("manifest encodes"),
                )
                .await
                .expect("manifest writes");
            bucket
                .put(&format!("{prefix}/index.js"), src.as_bytes().to_vec())
                .await
                .expect("module writes");
            let pointer = DeployPointer {
                script_name: Some(script.to_string()),
                version: version.to_string(),
                prefix,
                rollout: Rollout { percent: 100 },
                components: None,
            };
            let loaded =
                load_pinned_worker(&bucket, &pointer, CURRENT_POINTER_KEY, "test-node".into())
                    .await
                    .unwrap_or_else(|error| panic!("{label} must still adopt: {error:#}"));
            assert_eq!(loaded.script_name, script);
            assert_eq!(loaded.version, version);
        }
    }
}
