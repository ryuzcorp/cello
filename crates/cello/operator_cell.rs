// Modified by Ryuz Corp (Cello): operator token for the internal listener; staged invoke reuses the signed entrance; bucket-backed entrance for d1 --local (upstream #272).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Reaching a reserved-class cell from outside the fleet.
//!
//! The operator commands have to find a live node, sign a request with
//! the fleet secret, and post it to `/runtime/<scope>`, which forwards to the
//! cell's owner. Neither can open the object in the bucket instead: that writes
//! behind the fence, and the owner's next flush overwrites it. Neither can name
//! one node either, because an operator's internal listener has an ephemeral
//! port by default. Both constraints are `d1.md` decision 4's, and neither
//! becomes less true for the second command that meets them.
//!
//! So this is that machinery, once. It was `d1_cli`'s, and it was already
//! generic in everything but the noun in its messages and the label it signs
//! with -- which is the shape that gets copied rather than shared. What stays
//! in `d1_cli` is what is actually about SQL: `exec`, `query`, and the
//! migration ledger, which extend `Reachable` from there.

use std::time::Duration;

use anyhow::{anyhow, bail, Context};
use serde_json::Value;

use crate::bucket::Bucket;

/// What a command is reaching, for the operator reading the error.
pub(crate) struct Subject {
    /// The resource as an operator names it: "database", "namespace".
    pub(crate) noun: &'static str,
    /// The `peer_auth` source label, which is what appears in a node's log.
    pub(crate) source: &'static str,
    /// How long one call may take. A migration on a large table is not a
    /// diagnostic ping, so this is the handler budget's order and not the
    /// probe's.
    pub(crate) timeout: Duration,
}

/// Where the fleet is, and how much the caller trusts what it advertises.
pub(crate) struct Fleet<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) endpoint: Option<&'a str>,
    pub(crate) region: &'a str,
    pub(crate) unsafe_public_advertise: bool,
}

pub(crate) struct Entrance {
    node: String,
    url: String,
    path: String,
}

/// A database resolved to the nodes that can carry SQL to it.
pub(crate) struct Reachable {
    http: reqwest::Client,
    /// The fleet's shared peer secret, read from the bucket. `/runtime/` refuses
    /// an unsigned request, because a D1 database holds application data and
    /// answers arbitrary SQL.
    auth: crate::peer_auth::PeerAuth,
    /// Every node with a live lease. Any one of them forwards to the owner, so
    /// the list is a set of equal entrances and not a route: it stays correct
    /// even when the cell moves between calls.
    entrances: Vec<Entrance>,
    subject: Subject,
}

/// The operator path for one reserved cell: the scope, plus the binding
/// name that constructs a reserved cell on first request. A later named
/// binding call cannot repair the identity that the existing JavaScript
/// instance already cached, so an operator command can be that first
/// request.
fn entrance_path(scope: &str, name: Option<&str>) -> String {
    let mut path = format!("/runtime/{scope}");
    if let Some(name) = name {
        path.push('?');
        path.push_str(
            &url::form_urlencoded::Serializer::new(String::new())
                .append_pair("name", name)
                .finish(),
        );
    }
    path
}

/// Whether `scope`'s cell identity exists in the fleet's durable records.
///
/// A claim writes `cells/<scope>/own.json` before it opens the epoch's LTX
/// prefix, so either object proves the identity has been materialized at
/// least once. Only when both are absent may `cello d1 size` report the
/// database as never materialized (zero bytes) without waking it: waking a
/// never-claimed cell is exactly what creates it, and a quota read must not
/// create the thing it measures.
///
/// A read error is not evidence of absence. Callers propagate it, so a
/// bucket that cannot answer makes the size `unknown` rather than zero.
pub(crate) async fn has_durable_identity(bucket: &Bucket, scope: &str) -> anyhow::Result<bool> {
    if bucket
        .head(&format!("cells/{scope}/own.json"))
        .await?
        .is_some()
    {
        return Ok(true);
    }
    bucket.list_any(&format!("cells/{scope}/ltx")).await
}

impl Reachable {
    pub(crate) async fn open(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
        name: Option<&str>,
    ) -> anyhow::Result<Self> {
        let bucket = crate::fleet::bucket_client(fleet.bucket, fleet.endpoint, fleet.region)?;
        Self::open_local(&bucket, fleet.unsafe_public_advertise, subject, scope, name).await
    }

    /// The same entrance over an already-open bucket, for commands that
    /// resolve storage themselves instead of through fleet flags.
    pub(crate) async fn open_local(
        bucket: &crate::bucket::Bucket,
        unsafe_public_advertise: bool,
        subject: Subject,
        scope: String,
        name: Option<&str>,
    ) -> anyhow::Result<Self> {
        Self::open_bucket(
            bucket,
            unsafe_public_advertise,
            subject,
            entrance_path(&scope, name),
        )
        .await
    }

    /// The same signed entrance behind another operator route: the live
    /// nodes, the fleet secret, and the per-entrance signature are about
    /// the fleet, not about `/runtime/`. `cello invoke` reaches `/invoke`
    /// through this and answers the same `{result}`/`{error}` shape, so
    /// [`Reachable::call`] serves both unchanged.
    pub(crate) async fn open_path(
        fleet: Fleet<'_>,
        subject: Subject,
        path: String,
    ) -> anyhow::Result<Self> {
        let bucket = crate::fleet::bucket_client(fleet.bucket, fleet.endpoint, fleet.region)?;
        Self::open_bucket(&bucket, fleet.unsafe_public_advertise, subject, path).await
    }

    /// The fleet entrance over an already-open bucket. `cello d1 --local`
    /// reaches the `cello dev` node through the project's local store,
    /// which carries that node's leases and secret exactly like a fleet
    /// bucket carries its fleet's: discovery and signing work unchanged.
    pub(crate) async fn open_bucket(
        bucket: &crate::bucket::Bucket,
        unsafe_public_advertise: bool,
        subject: Subject,
        path: String,
    ) -> anyhow::Result<Self> {
        let nodes = live_nodes(bucket, unsafe_public_advertise, subject.source).await?;
        // The same secret and the same source shape `cello diagnose` uses.
        let auth = crate::peer_auth::PeerAuth::new(
            crate::peer_auth::load_existing(bucket).await?,
            subject.source,
        )?;
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            // A migration on a large table is not a diagnostic ping, so this
            // budget is the handler budget's order rather than the probe's.
            .timeout(subject.timeout)
            .build()
            .with_context(|| format!("build the {} client", subject.noun))?;
        Ok(Self {
            http,
            auth,
            subject,
            entrances: nodes
                .into_iter()
                .map(|(node, addr)| Entrance {
                    node,
                    url: format!("http://{addr}{path}"),
                    path: path.clone(),
                })
                .collect(),
        })
    }

    /// A lease outlives the node that wrote it, and a node that drains keeps
    /// its lease while it refuses work, so the first entrance in the list is
    /// not always usable. Move to the next one when a node cannot be reached
    /// or is draining, because in both cases the request provably did not run.
    /// Nothing else is retried: a timeout is not evidence that the work was
    /// refused, and re-sending a migration that in fact ran would apply it
    /// twice.
    pub(crate) async fn call(&self, body: Value) -> anyhow::Result<Value> {
        // Signed per entrance, because the signature binds the node it is
        // addressed to: a signature for one node is not replayable at another.
        let payload = serde_json::to_vec(&body).context("encode the request")?;
        let mut refused = Vec::new();
        for (index, entrance) in self.entrances.iter().enumerate() {
            let last = index + 1 == self.entrances.len();
            let url = &entrance.url;
            let request = self
                .auth
                .sign(
                    self.http.post(url).body(payload.clone()),
                    "POST",
                    &entrance.path,
                    &payload,
                    &entrance.node,
                )
                .with_context(|| format!("sign the request to {}", entrance.node))?;
            let request = crate::operator_token::authenticate(request)?;
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) if error.is_connect() && !last => {
                    refused.push(format!("{url}: {error}"));
                    continue;
                }
                Err(error) => {
                    return Err(anyhow::Error::new(error)).with_context(|| {
                        format!(
                            "reach the {} at {url}{}",
                            self.subject.noun,
                            report(&refused)
                        )
                    });
                }
            };
            let status = response.status();
            let text = response.text().await.context("read the reply")?;
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                && text.contains("\"draining\"")
                && !last
            {
                refused.push(format!("{url}: the node is draining"));
                continue;
            }
            // The dispatcher refusing at the door is the doc comment's
            // criterion exactly: the request provably did not run, so the
            // next entrance is safe to try where a timeout would not be.
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                && text.contains("dispatcher unavailable")
                && !last
            {
                refused.push(format!("{url}: the node's dispatcher is unavailable"));
                continue;
            }
            // `/invoke` sheds past its permits before starting anything,
            // so the request provably did not run and the next entrance
            // is safe to try.
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                && text.contains("invoke overloaded")
                && !last
            {
                refused.push(format!("{url}: the node is overloaded with invokes"));
                continue;
            }
            let value: Value = serde_json::from_str(&text)
                .with_context(|| format!("decode the reply ({status}): {text}"))?;
            if let Some(error) = value.get("error").and_then(Value::as_str) {
                bail!("{error}{}", report(&refused));
            }
            if !status.is_success() {
                bail!(
                    "the {} refused the request ({status}): {text}{}",
                    self.subject.noun,
                    report(&refused)
                );
            }
            return value
                .get("result")
                .cloned()
                .ok_or_else(|| anyhow!("the reply carried no result: {text}{}", report(&refused)));
        }
        bail!("no node in the fleet answered{}", report(&refused))
    }
}

async fn live_nodes(
    bucket: &Bucket,
    unsafe_public_advertise: bool,
    source: &str,
) -> anyhow::Result<Vec<(String, String)>> {
    let nodes = crate::fleet::node_lease_ids(bucket).await?;
    if nodes.is_empty() {
        bail!("no node leases in the bucket; cello {source} needs a running fleet");
    }
    let mut reachable = Vec::new();
    let mut refused = Vec::new();
    for node in &nodes {
        let lease = match crate::fleet::live_node_lease(bucket, node).await {
            Ok(Some(lease)) => lease,
            Ok(None) => continue,
            Err(error) => {
                refused.push(format!("{node}: {error}"));
                continue;
            }
        };
        let advertise = match crate::startup::parse_advertise(&lease.addr) {
            Ok(advertise) => advertise,
            Err(error) => {
                refused.push(format!(
                    "{node}: malformed address {:?}: {error}",
                    lease.addr
                ));
                continue;
            }
        };
        if advertise.is_public_ip() && !unsafe_public_advertise {
            refused.push(format!(
                "{node}: public advertise address {}; use a private overlay or \
                 --unsafe-public-advertise",
                lease.addr
            ));
            continue;
        }
        reachable.push((node.clone(), lease.addr.clone()));
    }
    if reachable.is_empty() {
        bail!(
            "no node in the fleet is reachable; every lease is expired or refused{}",
            report(&refused)
        );
    }
    Ok(reachable)
}

/// Indented detail under a refusal, or nothing when there is none to give.
pub(crate) fn report(refused: &[String]) -> String {
    if refused.is_empty() {
        String::new()
    } else {
        format!("\n  {}", refused.join("\n  "))
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // A test drives the host filesystem directly.
mod durable_identity_tests {
    //! The proof a size read relies on before it may answer zero without
    //! waking a cell. Only this exact cell's ownership record or LTX counts:
    //! another cell's objects must not be read as evidence.
    use super::*;

    async fn bucket() -> (tempfile::TempDir, Bucket) {
        let dir = tempfile::tempdir().expect("temp dir");
        let bucket =
            Bucket::open_dev(&dir.path().join("objects.sqlite3")).expect("open dev bucket");
        (dir, bucket)
    }

    #[test]
    fn only_this_cells_record_or_ltx_proves_it_was_materialized() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let (_dir, bucket) = bucket().await;
            let scope = "D1:00000000000000000000000000000001";
            let other = "D1:00000000000000000000000000000002";

            assert!(
                !has_durable_identity(&bucket, scope)
                    .await
                    .expect("absent reads"),
                "nothing has been written for this cell"
            );

            // Another database's objects are unrelated storage, not lineage.
            bucket
                .put(
                    &format!("cells/{other}/ltx/e1/0000000000-0000000001.l0"),
                    b"x".to_vec(),
                )
                .await
                .expect("put other ltx");
            bucket
                .put(&format!("cells/{other}/own.json"), b"{}".to_vec())
                .await
                .expect("put other record");
            assert!(
                !has_durable_identity(&bucket, scope)
                    .await
                    .expect("absent reads"),
                "another cell's state must not prove this one"
            );

            // An LTX object proves a claim even if the record read is stale.
            bucket
                .put(
                    &format!("cells/{scope}/ltx/e1/0000000000-0000000001.l0"),
                    b"x".to_vec(),
                )
                .await
                .expect("put ltx");
            assert!(
                has_durable_identity(&bucket, scope)
                    .await
                    .expect("ltx reads"),
                "LTX proves the identity"
            );

            // The ownership record alone proves it: an empty cell that never
            // flushed any LTX is still a materialized identity.
            let empty = "D1:00000000000000000000000000000003";
            bucket
                .put(&format!("cells/{empty}/own.json"), b"{}".to_vec())
                .await
                .expect("put record");
            assert!(
                has_durable_identity(&bucket, empty)
                    .await
                    .expect("record reads"),
                "the ownership record proves the identity"
            );
        });
    }

    /// A bucket that cannot answer is unknown, not absence. Callers turn
    /// this error into a non-zero exit; a regression that returned
    /// `Ok(false)` would report a broken fleet as an empty database and
    /// let a consumer count real bytes as zero.
    #[test]
    fn a_bucket_read_failure_is_an_error_not_absence() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("objects.sqlite3");
            let bucket = Bucket::open_dev(&path).expect("open dev bucket");
            // Replace the store path with a directory: the handle stays
            // live, while every later read of the same path fails to open.
            std::fs::remove_file(&path).expect("remove store");
            std::fs::create_dir(&path).expect("block the store path");
            let error = has_durable_identity(&bucket, "D1:00000000000000000000000000000004")
                .await
                .expect_err("a read failure must not read as absence");
            assert!(!format!("{error:#}").trim().is_empty());
        });
    }
}
