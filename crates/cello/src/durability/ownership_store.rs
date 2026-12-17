// Modified by Ryuz Corp (Cello): bucket-posture group commit: bucket-session node-log wire marker (0059). bucket-posture group commit: published-format boot self-check (0070); lease CAS keeps the 409 conflict kind (upstream #239).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Bucket ownership effect adapter, over either conditional-write dialect.
//!
//! This module deliberately contains serialization, wall-clock sampling, SDK
//! configuration and error classification only. Ownership decisions remain in
//! `cello-logic`.

use crate::bucket::Bucket;
use crate::generation::ServingIdentity;
use crate::host_services::HostMetricsSample;
use anyhow::Context;
use cello_logic::{
    CapacityPeer, CasGuard, CasOutcome, LeaseCasOutcome, NodeLeaseRecord, OwnerRecord,
};
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Serialize)]
struct OwnerWire<'a> {
    node: &'a str,
    epoch: u64,
}

#[derive(Deserialize)]
struct OwnerWireOwned {
    node: String,
    epoch: u64,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(from = "NodeLeaseWireRaw")]
pub(crate) struct NodeLeaseWire {
    pub(crate) node: String,
    pub(crate) expires_ms: u64,
    #[serde(default)]
    pub(crate) addr: String,
    #[serde(default)]
    pub(crate) probe_public_key: String,
    #[serde(default)]
    pub(crate) peer_protocol: u16,
    /// This node accepts a signed shutdown-adoption request and responds only
    /// after it publishes the requested cell. The default keeps old node
    /// records readable during a mixed-version rollout.
    #[serde(default)]
    pub(crate) paced_handoff: bool,
    /// The process generation has the same value as `probe_public_key` in
    /// production. Keep writing both names while older nodes read this one.
    /// `NodeLeaseWireRaw` reads the probe key when this field is absent, so
    /// a later format can omit the duplicate after mixed-version support ends.
    #[serde(default, rename = "ownership_index_generation")]
    pub(crate) generation: String,
    /// The deployment this node is actually serving: the identity it adopted,
    /// never the fleet-wide pointer. The pointer watcher stamps it after
    /// every adoption and boot stamps the first generation, then each nudges
    /// a renewal so the lease carries it. Absent on records older releases
    /// wrote; those read as unknown rather than as the pointer's version,
    /// and older readers ignore the key outright (no `deny_unknown_fields`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) serving: Option<ServingIdentity>,
    /// The folded node log: absent until the
    /// session's first fleet open. Every writer of this record carries it
    /// through unchanged except the log tier itself and recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) log: Option<NodeLogWire>,
    #[serde(default)]
    pub(crate) load: NodeLoadWire,
}

// A separate, versioned key keeps advisory samples out of the node-lease
// namespace. Neither a cached lease nor the refresh claim grants authority.
const CAPACITY_SAMPLE_KEY: &str = "fleet/capacity-v1.json";
const CAPACITY_REFRESH_TIMEOUT_MS: u64 = 30_000;

/// How many sample intervals a reader still accepts the displaced sample
/// for while a refresh claim stands. `read_or_claim_capacity_sample` applies
/// it to the previous sample, and `capacity_claim_ms` to the claim itself.
const CAPACITY_PREVIOUS_INTERVALS: u64 = 3;

/// How long one refresh claim can stand before another node takes it over.
///
/// A reader that meets a standing claim answers from the sample the claim
/// displaces, and refuses that sample after `CAPACITY_PREVIOUS_INTERVALS`
/// intervals. A claim that outlives its own displaced sample therefore
/// leaves every other node with nothing at all. A refresher that dies inside
/// its claim never releases it, so under the flat timeout alone the whole
/// fleet lost the sample for 30 s: its format gate closed and its balancing
/// stopped, and on 2026-09-07 a rolling update's first takeover after the
/// old release expired cloned a whale that had to page. Bind the claim to
/// the interval the displaced sample already covers, and a dead refresher
/// costs no more than the reader's own tolerance. The flat timeout stays as
/// the ceiling for a fleet whose interval is minutes; a scan that outlasts
/// this bound produces a sample every reader would have refused anyway.
fn capacity_claim_ms(sample_ms: u64) -> u64 {
    sample_ms
        .saturating_mul(CAPACITY_PREVIOUS_INTERVALS)
        .min(CAPACITY_REFRESH_TIMEOUT_MS)
}

/// One fleet scan. The lease bodies are kept as the refresher read them,
/// uninterpreted, so the refresher's release never mediates a peer's record:
/// a field a newer release added survives a refresh by an older one, where a
/// typed copy would have dropped it and every newer reader would have seen
/// the default for the length of a rollout.
#[derive(Clone, Deserialize, Serialize)]
struct CapacitySample {
    started_ms: u64,
    leases: Vec<Box<RawValue>>,
}

impl CapacitySample {
    fn age_ms(&self, now: u64) -> Option<u64> {
        now.checked_sub(self.started_ms)
    }

    /// The instant this sample was taken, and its peers.
    fn taken(&self) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        Ok((self.started_ms, self.peers()?))
    }

    fn peers(&self) -> anyhow::Result<Vec<CapacityPeer>> {
        self.leases
            .iter()
            .map(|lease| {
                let lease: NodeLeaseWire = serde_json::from_str(lease.get())
                    .context("decode a lease in the fleet sample")?;
                Ok(lease.into_capacity_peer())
            })
            .collect()
    }
}

// Externally tagged on purpose: an internally tagged enum buffers its body
// before it picks the variant, and a `RawValue` cannot be read back out of
// that buffer.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CapacitySampleWire {
    /// A refresh is in flight. `previous` is the sample it replaces, so a
    /// reader whose tick lands inside the refresh keeps the view it had a
    /// tick ago instead of closing its format gate for an interval.
    Refreshing {
        expires_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous: Option<CapacitySample>,
    },
    Ready(CapacitySample),
}

impl NodeLeaseWire {
    fn into_capacity_peer(self) -> CapacityPeer {
        CapacityPeer {
            node: self.node,
            addr: self.addr,
            expires_ms: self.expires_ms,
            peer_protocol: self.peer_protocol,
            sampled_ms: self.load.sampled_ms,
            owned_cells: self.load.owned_cells,
            placement_weight: self.load.placement_weight,
            bucket_format: self.load.bucket_format,
            resident_cells: self.load.resident_cells,
            host_websockets: self.load.host_websockets,
            rss_bytes: self.load.rss_bytes,
            in_use_bytes: self.load.in_use_bytes,
            pressured: self.load.pressured,
            memory_headroom: self.load.memory_headroom,
            restoring: self.load.restoring,
            paced_handoff: self.paced_handoff,
            rebalance_paused: self.load.rebalance_paused.unwrap_or(false),
            draining: self.load.draining.unwrap_or(false),
        }
    }
}

/// The lease as it sits in the bucket. Deserialization goes through this
/// shape so a record written without `ownership_index_generation` still
/// yields a generation: a writer that has completed part 2 above publishes
/// only the probe key, and an empty generation would make its peers treat
/// a live node as a pre-generation one for the length of a rollout.
#[derive(Deserialize)]
struct NodeLeaseWireRaw {
    node: String,
    expires_ms: u64,
    #[serde(default)]
    addr: String,
    #[serde(default)]
    probe_public_key: String,
    #[serde(default)]
    peer_protocol: u16,
    #[serde(default)]
    paced_handoff: bool,
    #[serde(default, rename = "ownership_index_generation")]
    generation: String,
    #[serde(default)]
    serving: Option<ServingIdentity>,
    #[serde(default)]
    log: Option<NodeLogWire>,
    #[serde(default)]
    load: NodeLoadWire,
}

impl From<NodeLeaseWireRaw> for NodeLeaseWire {
    fn from(raw: NodeLeaseWireRaw) -> Self {
        let generation = if raw.generation.is_empty() {
            raw.probe_public_key.clone()
        } else {
            raw.generation
        };
        Self {
            node: raw.node,
            expires_ms: raw.expires_ms,
            addr: raw.addr,
            probe_public_key: raw.probe_public_key,
            peer_protocol: raw.peer_protocol,
            paced_handoff: raw.paced_handoff,
            generation,
            serving: raw.serving,
            log: raw.log,
            load: raw.load,
        }
    }
}

/// The folded log fields: the old log/<session>.json body moved into the lease,
/// plus the `bucket` session marker (absent on old records, which read as fleet).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct NodeLogWire {
    pub(crate) state: String,
    pub(crate) epoch: u64,
    pub(crate) ensemble: Vec<String>,
    pub(crate) tiered: u64,
    /// False means this epoch has no fleet acknowledgements. True means it
    /// can have them: the lease writer persists this marker before the first
    /// fleet credit, and bucket coverage never clears it within that epoch.
    /// The Rust field was originally named `active`. It was renamed to
    /// `may_have_fleet_acks` to distinguish acknowledgement history from liveness.
    /// The JSON key remains `active` for compatibility with existing records.
    #[serde(default, rename = "active")]
    pub(crate) may_have_fleet_acks: bool,
    /// Bucket-session marker (`log_tier::SessionKind::Bucket`): this session's
    /// acks rode shared bundle PUTs, so recovery drains the bundle prefix and
    /// never declares fleet-style bounded loss or demands follower witnesses.
    /// Absent on every record older releases wrote, which all read as fleet —
    /// and older releases ignore this key (no `deny_unknown_fields`), reading a
    /// bucket record as an ensemble-less fleet session with no fleet acks, which
    /// §2 of `bundles.contracts.md` proves fail-closed. Bucket sessions always
    /// carry `active == false`: they never have fleet acknowledgements.
    #[serde(default)]
    pub(crate) bucket: bool,
    /// The node recovering this log and its last heartbeat, while the state
    /// is `recovering`. Absent from records older than the claim.
    #[serde(default)]
    pub(crate) claimant: Option<String>,
    #[serde(default)]
    pub(crate) claimed_ms: Option<u64>,
}

pub(crate) fn log_state_from_wire(
    log: &Option<NodeLogWire>,
) -> Option<cello_logic::log_tier::LogState> {
    match log.as_ref().map(|log| log.state.as_str()) {
        Some("open") => Some(cello_logic::log_tier::LogState::Open),
        Some("recovering") => Some(cello_logic::log_tier::LogState::Recovering),
        Some("sealed") => Some(cello_logic::log_tier::LogState::Sealed),
        _ => None,
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct NodeLoadWire {
    pub sampled_ms: u64,
    /// Confirmed ownership, including cells that are dormant and consume no
    /// residency slot. `None` keeps an older node distinct from an empty one.
    #[serde(default)]
    pub owned_cells: Option<usize>,
    /// The share of fleet ownership this node wants, relative to the other
    /// nodes' weights. `None` from a node that predates rebalancing.
    #[serde(default)]
    pub placement_weight: Option<u64>,
    /// The newest bucket format this node reads
    /// (`cello_logic::format::BUCKET_FORMAT`). `None` from a release before
    /// the field, which reads format 1. A node writes a newer format only
    /// while every live lease reads it, so a rolling update never leaves a
    /// cell an old node cannot restore.
    #[serde(default)]
    pub bucket_format: Option<u16>,
    pub resident_cells: usize,
    pub host_websockets: usize,
    pub rss_bytes: u64,
    /// The allocator-adjusted RSS fallback, published next to `rss_bytes` so a
    /// gap between the two is visible.
    ///
    /// `None` means the node did not report it, which a node before this field
    /// existed does not. That is not the same as zero, and a consumer that
    /// ranks nodes must not read a silent zero as the emptiest node in the
    /// fleet for the length of a rolling upgrade.
    #[serde(default)]
    pub in_use_bytes: Option<u64>,
    /// The cgroup working set (`memory.current - inactive_file`).
    #[serde(default)]
    pub cgroup_working_set_bytes: Option<u64>,
    /// The complete cgroup charge from `memory.current`.
    #[serde(default)]
    pub cgroup_current_bytes: Option<u64>,
    pub cpu_percent_x100: u64,
    pub open_fds: u64,
    pub fd_limit: u64,
    pub pressured: bool,
    /// Every configured memory measurement is below its low watermark. `None`
    /// means that a peer predates this field.
    #[serde(default)]
    pub memory_headroom: Option<bool>,
    pub shed_cells: u64,
    /// Cold demand queued behind the activation ceiling. Zero in steady
    /// state; positive only while a restore burst saturates the node, so a
    /// rollout waits it out before it restarts the next node.
    #[serde(default)]
    pub restoring: u64,
    /// An operator paused balancing here (`POST /rebalance/pause`). `None`
    /// from a node that predates the switch, which reads as not paused.
    #[serde(default)]
    pub rebalance_paused: Option<bool>,
    /// The node is draining. `None` from a node that predates the field.
    #[serde(default)]
    pub draining: Option<bool>,
    /// The running containers this node holds, per class. Peers sum this
    /// across the fleet sample to enforce a class's `max_instances`. Absent
    /// from a node with no running container, and from one that predates the
    /// field, both of which read as no containers.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub container_instances: std::collections::BTreeMap<String, u64>,
}

/// A node record older than this is not worth reading. Three lease
/// lifetimes, floored, so a fleet with a short TTL does not discard records
/// a slow renewal would have refreshed.
const CAPACITY_RECORD_RECENCY_FLOOR_MS: u64 = 60_000;

fn capacity_record_is_recent(last_modified_secs: i64, now_ms: u64, lease_ttl_ms: u64) -> bool {
    let window_ms = lease_ttl_ms
        .saturating_mul(3)
        .max(CAPACITY_RECORD_RECENCY_FLOOR_MS);
    last_modified_secs >= (now_ms.saturating_sub(window_ms) / 1_000) as i64
}

pub fn now_ms() -> u64 {
    crate::asyncrt::wall_ms().max(0) as u64
}

/// Why a node-lease conditional write did not apply.
///
/// The core decides from this class alone, so the class is a variant and
/// not a flag beside one error type: every failure on this lane has to
/// name which one it is, and a guard added later cannot inherit the
/// wrong answer by saying nothing.
///
/// [`Self::NotCommitted`] means the record in the store still holds what
/// the prior attempt left: either no request byte reached the store, or
/// the store answered in a way that proves it wrote no object. The core
/// keeps its prior authority and retries with the ETag it already has.
/// [`Self::Ambiguous`] means the request reached the store, or can have,
/// so only a readback decides what the record now holds. Ambiguous is the
/// safe default of the two: it costs a readback round trip out of the
/// remaining authority, while a wrong `NotCommitted` sends the next
/// attempt in with a stale ETag.
#[derive(Debug)]
pub enum LeaseCasError {
    NotCommitted(anyhow::Error),
    Ambiguous(anyhow::Error),
}

impl LeaseCasError {
    pub fn error(&self) -> &anyhow::Error {
        match self {
            Self::NotCommitted(error) | Self::Ambiguous(error) => error,
        }
    }

    pub fn into_error(self) -> anyhow::Error {
        match self {
            Self::NotCommitted(error) | Self::Ambiguous(error) => error,
        }
    }
}

impl std::fmt::Display for LeaseCasError {
    /// Forwards the formatter, so `{:#}` still prints anyhow's context
    /// chain — the reason a lease-CAS log line names its cause.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.error(), f)
    }
}

/// How long a node refuses a cell whose record it found lost before it reads
/// the bucket again. A due alarm of a dormant cell retries its wake every
/// 100 ms, and a draining donor retries a handoff every 250 ms, so without a
/// hold a lost record costs two GETs and a LIST, and one stderr line, per
/// retry until an operator repairs it. The hold stays below the default 25 s
/// no-progress window of a shutdown handoff and the default 60 s wake scan,
/// so a repair takes effect well within either.
pub(crate) const LOST_RECORD_RECHECK_MS: u64 = 10_000;

/// The production-compatible conditional object store used by ownership
/// effects. A failed write is reported to the core as ambiguous unless the
/// store definitively returned HTTP 412, or the attempt provably wrote no
/// object. See [`LeaseCasError`].
pub struct BucketOwnership {
    bucket: Bucket,
    lease_bucket: Bucket,
    node: String,
    probe_public_key: String,
    live: Arc<LiveLoad>,
    lease_ttl_ms: u64,
    /// The shared fleet sample's interval and maximum age, the balancing
    /// interval in production. Placement and recruitment read the sample
    /// through it so a burst of either costs one GET each, not a fleet scan.
    fleet_sample_ms: u64,
    /// The full folded log object this node's OWN lease record carries,
    /// tagged with a publish sequence.
    /// Renewals snapshot (seq, object) ONCE when they serialize the wire
    /// body, and the applied notification reports the seq of the body
    /// that actually landed — never a re-read of this slot. A confirmation
    /// must carry the identity of the write it confirms.
    own_log: std::sync::Mutex<(u64, Option<NodeLogWire>)>,
    /// Every APPLIED write of our own lease record, as (etag, the publish
    /// seq its body carried). A waiter that published seq S is satisfied
    /// only by applied seq >= S; combined with the OwnLog write lock
    /// (one publish outstanding at a time), >= S implies the applied body
    /// IS the waiter's object.
    applied: tokio::sync::watch::Sender<(String, u64)>,
    /// The deployment this node is actually serving, stamped into every
    /// lease write from here on. The pointer watcher sets it after each
    /// adoption and boot sets the first generation; each then nudges a
    /// renewal so the newly adopted version becomes durable without waiting
    /// for the next TTL cadence. Plain lock, never held across an await:
    /// the writer snapshots it while serializing, beside `own_log`.
    serving: std::sync::Mutex<Option<ServingIdentity>>,
    /// Each cell whose record this node found lost, with the monotonic time
    /// at which its hold ends. See [`LOST_RECORD_RECHECK_MS`].
    lost_records: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
    /// Operator opt-in (`CELLO_SKIP_ORPHAN_LTX_CHECK=1`) to skip the defensive
    /// `LIST cells/<cell>/ltx/` check when `own.json` is absent. Safe when no
    /// bucket lifecycle rule deletes `cells/*/own.json`; saves 1 Class A LIST
    /// and 1 S3 RTT on every cold `idFromName` create.
    skip_orphan_ltx_check: bool,
    /// Single-flight coalescing of concurrent `read_node_lease(owner)` GETs.
    /// Entries are removed before waking waiters so subsequent reads always
    /// hit the bucket (zero staleness) while a burst of displaced cells after
    /// a node crash collapses from N S3 GETs to 1.
    in_flight_leases: std::sync::Mutex<InFlightLeaseMap>,
    /// ETag / generation token returned by `cas_owner` for `(cell, epoch)`.
    /// Because no other node or takeover ever produces the same token for
    /// `cells/<cell>/own.json`, matching it via `HEAD` proves ownership
    /// linearly with zero response body download or JSON parse, and
    /// `release_owner` can CAS directly in 1 RTT instead of GET + PUT_CAS.
    claimed_etags: std::sync::Mutex<std::collections::HashMap<(String, u64), String>>,
}

type InFlightLeaseOutcome = Option<Result<Option<NodeLeaseRecord>, String>>;
struct InFlightLease {
    started_seq: u64,
    rx: tokio::sync::watch::Receiver<InFlightLeaseOutcome>,
}
type InFlightLeaseMap = std::collections::HashMap<String, InFlightLease>;
static NEXT_LEASE_READ_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Maximum number of freshly minted `newUniqueId()` hex IDs remembered for the
/// one-shot cold-create fast path. Bounded with FIFO eviction so rapid ID
/// minting cannot grow memory unboundedly.
const MINTED_UNIQUE_ID_CAP: usize = 65_536;

/// Maximum lifetime (in monotonic ms) a freshly minted `newUniqueId()` proof
/// remains eligible to skip the cold-create orphan-LTX `LIST`. Keeps the
/// fast path for immediate same-node creation while ensuring a long-lived
/// proof cannot linger after another node writes LTX or `own.json` is deleted.
const MINTED_UNIQUE_TTL_MS: u64 = 5_000;

#[derive(Default)]
struct MintedUniqueIds {
    entries: std::collections::HashMap<String, u64>,
    order: std::collections::VecDeque<(String, u64)>,
}

impl MintedUniqueIds {
    fn prune_expired(&mut self, now_mono_ms: u64) {
        while let Some((oldest, ts)) = self.order.front() {
            let expired = now_mono_ms.saturating_sub(*ts) > MINTED_UNIQUE_TTL_MS;
            let already_taken = self.entries.get(oldest) != Some(ts);
            if expired || already_taken {
                let (oldest, ts) = self.order.pop_front().expect("front exists");
                if self.entries.get(&oldest) == Some(&ts) {
                    self.entries.remove(&oldest);
                }
            } else {
                break;
            }
        }
        if self.order.is_empty() && self.order.capacity() > 1024 {
            self.order.shrink_to(256);
        }
        if self.entries.is_empty() && self.entries.capacity() > 1024 {
            self.entries.shrink_to(256);
        }
    }

    fn insert(&mut self, hex_id: String, now_mono_ms: u64) {
        self.prune_expired(now_mono_ms);
        // Bound BOTH `entries` and `order` before appending (including on
        // refreshes) so a single unconsumed fresh ID at the front of `order`
        // cannot let burst traffic grow `order` past `MINTED_UNIQUE_ID_CAP`
        // during the 5-second TTL window.
        let is_refresh = self.entries.contains_key(&hex_id);
        while self.order.len() >= MINTED_UNIQUE_ID_CAP
            || (!is_refresh && self.entries.len() >= MINTED_UNIQUE_ID_CAP)
        {
            if let Some((oldest, ts)) = self.order.pop_front() {
                if self.entries.get(&oldest) == Some(&ts) {
                    self.entries.remove(&oldest);
                }
            } else {
                break;
            }
        }
        self.order.push_back((hex_id.clone(), now_mono_ms));
        self.entries.insert(hex_id, now_mono_ms);
    }

    /// Consume the proof, returning the monotonic instant it was minted at
    /// when it is still fresh.
    fn take(&mut self, hex_id: &str, now_mono_ms: u64) -> Option<u64> {
        let minted_at = self.entries.remove(hex_id);
        self.prune_expired(now_mono_ms);
        minted_at.filter(|ts| now_mono_ms.saturating_sub(*ts) <= MINTED_UNIQUE_TTL_MS)
    }
}

/// Cells whose pending first claim may skip the orphan-LTX `LIST`, with the
/// monotonic instant of the `newUniqueId()` proof that earned it. Written by
/// `read_owner_for_claim` when it consumes a fresh proof, consumed by the
/// claim itself, and worthless once older than `MINTED_UNIQUE_TTL_MS`, so a
/// claim that stalls between the read and the CAS pays the listing again.
static CLAIM_LTX_SKIPS: std::sync::LazyLock<Mutex<std::collections::BTreeMap<String, u64>>> =
    std::sync::LazyLock::new(|| Mutex::new(std::collections::BTreeMap::new()));

/// Record that `cell`'s pending claim rests on a fresh minted-ID proof.
pub(crate) fn note_claim_ltx_skip(cell: &str, minted_at: u64) {
    let now = crate::asyncrt::mono_ms();
    let mut skips = CLAIM_LTX_SKIPS.lock().unwrap();
    skips.retain(|_, at| now.saturating_sub(*at) <= MINTED_UNIQUE_TTL_MS);
    skips.insert(cell.to_string(), minted_at);
}

/// Drop any pending minted-ID proof for `cell`: its next claim must list.
pub(crate) fn forget_claim_ltx_skip(cell: &str) {
    CLAIM_LTX_SKIPS.lock().unwrap().remove(cell);
}

/// Whether `cell`'s claim may skip the orphan-LTX `LIST`, consuming the proof
/// so only one claim can use it.
pub(crate) fn claim_skips_ltx_check(cell: &str) -> bool {
    claim_ltx_skips_check_at(cell, crate::asyncrt::mono_ms())
}

/// The same consumption at an explicit instant, so a test can age a proof past
/// its lifetime without moving the process clock.
fn claim_ltx_skips_check_at(cell: &str, now_mono_ms: u64) -> bool {
    let Some(minted_at) = CLAIM_LTX_SKIPS.lock().unwrap().remove(cell) else {
        return false;
    };
    now_mono_ms.saturating_sub(minted_at) <= MINTED_UNIQUE_TTL_MS
}

fn minted_unique_ids() -> &'static Mutex<MintedUniqueIds> {
    static MINTED: std::sync::OnceLock<Mutex<MintedUniqueIds>> = std::sync::OnceLock::new();
    MINTED.get_or_init(|| Mutex::new(MintedUniqueIds::default()))
}

/// Record a 64-hex-char ID freshly minted by `newUniqueId()` in Rust (`op_do_id`).
/// Because it carries fresh CSPRNG entropy, it cannot already have orphaned LTX
/// in the bucket, so its first claim may skip the defensive `LIST cells/*/ltx/`.
pub(crate) fn note_minted_unique_id(hex_id: &str) {
    if hex_id.len() == 64 && hex_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        let now = crate::asyncrt::mono_ms();
        minted_unique_ids()
            .lock()
            .unwrap()
            .insert(hex_id.to_ascii_lowercase(), now);
    }
}

/// Consume the one-shot minted-ID proof for `cell` (`<Class>:<64-hex>`),
/// returning the instant it was minted when it is still fresh. Consumed on the
/// first ownership read (and bounded by `MINTED_UNIQUE_TTL_MS`) so any later
/// deletion of `own.json` still trips the orphan-LTX guard.
pub(crate) fn take_minted_unique_cell(cell: &str) -> Option<u64> {
    let (_, suffix) = cell.rsplit_once(':')?;
    if suffix.len() != 64 {
        return None;
    }
    let now = crate::asyncrt::mono_ms();
    minted_unique_ids().lock().unwrap().take(suffix, now)
}

/// What this node currently looks like, for peers deciding where to place a
/// cell. The executor owns these numbers and publishes them on every lease
/// renewal; nothing here decides anything locally.
pub fn set_node_load(load: std::sync::Arc<LiveLoad>) {
    crate::asyncrt::services().set_node_load(load);
}

/// Pause or resume balancing on this node. False when nothing publishes
/// load (no bucket), which is also when there is no fleet to balance.
pub fn set_rebalance_paused(paused: bool) -> bool {
    crate::asyncrt::services()
        .node_load()
        .map(|load| {
            load.rebalance_paused
                .store(paused, std::sync::atomic::Ordering::Relaxed)
        })
        .is_some()
}

/// Is this node over a resource ceiling and recovering? False when nothing
/// publishes load (no bucket), which is also when there is no pressure
/// sampler to say otherwise.
pub fn node_is_shedding() -> bool {
    crate::asyncrt::services()
        .node_load()
        .is_some_and(|load| load.pressured.load(std::sync::atomic::Ordering::Relaxed))
}

#[derive(Debug, Default)]
pub struct LiveLoad {
    /// Keep telemetry together: a torn RSS/in-use pair reads as allocator retention.
    sample: Mutex<Option<HostMetricsSample>>,
    pub owned_cells: AtomicUsize,
    /// False until the actor has confirmed every record on its own disk
    /// after a start. The lease publishes no owned count until then, so a
    /// peer never balances against a node that only looks empty.
    pub ownership_confirmed: AtomicBool,
    /// Zero until the actor installs the configured weight, and published
    /// as absent until then, so a peer never balances against a default.
    pub placement_weight: AtomicU64,
    pub resident_cells: AtomicUsize,
    pub host_websockets: AtomicUsize,
    pub pressured: AtomicBool,
    /// Stricter than not pressured: the last sample cleared every resume line.
    pub memory_headroom: AtomicBool,
    /// Cells shed since this process started. Monotonic, and only ever read
    /// by a human or a diagnostic -- placement uses the levels, not the rate.
    pub shed_cells: AtomicU64,
    /// Cold demand queued behind the activation ceiling, republished on every
    /// lease renewal for a rollout to pace on.
    pub restoring: AtomicU64,
    /// Set by `POST /rebalance/pause`. Published in the lease, where one
    /// paused node stops every donor in the fleet.
    pub rebalance_paused: AtomicBool,
    /// Set for the rest of the process once a drain begins, so a peer never
    /// hands a cell to a node that is giving its own away.
    pub draining: AtomicBool,
}

impl LiveLoad {
    pub fn store_sample(&self, sample: HostMetricsSample) {
        *self.sample.lock().unwrap() = Some(sample);
    }

    /// The stored sample, or `None` before the first one arrives.
    pub(crate) fn stored_sample(&self) -> Option<HostMetricsSample> {
        *self.sample.lock().unwrap()
    }

    pub(crate) fn sample(&self) -> HostMetricsSample {
        self.sample.lock().unwrap().unwrap_or_default()
    }
}

impl BucketOwnership {
    /// Creates an adapter with an isolated lease pool and the process key
    /// advertised for challenge-bound direct probes.
    pub fn new(
        bucket: Bucket,
        lease_bucket: Bucket,
        node: String,
        probe_public_key: String,
    ) -> Self {
        Self {
            bucket,
            lease_bucket,
            node,
            probe_public_key,
            live: Arc::new(LiveLoad::default()),
            lease_ttl_ms: 0,
            fleet_sample_ms: 5_000,
            own_log: std::sync::Mutex::new((0, None)),
            applied: tokio::sync::watch::channel((String::new(), 0)).0,
            serving: std::sync::Mutex::new(None),
            lost_records: std::sync::Mutex::default(),
            skip_orphan_ltx_check: crate::env_vars::flag("CELLO_SKIP_ORPHAN_LTX_CHECK", false)
                .unwrap_or(false),
            in_flight_leases: std::sync::Mutex::default(),
            claimed_etags: std::sync::Mutex::default(),
        }
    }

    /// Whether the operator opted out of the cold-create orphan-LTX listing.
    pub(crate) fn skip_orphan_ltx_check(&self) -> bool {
        self.skip_orphan_ltx_check
    }

    #[cfg(test)]
    pub(crate) fn with_skip_orphan_ltx_check(mut self, skip: bool) -> Self {
        self.skip_orphan_ltx_check = skip;
        self
    }

    /// The lease lifetime this fleet renews on, used to decide which node
    /// records are still worth reading.
    pub fn with_fleet_sample_ms(mut self, sample_ms: u64) -> Self {
        self.fleet_sample_ms = sample_ms;
        self
    }

    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms;
        self
    }

    pub fn lease_ttl_ms(&self) -> u64 {
        self.lease_ttl_ms
    }

    /// The store's own transport, shared with the log tier. A fresh client
    /// costs tens of milliseconds of rustls setup at boot, and boot speed is
    /// load-bearing: the clean-reload resume window is the predecessor's
    /// remaining lease TTL, and two extra client constructions can consume
    /// enough of a short lease to prevent a clean reload.
    pub fn bucket_client(&self) -> Bucket {
        self.bucket.clone()
    }

    /// The counters this node publishes to its peers.
    pub fn live(&self) -> Arc<LiveLoad> {
        self.live.clone()
    }

    /// The storage scheme this adapter coordinates through (`s3` or `gs`),
    /// for the startup banner.
    pub fn storage_scheme(&self) -> &'static str {
        self.bucket.scheme()
    }

    /// Stable identity for this exact lease-writing process.
    pub fn process_generation(&self) -> Option<&str> {
        (!self.probe_public_key.is_empty()).then_some(self.probe_public_key.as_str())
    }

    pub async fn read_owner(&self, cell: &str) -> anyhow::Result<Option<OwnerRecord>> {
        let key = format!("cells/{cell}/own.json");
        let Some((owner, etag)) = load_json::<OwnerWireOwned>(&self.bucket, &key).await? else {
            return Ok(None);
        };
        let record = OwnerRecord {
            node: (!owner.node.is_empty()).then_some(owner.node),
            epoch: owner.epoch,
            etag,
        };
        Ok(Some(record))
    }

    /// Whether the bucket holds any LTX for `cell`. LTX exists only under an
    /// epoch that a claim opened, and the claim writes the ownership record
    /// first, so LTX proves that a record existed before the listing.
    pub async fn ltx_exists(&self, cell: &str) -> anyhow::Result<bool> {
        self.bucket.list_any(&format!("cells/{cell}/ltx")).await
    }

    /// Whether this node found the record of `cell` lost less than
    /// [`LOST_RECORD_RECHECK_MS`] ago. An ended hold is dropped, so the
    /// caller reads the bucket again.
    pub(crate) fn lost_record_held(&self, cell: &str, now_mono_ms: u64) -> bool {
        let mut lost = self.lost_records.lock().unwrap();
        match lost.get(cell) {
            Some(until) if now_mono_ms < *until => true,
            Some(_) => {
                lost.remove(cell);
                false
            }
            None => false,
        }
    }

    /// Hold a confirmed loss of the record of `cell`. Ended holds are dropped
    /// here as well, so the map keeps only the cells refused within the last
    /// hold interval.
    pub(crate) fn hold_lost_record(&self, cell: &str, now_mono_ms: u64) {
        let mut lost = self.lost_records.lock().unwrap();
        lost.retain(|_, until| now_mono_ms < *until);
        lost.insert(
            cell.to_string(),
            now_mono_ms.saturating_add(LOST_RECORD_RECHECK_MS),
        );
    }

    pub async fn read_node_lease(&self, owner: &str) -> anyhow::Result<Option<NodeLeaseRecord>> {
        let entered_seq = NEXT_LEASE_READ_SEQ.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        loop {
            let mut follower = None;
            let leader = {
                let mut inflight = self.in_flight_leases.lock().unwrap();
                if let Some(existing) = inflight.get(owner) {
                    follower = Some((existing.started_seq, existing.rx.clone()));
                    None
                } else {
                    let started_seq =
                        NEXT_LEASE_READ_SEQ.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    inflight.insert(owner.to_string(), InFlightLease { started_seq, rx });
                    Some((started_seq, tx))
                }
            };
            if let Some((started_seq, mut rx)) = follower {
                let outcome = loop {
                    if let Some(outcome) = rx.borrow().clone() {
                        break Some(outcome);
                    }
                    if rx.changed().await.is_err() {
                        break None;
                    }
                };
                let Some(outcome) = outcome else {
                    // Leader was cancelled before publishing; retry cleanly.
                    continue;
                };
                if started_seq > entered_seq {
                    // This GET began strictly after we entered `read_node_lease`,
                    // so every outcome (live, expired, absent) is linearizable.
                    return outcome.map_err(anyhow::Error::msg);
                }
                // An older GET that started before we entered may only be reused
                // when it proves the node is currently live; expired/absent
                // results must come from a GET that began after `entered_seq`
                // so a restarted node's fresh lease can never be bypassed.
                if let Ok(Some(lease)) = &outcome {
                    if lease.expires_ms > now_ms() {
                        return Ok(Some(lease.clone()));
                    }
                }
                continue;
            }
            let (started_seq, tx) = leader.expect("leader branch holds sender");
            struct Cleanup<'a> {
                map: &'a std::sync::Mutex<InFlightLeaseMap>,
                key: String,
                started_seq: u64,
            }
            impl Drop for Cleanup<'_> {
                fn drop(&mut self) {
                    let mut map = self.map.lock().unwrap();
                    if map
                        .get(&self.key)
                        .is_some_and(|entry| entry.started_seq == self.started_seq)
                    {
                        map.remove(&self.key);
                    }
                }
            }
            let cleanup = Cleanup {
                map: &self.in_flight_leases,
                key: owner.to_string(),
                started_seq,
            };
            let result = load_node_lease(&self.bucket, owner).await;
            drop(cleanup);
            match &result {
                Ok(lease) => {
                    let _ = tx.send(Some(Ok(lease.clone())));
                }
                Err(error) => {
                    let _ = tx.send(Some(Err(format!("{error:#}"))));
                }
            }
            return result;
        }
    }

    /// Read this process's authority record through the isolated lease pool.
    pub async fn read_self_node_lease(
        &self,
        owner: &str,
    ) -> anyhow::Result<Option<NodeLeaseRecord>> {
        let started_us = lease_request_started_us();
        let result = load_node_lease(&self.lease_bucket, owner).await;
        log_lease_request(
            "node_lease_read",
            format_args!("nodes/{owner}.json"),
            self.lease_bucket.scheme(),
            started_us,
            match &result {
                // The generation is the field that separates "our own record
                // came back" from "another writer's record came back", which
                // is the distinction a fence on a readback turns on.
                Ok(Some(record)) => LeaseRequestOutcome::Found {
                    generation: &record.generation,
                },
                Ok(None) => LeaseRequestOutcome::Missing,
                Err(error) => LeaseRequestOutcome::Error(error),
            },
        );
        result
    }

    /// Enumerate the fleet membership records used for advisory placement.
    /// The adapter owns pagination and bounded I/O concurrency; the core gets
    /// every decoded observation and owns all filtering and selection policy.
    pub async fn read_capacity_peers(&self) -> anyhow::Result<Vec<CapacityPeer>> {
        Ok(self
            .read_capacity_leases()
            .await?
            .into_iter()
            .map(NodeLeaseWire::into_capacity_peer)
            .collect())
    }

    async fn read_capacity_leases(&self) -> anyhow::Result<Vec<NodeLeaseWire>> {
        self.read_capacity_lease_bodies()
            .await?
            .iter()
            .map(|body| {
                serde_json::from_str(body.get()).with_context(|| {
                    format!(
                        "decode {}://{}/nodes/",
                        self.bucket.scheme(),
                        self.bucket.name
                    )
                })
            })
            .collect()
    }

    /// Every live lease record's body, checked to be JSON and nothing more.
    async fn read_capacity_lease_bodies(&self) -> anyhow::Result<Vec<Box<RawValue>>> {
        const READ_CONCURRENCY: usize = 16;
        let current_ms = now_ms();
        let mut nodes = Vec::new();
        for object in self.bucket.list("nodes/").await? {
            // A record nothing has rewritten in several lease lifetimes
            // belongs to a node that is not coming back. Skipping it here
            // is the difference between reading the live fleet and
            // reading every node that has ever run: the listing is what
            // the placement decision costs, and it is paid on every
            // unowned cell.
            if !capacity_record_is_recent(
                object.last_modified.timestamp(),
                current_ms,
                self.lease_ttl_ms,
            ) {
                continue;
            }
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

        let mut reads = stream::iter(nodes.into_iter().map(|node| async move {
            let key = format!("nodes/{node}.json");
            Ok::<_, anyhow::Error>(
                load_json::<Box<RawValue>>(&self.bucket, &key)
                    .await?
                    .map(|(lease, _)| lease),
            )
        }))
        .buffer_unordered(READ_CONCURRENCY);
        let mut peers = Vec::new();
        while let Some(peer) = reads.next().await {
            if let Some(peer) = peer? {
                peers.push(peer);
            }
        }
        Ok(peers)
    }

    /// The shared fleet sample at the configured interval, for a reader that
    /// is not the balancing tick: a placement. Each costs one GET, and a
    /// burst of them under a shed or a cap costs one GET each instead of one
    /// fleet scan each, which on a hundred nodes was a hundred GETs per
    /// queued activation at the moment the bucket was already busiest. A
    /// stale sample makes this reader the refresher, so the scan still
    /// happens once per interval whoever asks first. Follower recruitment
    /// stays on the direct read: it is bounded by eviction events, and the
    /// store operations a shared read adds inside the maintenance tick shift
    /// every scripted fault ordinal in the generative S3 worlds.
    pub async fn read_shared_capacity_view(&self) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        self.read_shared_capacity_peers(self.fleet_sample_ms).await
    }

    /// Read the periodic fleet sample shared by balancing and format checks.
    /// One conditional claim admits a refresher; other nodes read its result.
    /// This bounds periodic lease GETs to one fleet scan instead of one scan
    /// per node. Placement, readiness and lease authority use direct reads.
    /// An unavailable sample is an error, never permission to use stale data
    /// or fall back to a fleet scan on every reader.
    ///
    /// Returns the instant the sample was taken with the peers. A caller
    /// judges lease expiry at that instant, not at its own clock: the copied
    /// leases age while the real nodes keep renewing, and nodes started
    /// together renew in lock-step, so a view a few seconds old shows every
    /// lease dead in the same second. On the 2026-09-05 fleet a reader that
    /// judged at its own clock closed its format gate on a third of its
    /// ticks and skipped balancing on them.
    pub async fn read_shared_capacity_peers(
        &self,
        sample_ms: u64,
    ) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        anyhow::ensure!(sample_ms > 0, "the fleet sample interval must be positive");
        // Two attempts: a node that loses the claim race re-reads once, so it
        // takes the winner's previous view or result instead of reporting the
        // sample unavailable. Ticks on nodes started together stay aligned
        // for hours, so the race is the common case, not the exception: on
        // the 2026-09-05 fleet two of three nodes lost it every other tick
        // and closed their format gate each time.
        for attempt in 0..2 {
            match self.read_or_claim_capacity_sample(sample_ms).await? {
                Some(peers) => return Ok(peers),
                None if attempt == 0 => continue,
                None => anyhow::bail!("another node claimed the fleet sample refresh"),
            }
        }
        unreachable!("the attempt loop returns or bails")
    }

    /// One pass of `read_shared_capacity_peers`: `Ok(None)` when another
    /// node won the claim in the same instant.
    async fn read_or_claim_capacity_sample(
        &self,
        sample_ms: u64,
    ) -> anyhow::Result<Option<(u64, Vec<CapacityPeer>)>> {
        let current = load_json::<CapacitySampleWire>(&self.bucket, CAPACITY_SAMPLE_KEY).await?;
        let now = now_ms();
        let (token, previous) = match current {
            Some((CapacitySampleWire::Ready(sample), _))
                if sample.age_ms(now).is_some_and(|age| age < sample_ms) =>
            {
                return sample.taken().map(Some);
            }
            Some((
                CapacitySampleWire::Refreshing {
                    expires_ms,
                    previous,
                },
                _,
            )) if expires_ms > now => {
                // A tick that lands inside a refresh keeps the sample the
                // refresh replaces. Nodes started together tick in one
                // cluster, so a sample the cluster found fresh at 4.9 s sits
                // until the next cluster at 9.9 s, and the view the claim
                // then carries is already two intervals old; readers in that
                // cluster keep it while it is younger than three. Past that
                // a stalled refresher cannot keep granting format permission
                // from an old membership. On the 2026-09-05 fleet a
                // two-interval bound failed about one tick a minute on the
                // nodes that never won the claim. `capacity_claim_ms` retires
                // the claim at the same bound, so a reader that refuses this
                // sample can take the claim over instead of waiting.
                return match previous {
                    Some(sample)
                        if sample
                            .age_ms(now)
                            .is_some_and(|age| age < CAPACITY_PREVIOUS_INTERVALS * sample_ms) =>
                    {
                        sample.taken().map(Some)
                    }
                    _ => anyhow::bail!("the fleet sample is being refreshed"),
                };
            }
            Some((CapacitySampleWire::Ready(sample), token)) => (Some(token), Some(sample)),
            Some((CapacitySampleWire::Refreshing { previous, .. }, token)) => {
                (Some(token), previous)
            }
            None => (None, None),
        };
        let expires_ms = now.saturating_add(capacity_claim_ms(sample_ms));
        let claim = CapacitySampleWire::Refreshing {
            expires_ms,
            previous: previous.clone(),
        };
        let Some(claim_token) = self
            .bucket
            .put_cas(
                CAPACITY_SAMPLE_KEY,
                serde_json::to_vec(&claim)?,
                token.as_deref(),
            )
            .await?
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            now_ms() < expires_ms,
            "the fleet sample refresh claim expired"
        );

        // Stamp before the listing, not after the GETs: slow I/O must not
        // turn an old membership view into a newly fresh format permission.
        let started_ms = now_ms();
        // An empty scan is a lost fleet, never an empty one. The refresher is
        // itself a live member, so its own record is always there to read, and
        // a scan that returns nothing means the listing did not answer for the
        // prefix rather than that the fleet has no nodes. Published as a fresh
        // sample the empty result is worse than no sample at all: every reader
        // believes it for a whole interval, a node at its residency cap finds
        // no peer with room, and it sheds a live resident for a placement a
        // peer would have taken -- which leaves that cell unowned with its
        // epoch retained. Fail the refresh instead, which restores the
        // previous sample under the claim and makes the next reader scan
        // again at once.
        let scan = self.read_capacity_lease_bodies().await.and_then(|leases| {
            anyhow::ensure!(
                !leases.is_empty(),
                "the fleet sample scan found no live node lease",
            );
            Ok(leases)
        });
        let leases = match scan {
            Ok(leases) => leases,
            Err(error) => {
                // Give the previous sample back under the claim. The next
                // reader then claims again at once instead of every node
                // waiting out the claim with a closed gate.
                if let Some(previous) = previous {
                    let restored = CapacitySampleWire::Ready(previous);
                    let _ = self
                        .bucket
                        .put_cas(
                            CAPACITY_SAMPLE_KEY,
                            serde_json::to_vec(&restored)?,
                            Some(&claim_token),
                        )
                        .await;
                }
                return Err(error);
            }
        };
        let sample = CapacitySample { started_ms, leases };
        // An expired refresher can finish after its successor. Matching the
        // claim token prevents it from overwriting that successor's sample.
        self.bucket
            .put_cas(
                CAPACITY_SAMPLE_KEY,
                serde_json::to_vec(&CapacitySampleWire::Ready(sample.clone()))?,
                Some(&claim_token),
            )
            .await?
            .context("the fleet sample refresh claim was replaced")?;
        let now = now_ms();
        anyhow::ensure!(
            now < expires_ms && sample.age_ms(now).is_some_and(|age| age < sample_ms),
            "the fleet sample expired during refresh",
        );
        tracing::info!(
            event = "fleet_sample_refreshed",
            leases = sample.leases.len(),
            elapsed_ms = now.saturating_sub(started_ms),
            "refreshed the shared fleet sample"
        );
        sample.taken().map(Some)
    }

    /// Publish a cell as unowned, keeping its epoch.
    ///
    /// Read-then-conditional-write, because the release is only safe against
    /// the exact record this node wrote: a takeover in the meantime means the
    /// cell is someone else's now, and blanking it would strip a live owner's
    /// claim. Rejection is an ordinary outcome, not an error -- the record
    /// keeps naming whoever it names, and nothing was lost.
    /// Verify `(cell, epoch)` ownership using a lightweight `HEAD` against the
    /// ETag/generation token returned by our `cas_owner` when available.
    /// Returns `Ok(Some(true))` when the token still matches (linearizable
    /// proof that `own.json` has not changed since we claimed `(self.node,
    /// epoch)`), or `Ok(None)` when the caller should fall back to `read_owner`
    /// (`GET`) for a full verdict and diagnostic.
    pub async fn verify_owner_head(&self, cell: &str, epoch: u64) -> anyhow::Result<Option<bool>> {
        let expected = self
            .claimed_etags
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned();
        let Some(expected) = expected else {
            return Ok(None);
        };
        let key = format!("cells/{cell}/own.json");
        match self.bucket.head(&key).await? {
            Some((_, token)) if token == expected => Ok(Some(true)),
            _ => {
                self.claimed_etags
                    .lock()
                    .unwrap()
                    .remove(&(cell.to_string(), epoch));
                Ok(None)
            }
        }
    }

    pub async fn release_owner(&self, cell: &str, epoch: u64) -> anyhow::Result<CasOutcome> {
        let key = format!("cells/{cell}/own.json");
        let body = serde_json::to_vec(&OwnerWire { node: "", epoch })?;
        let cached = self
            .claimed_etags
            .lock()
            .unwrap()
            .remove(&(cell.to_string(), epoch));
        if let Some(expected) = cached {
            return match self.bucket.put_cas(&key, body, Some(&expected)).await? {
                Some(_) => Ok(CasOutcome::Applied),
                None => Ok(CasOutcome::Rejected),
            };
        }
        let Some(current) = self.read_owner(cell).await? else {
            return Ok(CasOutcome::Rejected);
        };
        if current.node.as_deref() != Some(self.node.as_str()) || current.epoch != epoch {
            return Ok(CasOutcome::Rejected);
        }
        match self.bucket.put_cas(&key, body, Some(&current.etag)).await? {
            Some(_) => Ok(CasOutcome::Applied),
            None => Ok(CasOutcome::Rejected),
        }
    }

    pub async fn cas_owner(
        &self,
        cell: &str,
        guard: CasGuard,
        epoch: u64,
    ) -> anyhow::Result<CasOutcome> {
        let key = format!("cells/{cell}/own.json");
        let body = serde_json::to_vec(&OwnerWire {
            node: &self.node,
            epoch,
        })?;
        let etag = match &guard {
            CasGuard::Absent => None,
            CasGuard::Match(etag) => Some(etag.as_str()),
        };
        match self.bucket.put_cas(&key, body, etag).await? {
            Some(token) => {
                let mut claimed = self.claimed_etags.lock().unwrap();
                if claimed.len() >= 32_768 {
                    claimed.clear();
                    claimed.shrink_to(4096);
                }
                claimed.insert((cell.to_string(), epoch), token);
                Ok(CasOutcome::Applied)
            }
            None => Ok(CasOutcome::Rejected),
        }
    }

    pub async fn cas_node_lease(
        &self,
        guard: CasGuard,
        record: &NodeLeaseRecord,
        stamped: &mut Option<cello_logic::log_tier::LogState>,
    ) -> Result<LeaseCasOutcome, LeaseCasError> {
        // Both guards below stop the attempt before the transport, so the
        // record in the store is untouched and the core needs no readback
        // to learn that.
        if self.probe_public_key.is_empty() {
            return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                "refusing to publish a node lease without a signed-probe key"
            )));
        }
        let key = format!("nodes/{}.json", self.node);
        // Snapshot the folded log ONCE, before serialization: the applied
        // notification below reports THIS seq — the identity of the body
        // that landed — never a re-read of the slot.
        let (log_seq, log) = self.own_log.lock().unwrap().clone();
        // Report the stamp through the out-parameter, synchronously,
        // before the first await: a caller that times this future out
        // still learns what the possibly-landed body carried.
        *stamped = log_state_from_wire(&log);
        let body = serde_json::to_vec(&NodeLeaseWire {
            node: record.node.clone(),
            expires_ms: record.expires_ms,
            addr: record.addr.clone(),
            probe_public_key: self.probe_public_key.clone(),
            peer_protocol: record.peer_protocol,
            paced_handoff: true,
            // Part 2, after 2026-10-01: delete this line. Every reader since
            // part 1 falls back to `probe_public_key`, which is the same
            // value. See the field's doc on `NodeLeaseWire`.
            generation: record.generation.clone(),
            // What this node is actually serving, stamped at serialization
            // like the folded log above. The core never sees it: `load_node_lease`
            // maps the wire to a record without this field, so no core
            // readback comparison can trip on an adoption racing a renewal.
            serving: self.serving.lock().unwrap().clone(),
            load: self.process_load(),
            // The CORE's lease writes carry the folded log through
            // UNCHANGED: the full object lives in own_log, written only by
            // the log tier's own core-mediated updates.
            log,
        })
        .map_err(|error| LeaseCasError::NotCommitted(error.into()))?;
        let etag = match &guard {
            CasGuard::Absent => None,
            CasGuard::Match(etag) => Some(etag.as_str()),
        };
        let started_us = lease_request_started_us();
        let written = self.lease_bucket.put_cas_verdict(&key, body, etag).await;
        log_lease_request(
            "node_lease_write",
            format_args!("{key}"),
            self.lease_bucket.scheme(),
            started_us,
            match &written {
                Ok(crate::bucket::CasPut::Applied(_)) => LeaseRequestOutcome::Applied,
                Ok(crate::bucket::CasPut::Rejected { conflict }) => LeaseRequestOutcome::Rejected {
                    conflict: *conflict,
                },
                Err(error) => LeaseRequestOutcome::Error(error),
            },
        );
        // A clean 412/409 arrives as `Rejected`, so every failure left here
        // either carries a store answer that proves no object was written,
        // or describes a write that can have committed.
        let applied = written.map_err(|error| {
            if crate::bucket::cas_write_did_not_commit(&error) {
                LeaseCasError::NotCommitted(error)
            } else {
                LeaseCasError::Ambiguous(error)
            }
        })?;
        match applied {
            crate::bucket::CasPut::Applied(etag) => {
                let _ = self.applied.send((etag.clone(), log_seq));
                Ok(LeaseCasOutcome::Applied { etag })
            }
            // A 409-style conflict keeps the attempted guard: the core
            // retries it unchanged instead of spending a readback on an
            // ETag it already holds (upstream #239).
            crate::bucket::CasPut::Rejected { conflict: true } => Ok(LeaseCasOutcome::Conflict),
            crate::bucket::CasPut::Rejected { conflict: false } => Ok(LeaseCasOutcome::Rejected),
        }
    }

    fn process_load(&self) -> NodeLoadWire {
        process_load(&self.live)
    }
}

impl BucketOwnership {
    /// Replace the folded log object the next lease write carries and
    /// return its publish seq. The caller nudges a renewal and awaits
    /// `applied_log` reaching that seq; the store never initiates writes.
    pub(crate) fn set_own_log(&self, log: Option<NodeLogWire>) -> u64 {
        let mut slot = self.own_log.lock().unwrap();
        slot.0 += 1;
        slot.1 = log;
        slot.0
    }

    /// Record the deployment this node is actually serving. The next lease
    /// write stamps it into the `serving` field; the caller (the pointer
    /// watcher after an adoption, boot for the first generation) then nudges
    /// a renewal so the adopted version becomes durable promptly. Unlike the
    /// folded log this carries no publish sequence: it is advisory node
    /// state, never authority, so a renewal that races an adoption simply
    /// carries whichever identity was current when it serialized.
    pub fn set_serving_identity(&self, identity: ServingIdentity) {
        *self.serving.lock().unwrap() = Some(identity);
    }

    #[cfg(test)]
    pub(crate) fn serving_identity(&self) -> Option<ServingIdentity> {
        self.serving.lock().unwrap().clone()
    }

    pub(crate) fn own_log(&self) -> Option<NodeLogWire> {
        self.own_log.lock().unwrap().1.clone()
    }

    pub(crate) fn applied_log(&self) -> tokio::sync::watch::Receiver<(String, u64)> {
        self.applied.subscribe()
    }
}

/// The class of a completed node-lease store request.
///
/// A fence names the lease state the core observed, not the store request
/// that produced it. A removed record, a replaced record and a failed read
/// are three different operator problems, so the class has to survive to the
/// log line.
enum LeaseRequestOutcome<'a> {
    Found {
        generation: &'a str,
    },
    Missing,
    Applied,
    /// A clean CAS rejection; `conflict` is the transient 409 kind that a
    /// same-guard retry may clear (upstream #239).
    Rejected {
        conflict: bool,
    },
    Error(&'a anyhow::Error),
}

impl LeaseRequestOutcome<'_> {
    fn class(&self) -> &'static str {
        match self {
            Self::Found { .. } => "found",
            Self::Missing => "missing",
            Self::Applied => "applied",
            Self::Rejected { .. } => "rejected",
            Self::Error(_) => "error",
        }
    }
}

/// Sample the domain clock only when the `store` target is on.
///
/// The lease path runs a few requests per TTL, so the sample is not a
/// throughput concern. It is a determinism concern: an unconditional clock
/// read in the adapter is an execution-domain effect that the simulator would
/// have to account for on every run, including the runs that never log.
fn lease_request_started_us() -> Option<u64> {
    lease_request_logging_on().then(crate::asyncrt::mono_us)
}

fn lease_request_logging_on() -> bool {
    tracing::enabled!(target: "store", tracing::Level::DEBUG)
}

/// Report one completed node-lease store request on the opt-in `store` target.
///
/// The target is off under the default `info` filter, and
/// `RUST_LOG=cello=info,store=debug` turns it on. A dedicated target rather
/// than a `CELLO_*` variable keeps the switch on the mechanism operators
/// already use for the `timing` target, so this adds no configuration surface.
fn log_lease_request(
    event: &'static str,
    key: std::fmt::Arguments<'_>,
    scheme: &str,
    started_us: Option<u64>,
    outcome: LeaseRequestOutcome<'_>,
) {
    let Some(started_us) = started_us else {
        return;
    };
    // The full chain, because the class an operator needs is usually in a
    // source: a 403 and a connection reset both arrive as a read error.
    let error = match &outcome {
        LeaseRequestOutcome::Error(error) => Some(format!("{error:#}")),
        _ => None,
    };
    tracing::debug!(
        target: "store",
        event,
        outcome = outcome.class(),
        key = %key,
        scheme,
        duration_us = crate::asyncrt::mono_us().saturating_sub(started_us),
        generation = match &outcome {
            LeaseRequestOutcome::Found { generation } => Some(*generation),
            _ => None,
        },
        conflict = match &outcome {
            LeaseRequestOutcome::Rejected { conflict } => Some(*conflict),
            _ => None,
        },
        error = error.as_deref(),
        "node lease store request completed"
    );
}

pub(crate) async fn load_node_lease(
    bucket: &Bucket,
    owner: &str,
) -> anyhow::Result<Option<NodeLeaseRecord>> {
    let key = format!("nodes/{owner}.json");
    Ok(load_json::<NodeLeaseWire>(bucket, &key)
        .await?
        .map(|(lease, etag)| NodeLeaseRecord {
            log_state: log_state_from_wire(&lease.log),
            node: lease.node,
            addr: lease.addr,
            expires_ms: lease.expires_ms,
            peer_protocol: lease.peer_protocol,
            generation: lease.generation,
            etag,
        }))
}

/// The running containers of `class` on every fleet node except
/// `exclude_node`, summed from the shared capacity sample. The caller adds
/// its own live count, which the sample may not carry yet, so a node always
/// sees its own containers. One read of the sample, no per-node fetch: the
/// sample already holds every lease body. Best effort, and at most one
/// refresh interval stale, so two nodes starting the same class at once can
/// briefly exceed `max_instances` and converge on the next refresh, which
/// the container design accepts. A missing or unreadable sample counts no
/// peers.
pub async fn fleet_class_instances(bucket: &Bucket, class: &str, exclude_node: &str) -> u64 {
    let sample = match load_json::<CapacitySampleWire>(bucket, CAPACITY_SAMPLE_KEY).await {
        Ok(Some((CapacitySampleWire::Ready(sample), _))) => sample,
        // A reader inside a refresh window counts the displaced sample.
        Ok(Some((
            CapacitySampleWire::Refreshing {
                previous: Some(previous),
                ..
            },
            _,
        ))) => previous,
        _ => return 0,
    };
    sample
        .leases
        .iter()
        .filter_map(|lease| serde_json::from_str::<NodeLeaseWire>(lease.get()).ok())
        .filter(|lease| lease.node != exclude_node)
        .filter_map(|lease| lease.load.container_instances.get(class).copied())
        .sum()
}

async fn load_json<T: for<'de> Deserialize<'de>>(
    bucket: &Bucket,
    key: &str,
) -> anyhow::Result<Option<(T, String)>> {
    let Some((bytes, etag)) = bucket.get(key).await? else {
        return Ok(None);
    };
    let value = serde_json::from_slice(&bytes)
        .with_context(|| format!("decode {}://{}/{key}", bucket.scheme(), bucket.name))?;
    Ok(Some((value, etag)))
}

fn owned_cells(live: &LiveLoad) -> Option<usize> {
    live.ownership_confirmed
        .load(Ordering::Relaxed)
        .then(|| live.owned_cells.load(Ordering::Relaxed))
}

fn placement_weight(live: &LiveLoad) -> Option<u64> {
    let weight = live.placement_weight.load(Ordering::Relaxed);
    (weight > 0).then_some(weight)
}

/// Build the node load record from live counters and stored resource values.
/// `/state` uses this record for `node_load`, and reports raw memory separately.
pub(crate) fn process_load(live: &LiveLoad) -> NodeLoadWire {
    // One stored sample for both numbers. Resampling RSS here would pair two
    // instants and report allocator retention that never occurred.
    let sample = live.sample();
    // A 1-byte floor is the sentinel before a sample or on a platform without /proc.
    // Both numbers take it, so the in-use figure can never read as zero beside
    // a real resident set size.
    let rss_bytes = sample.rss_bytes.max(1);
    let in_use_bytes = sample.in_use_bytes.max(1).min(rss_bytes);

    let load = NodeLoadWire {
        // Version the whole record, including live counters. Reusing the resource
        // sample's time would retain peers' capacity reservations across renewals.
        sampled_ms: now_ms(),
        owned_cells: owned_cells(live),
        placement_weight: placement_weight(live),
        bucket_format: Some(cello_logic::format::BUCKET_FORMAT),
        rss_bytes,
        in_use_bytes: Some(in_use_bytes),
        cgroup_working_set_bytes: sample.cgroup_working_set_bytes,
        cgroup_current_bytes: sample.cgroup_current_bytes,
        open_fds: sample.open_fds,
        fd_limit: sample.fd_limit,
        cpu_percent_x100: sample.cpu_percent_x100,
        resident_cells: live.resident_cells.load(Ordering::Relaxed),
        host_websockets: live.host_websockets.load(Ordering::Relaxed),
        pressured: live.pressured.load(Ordering::Relaxed),
        memory_headroom: Some(live.memory_headroom.load(Ordering::Relaxed)),
        shed_cells: live.shed_cells.load(Ordering::Relaxed),
        restoring: live.restoring.load(Ordering::Relaxed),
        rebalance_paused: Some(live.rebalance_paused.load(Ordering::Relaxed)),
        draining: Some(live.draining.load(Ordering::Relaxed)),
        // Published each renewal, so a peer sees a start or stop within a
        // renewal and a sample refresh. Empty on a node with no engine.
        container_instances: crate::container::running_instances_by_class(),
    };
    // Boot self-check on the assembled record, not the constant: a future
    // refactor that drops or mistypes the stamp must fail loudly (before
    // the first lease publish) instead of silently closing the fleet gate.
    cello_logic::format::assert_published_bucket_format(load.bucket_format);
    load
}

#[cfg(test)]
mod serving_version_tests {
    use super::*;

    fn identity(version: &str) -> ServingIdentity {
        ServingIdentity {
            script_name: Some("app".to_string()),
            version: version.to_string(),
            prefix: format!("deploy/app/{version}"),
            components: None,
        }
    }

    fn lease(serving: Option<ServingIdentity>) -> NodeLeaseWire {
        NodeLeaseWire {
            node: "n1".to_string(),
            expires_ms: now_ms() + 3_600_000,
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

    #[test]
    fn serving_identity_survives_a_lease_round_trip() {
        let body =
            serde_json::to_vec(&lease(Some(identity("aaaaaaaaaaaaaaaa")))).expect("lease encodes");
        let decoded: NodeLeaseWire = serde_json::from_slice(&body).expect("lease decodes");
        assert_eq!(decoded.serving, Some(identity("aaaaaaaaaaaaaaaa")));
    }

    /// A record an older release wrote carries no `serving` key. It must
    /// still decode, reporting unknown rather than failing — or worse,
    /// inheriting the pointer's version.
    #[test]
    fn legacy_lease_without_serving_reads_unknown() {
        let body = serde_json::json!({
            "node": "n1",
            "expires_ms": now_ms() + 3_600_000,
            "addr": "127.0.0.1:9",
            "probe_public_key": "probe",
            "peer_protocol": 1,
            "paced_handoff": true,
            "ownership_index_generation": "gen1",
            "load": {
                "sampled_ms": 1,
                "resident_cells": 0,
                "host_websockets": 0,
                "rss_bytes": 1,
                "cpu_percent_x100": 0,
                "open_fds": 0,
                "fd_limit": 0,
                "pressured": false,
                "shed_cells": 0,
            },
        });
        let decoded: NodeLeaseWire = serde_json::from_value(body).expect("legacy lease decodes");
        assert_eq!(decoded.serving, None);
        assert_eq!(decoded.generation, "gen1");
    }

    /// The other direction of mixed-version safety: an old reader whose
    /// shape has no `serving` field must still decode a new writer's body.
    /// The lease wire carries no `deny_unknown_fields`, so this is a
    /// structural guarantee, not a convention.
    #[test]
    fn new_writer_body_still_decodes_without_a_serving_field() {
        #[derive(serde::Deserialize)]
        struct LegacyLease {
            node: String,
        }
        let body =
            serde_json::to_vec(&lease(Some(identity("aaaaaaaaaaaaaaaa")))).expect("lease encodes");
        assert!(String::from_utf8_lossy(&body).contains("\"serving\""));
        let decoded: LegacyLease = serde_json::from_slice(&body).expect("legacy shape decodes");
        assert_eq!(decoded.node, "n1");
    }

    fn lease_record() -> NodeLeaseRecord {
        NodeLeaseRecord {
            node: "n1".to_string(),
            addr: "127.0.0.1:9".to_string(),
            expires_ms: now_ms() + 3_600_000,
            peer_protocol: 1,
            generation: "gen1".to_string(),
            log_state: None,
            etag: String::new(),
        }
    }

    async fn written_serving(bucket: &crate::bucket::Bucket) -> serde_json::Value {
        let (body, _) = bucket
            .get("nodes/n1.json")
            .await
            .expect("lease reads")
            .expect("lease present");
        serde_json::from_slice(&body).expect("lease body is JSON")
    }

    /// The shell stamps the adopted identity at serialization: after an
    /// adoption the next renewal carries the new version without waiting
    /// for any core change.
    #[tokio::test]
    async fn lease_write_stamps_the_adopted_identity() {
        let bucket = crate::bucket::Bucket::for_test();
        let ownership = BucketOwnership::new(
            bucket.clone(),
            bucket,
            "n1".to_string(),
            "probe".to_string(),
        );
        ownership.set_serving_identity(identity("bbbbbbbbbbbbbbbb"));
        let mut stamped = None;
        let outcome = ownership
            .cas_node_lease(CasGuard::Absent, &lease_record(), &mut stamped)
            .await
            .expect("lease CAS applies");
        assert!(matches!(outcome, LeaseCasOutcome::Applied { .. }));
        let body = written_serving(&ownership.lease_bucket).await;
        assert_eq!(body["serving"]["version"], "bbbbbbbbbbbbbbbb");
        assert_eq!(body["serving"]["script_name"], "app");
        // The core record is untouched: serving is shell-stamped state, not
        // authority, so no core readback comparison can trip on it.
        assert_eq!(
            ownership.serving_identity(),
            Some(identity("bbbbbbbbbbbbbbbb"))
        );
    }

    /// Before any adoption the writer omits the field entirely, so the body
    /// keeps the legacy shape byte for byte.
    #[tokio::test]
    async fn lease_write_without_adoption_omits_serving() {
        let bucket = crate::bucket::Bucket::for_test();
        let ownership = BucketOwnership::new(
            bucket.clone(),
            bucket,
            "n1".to_string(),
            "probe".to_string(),
        );
        let mut stamped = None;
        ownership
            .cas_node_lease(CasGuard::Absent, &lease_record(), &mut stamped)
            .await
            .expect("lease CAS applies");
        let body = written_serving(&ownership.lease_bucket).await;
        assert!(
            body.get("serving").is_none(),
            "no serving key before adoption"
        );
    }

    #[test]
    fn minted_unique_id_is_one_shot_and_bounded() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let hex = "a".repeat(64);
            let cell = format!("Agent:{hex}");
            assert!(take_minted_unique_cell(&cell).is_none());
            note_minted_unique_id(&hex);
            assert!(
                take_minted_unique_cell(&cell).is_some(),
                "first cold claim consumes the minted-ID fast path"
            );
            assert!(
                take_minted_unique_cell(&cell).is_none(),
                "second claim must re-enable the orphan-LTX guard"
            );
            // Malformed or non-64-hex ids are never accepted.
            note_minted_unique_id("short");
            assert!(take_minted_unique_cell("Agent:short").is_none());

            // Expired mint proof is rejected even if never consumed.
            let mut ids = MintedUniqueIds::default();
            ids.insert(hex.clone(), 1_000);
            assert!(ids.take(&hex, 1_000 + MINTED_UNIQUE_TTL_MS + 1).is_none());
        });
    }

    #[test]
    fn skip_orphan_ltx_check_bypasses_listing_only_when_opted_in_or_minted() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let hex_named = "b".repeat(64);
            let cell_named = format!("Agent:{hex_named}");
            bucket
                .put(
                    &format!("cells/{cell_named}/ltx/e1/00000001-00000001.ltx"),
                    vec![1, 2, 3],
                )
                .await
                .expect("seed orphan ltx");

            // Default: refuses when own.json is missing next to existing LTX.
            let default_owner = crate::actor::Ownership::Bucket(Arc::new(BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe".to_string(),
            )));
            assert!(
                default_owner
                    .read_owner_for_claim(&cell_named)
                    .await
                    .is_err(),
                "default must refuse orphaned LTX"
            );

            // Opt-in flag skips the listing and returns Ok(None).
            let opted_in = crate::actor::Ownership::Bucket(Arc::new(
                BucketOwnership::new(
                    bucket.clone(),
                    bucket.clone(),
                    "n1".to_string(),
                    "probe".to_string(),
                )
                .with_skip_orphan_ltx_check(true),
            ));
            assert!(opted_in
                .read_owner_for_claim(&cell_named)
                .await
                .expect("opt-in skips orphan check")
                .is_none());

            // Minted unique ID skips the check once, then falls back to the guard.
            let hex_minted = "c".repeat(64);
            let cell_minted = format!("Agent:{hex_minted}");
            note_minted_unique_id(&hex_minted);
            assert!(default_owner
                .read_owner_for_claim(&cell_minted)
                .await
                .expect("fresh minted unique ID skips listing")
                .is_none());
            // If LTX later appears without own.json, the one-shot token is already
            // consumed, so the orphan guard refuses cleanly.
            bucket
                .put(
                    &format!("cells/{cell_minted}/ltx/e1/00000001-00000001.ltx"),
                    vec![1, 2, 3],
                )
                .await
                .expect("seed orphan ltx for minted cell");
            assert!(
                default_owner
                    .read_owner_for_claim(&cell_minted)
                    .await
                    .is_err(),
                "second cold claim after token consumption must check orphan LTX"
            );
        });
    }

    /// A minted `newUniqueId()` claim does not list the LTX prefix at claim
    /// time: the read already consumed the proof and skipped the listing, and
    /// paying it again would hand every minted cold create the LIST the fast
    /// path exists to save. A fresh CSPRNG id cannot own orphaned LTX, so the
    /// claim honours the proof even when the bucket holds some.
    #[test]
    fn a_minted_claim_skips_the_claim_time_list() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let ownership = crate::actor::Ownership::Bucket(Arc::new(BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe".to_string(),
            )));
            let hex = "d".repeat(64);
            let cell = format!("Agent:{hex}");
            bucket
                .put(
                    &format!("cells/{cell}/ltx/e1/0000000000000001-0000000000000001.ltx"),
                    vec![1, 2, 3],
                )
                .await
                .expect("the LTX lands");
            note_minted_unique_id(&hex);
            assert!(
                ownership
                    .read_owner_for_claim(&cell)
                    .await
                    .expect("the read answers")
                    .is_none(),
                "a minted id skips the read's listing"
            );
            let outcome = ownership
                .cas_owner(&cell, CasGuard::Absent, 1)
                .await
                .expect("the claim answers");
            assert_eq!(outcome, CasOutcome::Applied);
            assert!(
                bucket
                    .get(&format!("cells/{cell}/own.json"))
                    .await
                    .expect("a read")
                    .is_some(),
                "the minted claim landed"
            );
        });
    }

    /// The operator opt-out skips the claim's listing as it skips the read's.
    #[test]
    fn a_claim_with_the_orphan_opt_in_skips_the_list() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let ownership = crate::actor::Ownership::Bucket(Arc::new(
                BucketOwnership::new(
                    bucket.clone(),
                    bucket.clone(),
                    "n1".to_string(),
                    "probe".to_string(),
                )
                .with_skip_orphan_ltx_check(true),
            ));
            bucket
                .put(
                    "cells/do:opt/ltx/e1/0000000000000001-0000000000000001.ltx",
                    vec![1, 2, 3],
                )
                .await
                .expect("the LTX lands");
            let outcome = ownership
                .cas_owner("do:opt", CasGuard::Absent, 1)
                .await
                .expect("the claim answers");
            assert_eq!(outcome, CasOutcome::Applied);
        });
    }

    /// A claim that stalled between its read and its CAS loses the minted
    /// shortcut: the proof is stale, so the claim lists and refuses.
    #[test]
    fn a_stale_minted_proof_lists_before_claiming() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let ownership = crate::actor::Ownership::Bucket(Arc::new(BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe".to_string(),
            )));
            let hex = "e".repeat(64);
            let cell = format!("Agent:{hex}");
            bucket
                .put(
                    &format!("cells/{cell}/ltx/e1/0000000000000001-0000000000000001.ltx"),
                    vec![1, 2, 3],
                )
                .await
                .expect("the LTX lands");
            let minted_at = 1_000;
            note_claim_ltx_skip(&cell, minted_at);
            // A claim that reaches the CAS past the proof's lifetime loses it.
            assert!(
                !claim_ltx_skips_check_at(&cell, minted_at + MINTED_UNIQUE_TTL_MS + 1),
                "a proof older than its lifetime is worthless"
            );
            let outcome = ownership
                .cas_owner(&cell, CasGuard::Absent, 1)
                .await
                .expect("the claim answers");
            assert_eq!(
                outcome,
                CasOutcome::Rejected,
                "a stale minted proof pays the listing and refuses"
            );
        });
    }

    /// A first claim does not land over a lost owner record. The core claims
    /// from an owner read that found neither a record nor LTX, and it may act
    /// on that read long after it: by then another node may have claimed the
    /// cell, shipped LTX and lost the record. The claim must be refused and
    /// leave the record missing (meln1k/cellDST ce9f84c).
    #[test]
    fn a_first_claim_does_not_land_over_a_lost_record() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let ownership = crate::actor::Ownership::Bucket(Arc::new(BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe".to_string(),
            )));
            // What another node's epoch left once its record was lost.
            bucket
                .put(
                    "cells/do:c0/ltx/e1/0000000000000001-0000000000000001.ltx",
                    vec![1, 2, 3],
                )
                .await
                .expect("the LTX lands");
            let outcome = ownership
                .cas_owner("do:c0", CasGuard::Absent, 1)
                .await
                .expect("the claim check answers");
            assert_eq!(outcome, CasOutcome::Rejected);
            assert!(
                bucket
                    .get("cells/do:c0/own.json")
                    .await
                    .expect("a read")
                    .is_none(),
                "the claim wrote a record over a lost one"
            );
        });
    }

    #[test]
    fn read_node_lease_coalesces_concurrent_reads_and_stays_fresh() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let ownership = Arc::new(BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe".to_string(),
            ));
            let wire = NodeLeaseWire {
                node: "n2".to_string(),
                expires_ms: now_ms() + 30_000,
                addr: "127.0.0.1:9002".to_string(),
                probe_public_key: "pk2".to_string(),
                peer_protocol: 1,
                paced_handoff: false,
                generation: "g1".to_string(),
                serving: None,
                log: None,
                load: Default::default(),
            };
            bucket
                .put("nodes/n2.json", serde_json::to_vec(&wire).unwrap())
                .await
                .expect("seed lease");

            let futs = (0..16).map(|_| {
                let o = ownership.clone();
                async move { o.read_node_lease("n2").await }
            });
            let results = futures_util::future::join_all(futs).await;
            for res in results {
                let lease = res.expect("ok").expect("present");
                assert_eq!(lease.generation, "g1");
            }

            // Subsequent update must be observed immediately (no stale cache).
            let wire2 = NodeLeaseWire {
                generation: "g2".to_string(),
                ..wire
            };
            bucket
                .put("nodes/n2.json", serde_json::to_vec(&wire2).unwrap())
                .await
                .expect("update lease");
            let fresh = ownership
                .read_node_lease("n2")
                .await
                .expect("ok")
                .expect("present");
            assert_eq!(fresh.generation, "g2");
        });
    }

    #[test]
    fn read_node_lease_does_not_reuse_stale_expired_result_for_newer_caller() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let ownership = Arc::new(BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe".to_string(),
            ));
            // Seed a fresh live lease in the bucket (simulating a peer that
            // restarted/renewed after an older GET had already started).
            let live_wire = NodeLeaseWire {
                node: "n2".to_string(),
                expires_ms: now_ms() + 30_000,
                addr: "127.0.0.1:9002".to_string(),
                probe_public_key: "pk2".to_string(),
                peer_protocol: 1,
                paced_handoff: false,
                generation: "g-live".to_string(),
                serving: None,
                log: None,
                load: Default::default(),
            };
            bucket
                .put("nodes/n2.json", serde_json::to_vec(&live_wire).unwrap())
                .await
                .expect("seed live lease");

            // Install an older in-flight GET (`started_seq` strictly before the
            // caller below enters `read_node_lease`).
            let old_seq = NEXT_LEASE_READ_SEQ.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let (tx, rx) = tokio::sync::watch::channel(None);
            ownership.in_flight_leases.lock().unwrap().insert(
                "n2".to_string(),
                InFlightLease {
                    started_seq: old_seq,
                    rx,
                },
            );

            let o = ownership.clone();
            let reader = crate::asyncrt::spawn(async move { o.read_node_lease("n2").await });
            tokio::task::yield_now().await;

            // Remove the old slot and resolve it with an EXPIRED lease record
            // (as an older GET that raced before the renewal would return).
            ownership.in_flight_leases.lock().unwrap().remove("n2");
            let expired = NodeLeaseRecord {
                node: "n2".to_string(),
                expires_ms: 1,
                addr: "127.0.0.1:9002".to_string(),
                peer_protocol: 1,
                generation: "g-expired".to_string(),
                log_state: None,
                etag: String::new(),
            };
            let _ = tx.send(Some(Ok(Some(expired))));

            let got = reader
                .await
                .expect("join")
                .expect("ok")
                .expect("fresh live lease");
            assert_eq!(
                got.generation, "g-live",
                "newer caller must not reuse an older GET's expired lease"
            );
        });
    }

    #[test]
    fn verify_owner_head_proves_claimed_epoch_and_invalidates_on_takeover() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = crate::bucket::Bucket::for_test();
            let n1 = BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n1".to_string(),
                "probe1".to_string(),
            );
            let n2 = BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                "n2".to_string(),
                "probe2".to_string(),
            );

            assert_eq!(
                n1.cas_owner("do:c1", CasGuard::Absent, 1).await.unwrap(),
                CasOutcome::Applied
            );
            assert_eq!(
                n1.verify_owner_head("do:c1", 1).await.unwrap(),
                Some(true),
                "HEAD ETag proves ownership without GET"
            );

            // n2 takes over epoch 2; n1's cached ETag must no longer match.
            let current = n2.read_owner("do:c1").await.unwrap().expect("owned");
            assert_eq!(
                n2.cas_owner("do:c1", CasGuard::Match(current.etag), 2)
                    .await
                    .unwrap(),
                CasOutcome::Applied
            );
            assert_eq!(
                n1.verify_owner_head("do:c1", 1).await.unwrap(),
                None,
                "stale ETag falls back after takeover"
            );
            assert_eq!(
                n2.verify_owner_head("do:c1", 2).await.unwrap(),
                Some(true),
                "new owner HEAD ETag proves epoch 2"
            );

            // 1-RTT release_owner using cached ETag succeeds and clears own.json node.
            assert_eq!(
                n2.release_owner("do:c1", 2).await.unwrap(),
                CasOutcome::Applied
            );
            let released = n2.read_owner("do:c1").await.unwrap().expect("released");
            assert_eq!(released.node, None);
            assert_eq!(released.epoch, 2);
            assert_eq!(n2.verify_owner_head("do:c1", 2).await.unwrap(), None);
        });
    }

    #[test]
    fn minted_unique_ids_prunes_expired_and_consumed_entries_from_order() {
        let mut minted = MintedUniqueIds::default();
        for i in 0..200u64 {
            minted.insert(format!("id-{i:04}"), i * 10);
        }
        assert_eq!(minted.entries.len(), 200);
        assert_eq!(minted.order.len(), 200);
        // Consuming the first 50 entries and expiring the next 100 must remove
        // all 150 from BOTH `entries` and `order`.
        for i in 0..50u64 {
            assert!(minted.take(&format!("id-{i:04}"), 500).is_some());
        }
        // Expire entries up to i = 149 (minted_at <= 1490).
        let now = 1490 + MINTED_UNIQUE_TTL_MS + 1;
        minted.prune_expired(now);
        assert_eq!(minted.entries.len(), 50);
        assert_eq!(minted.order.len(), 50);
        // Expire everything remaining: both containers drain completely.
        minted.prune_expired(now + 10_000);
        assert!(minted.entries.is_empty());
        assert!(minted.order.is_empty());

        // Pin one fresh unconsumed ID at the front and churn past the cap
        // (including refreshes) within the 5-second TTL: `order` must stay
        // strictly bounded at `MINTED_UNIQUE_ID_CAP`.
        minted.insert("pinned-fresh".to_string(), 100);
        for i in 0..(MINTED_UNIQUE_ID_CAP + 500) {
            let id = format!("burst-{i}");
            minted.insert(id.clone(), 100);
            assert!(minted.take(&id, 100).is_some());
        }
        assert!(
            minted.order.len() <= MINTED_UNIQUE_ID_CAP,
            "order queue exceeded cap: {}",
            minted.order.len()
        );
    }
}
