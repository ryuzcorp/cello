// Modified by Ryuz Corp (Cello): bucket-posture group commit: BUCKET_FORMAT 3 and the bundle-write gate (0059). bucket-posture group commit: published-format boot self-check (0070).
//! The bucket format a node can read, and the fleet-wide gate that keeps a
//! node from writing what a live peer cannot read.
//!
//! A rolling update runs two releases against one bucket for the length of
//! the rollout. Anything the newer release writes that the older one cannot
//! restore is a cell that goes dark when it fails over to an old node, and a
//! cell that cannot come back on a downgrade. The rule that prevents both is
//! structural: each node publishes the newest format it reads, and a node
//! writes a format only while every live lease reads it.

use crate::CapacityPeer;

/// The newest bucket format this release reads.
///
/// - `1`: every epoch opens with a whole-database snapshot, so a restore
///   reads one epoch. Every release before paged restore reads this.
/// - `2`: an epoch can page in and continue its predecessor's chain from a
///   marker at the cut. A format-1 reader finds no snapshot in that epoch and
///   cannot restore the cell.
/// - `3`: a bucket-posture node may write shared bundle proofs
///   (`log/<node>/bundle/`) proven by a bucket-session node-log record
///   (`log_tier::SessionKind::Bucket`). A format-2 reader decodes the bundle
///   envelope but never looks in a bucket node's bundle prefix, and treats a
///   missing record as proof the bucket is complete — so bundles are written
///   only while [`bucket_bundles_allowed`] holds, never on format alone.
pub const BUCKET_FORMAT: u16 = 3;

/// The minimum bucket format that reads a paged epoch (format 2). The paged-
/// restore gate (`set_paged_fleet`) judges the fleet against this, not against
/// [`BUCKET_FORMAT`]: a format-2 lease reads paged epochs, so a rolling update
/// with a format-2 lease live must keep paging. Sharing the newest-format
/// constant here closed the paged gate for the length of every later rollout —
/// an unrelated feature regressed by a format bump.
pub const PAGED_FORMAT: u16 = 2;

/// The format a lease without the field reads: the releases before the
/// field existed all read format 1.
const FIELDLESS_FORMAT: u16 = 1;

/// Whether every live lease reads `format`, so a node can write it.
///
/// A lease counts while it has not expired, so a crashed old node holds the
/// gate closed for one lease lifetime, which is the same bound its cells
/// wait before a peer takes them over. No live lease at all is `false`: a
/// node that has not seen the fleet does not know who is in it, and the
/// older format is always safe to write.
pub fn fleet_reads(peers: &[CapacityPeer], now_ms: u64, format: u16) -> bool {
    let mut live = peers
        .iter()
        .filter(|peer| peer.expires_ms > now_ms)
        .peekable();
    live.peek().is_some()
        && live.all(|peer| peer.bucket_format.unwrap_or(FIELDLESS_FORMAT) >= format)
}

/// Boot self-check (defence in depth): the lease this binary publishes must
/// advertise the newest bucket format it reads. A binary that advertised
/// less would hold the whole fleet's bundle gate closed — or split it, with
/// some nodes bundling while others cannot read the bundles — so the publish
/// path asserts instead of running degraded. `process_load` (the single
/// stamp point, read before the first lease publish) calls this on the
/// assembled record, not on the constant, so a future refactor that drops
/// or mistypes the stamp fails loudly instead of silently closing the gate.
pub fn assert_published_bucket_format(bucket_format: Option<u16>) {
    assert_eq!(
        bucket_format,
        Some(BUCKET_FORMAT),
        "this binary reads bucket format {BUCKET_FORMAT} but would publish \
         {bucket_format:?}: refusing to run a fleet-split build",
    );
}

#[cfg(test)]
mod bucket_gate_tests {
    use super::*;
    use crate::NodeId;

    const NOW_MS: u64 = 1_800_000_000_000;

    fn peer(node: &str, expires_ms: u64, bucket_format: Option<u16>) -> CapacityPeer {
        CapacityPeer {
            node: NodeId::from(node),
            addr: String::new(),
            expires_ms,
            peer_protocol: 1,
            sampled_ms: NOW_MS,
            owned_cells: None,
            placement_weight: None,
            bucket_format,
            resident_cells: 0,
            host_websockets: 0,
            rss_bytes: 0,
            in_use_bytes: None,
            pressured: false,
            memory_headroom: None,
            restoring: 0,
            paced_handoff: false,
            rebalance_paused: false,
            draining: false,
        }
    }

    #[test]
    fn fleet_reads_respects_format_and_lease_expiry() {
        let live = NOW_MS + 10_000;
        assert!(!fleet_reads(&[], NOW_MS, PAGED_FORMAT));
        assert!(!fleet_reads(
            &[peer("n0", NOW_MS - 1, Some(3))],
            NOW_MS,
            PAGED_FORMAT
        ));
        assert!(fleet_reads(
            &[peer("n0", live, Some(3)), peer("n1", live, Some(2))],
            NOW_MS,
            PAGED_FORMAT
        ));
        assert!(!fleet_reads(
            &[peer("n0", live, Some(3)), peer("n1", live, None)],
            NOW_MS,
            PAGED_FORMAT
        ));
        assert!(fleet_reads(
            &[peer("n0", live, Some(3)), peer("n1", NOW_MS - 1, Some(1))],
            NOW_MS,
            PAGED_FORMAT
        ));
    }

    #[test]
    fn published_format_check_accepts_the_current_format() {
        assert_published_bucket_format(Some(BUCKET_FORMAT));
    }

    #[test]
    #[should_panic(expected = "fleet-split")]
    fn published_format_check_refuses_an_older_advertisement() {
        assert_published_bucket_format(Some(BUCKET_FORMAT - 1));
    }

    /// The boot self-check refuses a missing advertisement for the same
    /// reason: an unstamped lease reads as format 1 to old peers.
    #[test]
    #[should_panic(expected = "fleet-split")]
    fn published_format_check_refuses_a_missing_advertisement() {
        assert_published_bucket_format(None);
    }
}
