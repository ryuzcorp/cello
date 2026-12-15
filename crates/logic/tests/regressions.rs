// Modified by Ryuz Corp (Cello): ported from meln1k/cello: scripted core-bug reproductions (ea471ee, e46a685, 6d61462, 18d3bf9, 9d4c163, 468b456, 01522b3, 65fdb13); shared bucket-posture ownership reads (0056); round-level fence settlement (0062); bucket-posture group commit: live-lease routing pin (0063); renewal readback authority bound (upstream #264); alarm-deadline expiries only renew the watch on a firing (upstream #256); same-guard retry on lease conflicts (upstream #239); storage-poison restart pump (upstream #291); failed start disarms the restored alarm (upstream #276); zero-capacity dead-owner handoff (upstream #263).
//! Scripted reproductions of core bugs the deterministic simulator
//! (`crates/sim`) found. Each drives the core through a minimal shell that
//! answers every effect at once, except the ones a test holds back to
//! recreate the interleaving.
//!
//! `State::validate` runs after every event in debug builds, which is what
//! these tests rely on; they also call it directly so a release build still
//! checks the final state.

use cello_logic::log_tier::{CellCredit, FenceCellSettlement, FenceRoundSettlement, ProofThenRead};
use cello_logic::wake::{AlarmSnapshot, AlarmSource, PublicationId};
use cello_logic::{
    on_event, pressure, CasGuard, CasOutcome, Channel, Config, Effect, Event, Failure,
    LeaseCasOutcome, LocalCell, NodeLeaseRecord, NodeLeaseSpec, OwnerRecord, OwnershipOnEvict,
    Probe, ProofSource, RequestError, RestoreOutcome, State, Timer, WakeHintScope, WebSocketKind,
    RUNTIME_START_DEADLINE_MS,
};
use std::collections::{BTreeMap, VecDeque};

const NOW_MS: u64 = 1_800_000_000_000;
const MONO_MS: u64 = 1_000;
const TTL_MS: u64 = 10_000;

fn config(max_resident: usize) -> Config {
    Config {
        max_resident,
        max_activations: 4,
        max_evictions: 2,
        max_releases: 2,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease: true,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 3_600_000,
        idle_isolate_ms: None,
        idle_evict_ms: None,
        resume_dormant_local: false,
        pressure: pressure::PressureConfig::from_limits(None, Some(0)),
    }
}

/// A shell that completes every effect immediately against an in-memory
/// ownership table, except those `hold` selects, which it keeps unanswered.
struct Shell {
    state: State,
    owners: BTreeMap<String, OwnerRecord>,
    next_etag: u64,
    local_cells: Vec<LocalCell>,
    hold: fn(&Effect) -> bool,
    held: Vec<Effect>,
    timers: Vec<Timer>,
    timer_at_mono: Vec<u64>,
}

impl Shell {
    fn new(max_resident: usize, hold: fn(&Effect) -> bool) -> Self {
        Self::with_config(hold, config(max_resident))
    }

    fn with_config(hold: fn(&Effect) -> bool, config: Config) -> Self {
        Self {
            state: State::new("n0", config),
            owners: BTreeMap::new(),
            next_etag: 1,
            local_cells: Vec::new(),
            hold,
            held: Vec::new(),
            timers: Vec::new(),
            timer_at_mono: Vec::new(),
        }
    }

    fn start(&mut self) {
        self.send(Event::StartNodeLease {
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS,
            spec: NodeLeaseSpec {
                addr: "n0".into(),
                peer_protocol: 1,
                generation: "g1".into(),
                resume_generation: None,
                ttl_ms: TTL_MS,
            },
        });
        assert!(self.state.node_authoritative());
    }

    fn send(&mut self, event: Event) -> Vec<Effect> {
        let mut seen = Vec::new();
        let mut queue = VecDeque::from([event]);
        while let Some(event) = queue.pop_front() {
            for effect in on_event(&mut self.state, event) {
                self.state.validate().expect("state invariant");
                if (self.hold)(&effect) {
                    self.held.push(effect.clone());
                } else if let Some(reply) = self.answer(&effect) {
                    queue.push_back(reply);
                }
                seen.push(effect);
            }
            self.state.validate().expect("state invariant");
        }
        seen
    }

    fn answer(&mut self, effect: &Effect) -> Option<Event> {
        Some(match effect.clone() {
            Effect::ScheduleTimer { timer, at_mono_ms } => {
                self.timers.push(timer);
                self.timer_at_mono.push(at_mono_ms);
                return None;
            }
            Effect::ReadSelfNodeLease { op, .. } => Event::SelfNodeLeaseRead {
                op,
                now_ms: NOW_MS,
                now_mono_ms: MONO_MS,
                result: Ok(None),
            },
            Effect::CasNodeLease { op, .. } => Event::NodeLeaseCasCompleted {
                op,
                now_mono_ms: MONO_MS,
                result: Ok(LeaseCasOutcome::Applied {
                    etag: "lease".into(),
                }),
                stamped_log_state: None,
            },
            // A fleet of one: no peer can take a cell this node cannot hold.
            Effect::ReadCapacityPeers { op, .. } => Event::CapacityPeersRead {
                op,
                now_ms: NOW_MS,
                result: Ok(Vec::new()),
            },
            Effect::ReadLocalCells => Event::LocalCellsRead {
                result: Ok(self.local_cells.clone()),
            },
            Effect::ReadOwner { op, cell } => Event::OwnerRead {
                op,
                now_ms: NOW_MS,
                result: Ok(self.owners.get(&cell).cloned()),
            },
            Effect::CasOwner {
                op, cell, epoch, ..
            } => {
                let etag = self.etag();
                self.owners.insert(
                    cell,
                    OwnerRecord {
                        node: Some("n0".into()),
                        epoch,
                        etag,
                    },
                );
                Event::OwnerCasCompleted {
                    op,
                    result: Ok(CasOutcome::Applied),
                }
            }
            Effect::ReleaseOwner { op, cell, epoch } => {
                let current = self.owners.get(&cell).cloned();
                let applies = current.is_some_and(|record| {
                    record.node.as_deref() == Some("n0") && record.epoch == epoch
                });
                if applies {
                    let etag = self.etag();
                    self.owners.insert(
                        cell,
                        OwnerRecord {
                            node: None,
                            epoch,
                            etag,
                        },
                    );
                }
                Event::OwnerReleased {
                    op,
                    result: Ok(if applies {
                        CasOutcome::Applied
                    } else {
                        CasOutcome::Rejected
                    }),
                }
            }
            Effect::Restore { op, .. } => Event::RestoreCompleted {
                op,
                result: Ok(RestoreOutcome {
                    restored: false,
                    alarm: None,
                }),
            },
            Effect::StartRuntime { op, .. } => Event::RuntimeStarted {
                op,
                isolate: None,
                generation: self.state.current_generation(),
                result: Ok(()),
            },
            Effect::Publish { op, .. } => Event::Published { op, result: Ok(()) },
            Effect::EnsureDurable { op, .. } => Event::DurabilityChecked { op, result: Ok(()) },
            // The bucket-posture ownership read: confirmed exactly when the
            // record still names this node at this epoch, as the shell does.
            Effect::VerifyOwnership { op, cell, epoch } => {
                let owned = self.owners.get(&cell).is_some_and(|record| {
                    record.node.as_deref() == Some("n0") && record.epoch == epoch
                });
                Event::OwnershipVerified {
                    op,
                    result: if owned {
                        Ok(())
                    } else {
                        Err(Failure::Definite)
                    },
                }
            }
            Effect::StopRuntime { op, .. } => Event::RuntimeStopped { op },
            Effect::Complete { .. }
            | Effect::Release { .. }
            | Effect::Halt { .. }
            | Effect::ReconcileWakeEntry { .. }
            | Effect::EvictionAdmission { .. }
            | Effect::EvictionFinished { .. }
            | Effect::CancelCellActivity { .. } => return None,
            other => panic!("unexpected effect {other:?}"),
        })
    }

    fn etag(&mut self) -> String {
        self.next_etag += 1;
        self.next_etag.to_string()
    }

    /// Report `cell`'s alarm at `at_ms` as its runtime does, covered by a
    /// wake entry.
    fn observe_alarm(&mut self, cell: &str, at_ms: i64) {
        let epoch = self.owners[cell].epoch;
        let alarm = AlarmSnapshot::committed(
            Some(at_ms),
            AlarmSource {
                id: PublicationId { epoch, sequence: 1 },
                position: 1,
            },
        );
        self.send(Event::AlarmObserved {
            cell: cell.into(),
            alarm,
            covered: true,
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS,
        });
    }

    /// Route one request locally and finish its activity.
    fn serve(&mut self, request: u64, cell: &str) {
        let effects = self.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: MONO_MS,
        });
        assert!(
            effects.iter().any(|effect| matches!(
                effect,
                Effect::Complete { request: r, result: Ok(cello_logic::Route::Local) } if *r == request
            )),
            "request {request} was not served locally: {effects:?}"
        );
        self.send(Event::ActivityFinished { request });
    }
}

/// A cell whose SQLite destroyed a transaction restarts on its own
/// generation (upstream #291): the swap pump moves it even though its
/// generation is current, and the fresh start opens the database again.
/// Without a matching resident cell nothing moves.
#[test]
fn poisoned_cell_restarts_on_its_generation() {
    let mut shell = Shell::new(4, |_| false);
    shell.start();
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms: MONO_MS,
        max_age_ms: 60_000,
        eager_classes: Vec::new(),
    });
    shell.serve(1, "a");
    // Same generation, unknown cell: nothing moves.
    let quiet = shell.send(Event::RestartRuntime {
        cell: "no-such-cell".into(),
    });
    assert!(
        !quiet.iter().any(|effect| matches!(
            effect,
            Effect::StartRuntime { cell, .. } if cell == "no-such-cell"
        )),
        "an unknown cell never starts: {quiet:?}"
    );
    let effects = shell.send(Event::RestartRuntime { cell: "a".into() });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StartRuntime { cell, .. } if cell == "a"
        )),
        "the marked cell restarts on its generation: {effects:?}"
    );
    // The restart is consumed: a second mark is needed to move it again.
    let again = shell.send(Event::RestartRuntime { cell: "a".into() });
    assert!(
        again.iter().any(|effect| matches!(
            effect,
            Effect::StartRuntime { cell, .. } if cell == "a"
        )),
        "each poison report restarts once: {again:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A full node sheds a resident to admit another cell, and with
/// `ownership_on_evict = Release` the shed publishes the record as unowned.
/// A request reactivates the shed cell while that release is still in
/// flight, and a second shed ends the new residency first. The second
/// release used to overwrite the first in the cell without retiring it from
/// the operation index: `validate` failed, and release builds leaked the
/// entry.
#[test]
fn a_second_release_supersedes_one_still_in_flight() {
    let releases_of = |held: &[Effect], cell: &str| {
        held.iter()
            .filter(|effect| matches!(effect, Effect::ReleaseOwner { cell: c, .. } if c == cell))
            .count()
    };
    let mut shell = Shell::new(1, |effect| matches!(effect, Effect::ReleaseOwner { .. }));
    shell.start();
    shell.serve(1, "a");
    shell.serve(2, "b");
    assert_eq!(releases_of(&shell.held, "a"), 1, "admitting b sheds a");
    shell.serve(3, "a");
    shell.serve(4, "b");
    assert_eq!(
        releases_of(&shell.held, "a"),
        2,
        "a is shed again while its first release is in flight"
    );

    // The store applies them in order: a's first release finds its epoch
    // superseded, and every later one releases its record.
    let held = std::mem::take(&mut shell.held);
    shell.hold = |_| false;
    for effect in held {
        if let Some(reply) = shell.answer(&effect) {
            shell.send(reply);
        }
    }
    shell.state.validate().expect("state invariant");
    assert_eq!(shell.owners["a"].node, None);
    assert_eq!(shell.owners["a"].epoch, 2);
}

/// A restarted node reads the ownership record of every cell on its disk.
/// If the node lease fences while one of those reads is in flight, the fence
/// used to leave the cell marked as confirming in `Fenced`, and `validate`
/// failed on the very event that halts the node.
#[test]
fn a_fence_settles_startup_confirmation_reads() {
    let mut shell = Shell::new(4, |effect| matches!(effect, Effect::ReadOwner { .. }));
    shell.local_cells = vec![LocalCell {
        id: "c".into(),
        epoch: 3,
        live: false,
    }];
    shell.start();
    assert_eq!(shell.held.len(), 1, "the confirmation read is in flight");
    assert!(!shell.state.ownership_confirmed());

    let fence = shell
        .timers
        .iter()
        .find(|timer| matches!(timer, Timer::NodeLeaseFence { .. }))
        .cloned()
        .expect("the held lease arms its fence");
    let effects = shell.send(Event::TimerFired {
        timer: fence,
        now_ms: NOW_MS + TTL_MS,
        now_mono_ms: MONO_MS + TTL_MS,
    });
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { .. })));
    shell.state.validate().expect("state invariant");
}

/// A request's durability proof fails while an alarm handler is running on
/// the same runtime. The reset discards the runtime, and it used to leave the
/// alarm `Firing` on a cell that was no longer resident: `validate` failed,
/// and the firing op stayed half retired until the stop completed.
#[test]
fn a_failed_proof_settles_an_alarm_still_running() {
    let mut shell = Shell::new(4, |effect| {
        matches!(
            effect,
            Effect::AwaitDurable { .. } | Effect::FireAlarm { .. }
        )
    });
    shell.start();
    let effects = shell.send(Event::RequestAt {
        request: 1,
        cell: "a".into(),
        now_mono_ms: MONO_MS,
    });
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Complete { request: 1, .. })));
    shell.observe_alarm("a", NOW_MS as i64 - 1);
    shell.send(Event::OutputAt {
        request: 1,
        channel: Channel::Response,
        position: Some(1),
        observed: None,
        epoch: None,
        now_mono_ms: MONO_MS,
    });
    let alarm = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
        .expect("the observed alarm arms its timer");
    shell.send(Event::TimerFired {
        timer: alarm,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    let held = std::mem::take(&mut shell.held);
    let fire = held
        .iter()
        .find_map(|effect| match effect {
            Effect::FireAlarm {
                op, cell, epoch, ..
            } => Some((*op, cell.clone(), *epoch)),
            _ => None,
        })
        .expect("the due alarm fires");
    let proof = held
        .iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the write waits for its proof");

    shell.hold = |_| false;
    shell.send(Event::DurableReached {
        op: proof,
        result: Err(Failure::Ambiguous),
        source: ProofSource::Bucket,
    });
    // The handler's answer arrives after its runtime is gone.
    let (op, cell, epoch) = fire;
    shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
        result: Ok((AlarmSnapshot::without_wake(None), true, Some(2))),
    });
    shell.state.validate().expect("state invariant");
}

/// An alarm handler fails while a request arms the cell for later, and no
/// wake entry covers that newer alarm yet. The failure re-armed the fired
/// alarm with its own coverage and kept the staged observation out of the
/// cell, so the cell looked covered: shedding for a waiting cell evicted it
/// with an alarm in its database nothing in the bucket would wake
/// (meln1k/cellDST f9ff94e, swarm 7053222). The re-arm is now covered only
/// if the staged state was too.
#[test]
fn a_failed_alarm_handler_keeps_a_newer_uncovered_alarm_from_eviction() {
    let mut shell = Shell::new(1, |effect| matches!(effect, Effect::FireAlarm { .. }));
    shell.start();
    shell.serve(1, "a");
    shell.observe_alarm("a", NOW_MS as i64 - 1);
    let timer = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
        .expect("the observed alarm arms its timer");
    shell.send(Event::TimerFired {
        timer,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::FireAlarm {
        op, cell, epoch, ..
    }) = shell.held.pop()
    else {
        panic!("the due alarm fires: {:?}", shell.held);
    };
    // A request arms a newer alarm while the handler runs; its wake entry
    // is not written yet.
    let newer = AlarmSnapshot::committed(
        Some(NOW_MS as i64 + 7_200_000),
        AlarmSource {
            id: PublicationId { epoch, sequence: 2 },
            position: 2,
        },
    );
    shell.send(Event::AlarmObserved {
        cell: cell.clone(),
        alarm: newer,
        covered: false,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
        result: Err(Failure::Definite),
    });
    // A cell waiting for the only slot makes the node shed.
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "b".into(),
        now_mono_ms: MONO_MS,
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::EnsureDurable { cell, .. } | Effect::StopRuntime { cell, .. } if cell == "a"
        )),
        "a cell whose newest alarm no wake entry covers must not be evicted: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// Upstream #239: a 409-style conflict answers against the guard just
/// attempted, so a renewal retries with the same guard instead of spending
/// a readback round trip on an ETag the readback would only re-learn. Two
/// same-guard retries, then the readback like a lost race. Fail-before:
/// every conflict paid a full readback out of the remaining authority, and
/// the 6.6 s S3 409 storm fenced the node on its readbacks.
#[test]
fn a_lease_conflict_retries_with_the_same_guard() {
    let mut shell = Shell::new(4, |_| false);
    shell.start();
    shell.hold = |effect| {
        matches!(
            effect,
            Effect::CasNodeLease { .. } | Effect::ReadSelfNodeLease { .. }
        )
    };
    let renew = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::NodeLeaseRenew { .. }))
        .cloned()
        .expect("the held lease arms its renew timer");
    shell.send(Event::TimerFired {
        timer: renew,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    let (mut op, guard) = match shell.held.as_slice() {
        [Effect::CasNodeLease { op, guard, .. }] => (*op, guard.clone()),
        held => panic!("the renew timer issues one lease CAS: {held:?}"),
    };
    assert!(
        matches!(guard, CasGuard::Match(_)),
        "a renewal guards on the held ETag"
    );
    for _ in 0..2 {
        shell.send(Event::NodeLeaseCasCompleted {
            op,
            now_mono_ms: MONO_MS,
            result: Ok(LeaseCasOutcome::Conflict),
            stamped_log_state: None,
        });
        let (retry, retry_guard) = shell
            .held
            .iter()
            .rev()
            .find_map(|effect| match effect {
                Effect::CasNodeLease {
                    op: retry, guard, ..
                } => Some((*retry, guard.clone())),
                _ => None,
            })
            .expect("a conflict retries without a readback");
        assert_eq!(retry_guard, guard, "the retry keeps the attempted guard");
        assert!(
            !shell
                .held
                .iter()
                .any(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })),
            "no readback while retries remain"
        );
        op = retry;
    }
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: MONO_MS,
        result: Ok(LeaseCasOutcome::Conflict),
        stamped_log_state: None,
    });
    assert!(
        shell
            .held
            .iter()
            .any(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })),
        "exhausted retries fall back to the readback"
    );
    shell.state.validate().expect("state invariant");
}

/// Renewals keep flowing while the alarm runs, as in production: without
/// them the test node would lose authority and the timer under test would
/// never fire for unrelated reasons.
fn renew_lease(shell: &mut Shell, now_mono_ms: u64) {
    let renew = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::NodeLeaseRenew { .. }))
        .cloned()
        .expect("the held lease arms its renew timer");
    shell.send(Event::TimerFired {
        timer: renew,
        now_ms: NOW_MS,
        now_mono_ms,
    });
}

/// Upstream #256: an alarm handler that outlives the operation deadline is
/// still running, not failed, so the first deadline must not re-fire it.
/// The repro armed a 20 s alarm under a 5 s deadline and got copies at 0,
/// 5.5, 11 and 16.5 s. The first expiry now only marks the firing; the
/// running copy settles the alarm when it answers, with no second `FireAlarm`.
/// A second expiry with the op still outstanding treats the op as lost and
/// re-fires, preserving at-least-once. Fail-before: the first expiry retired
/// the op and re-armed, so the held effects held two concurrent `FireAlarm`s.
#[test]
fn an_alarm_deadline_waits_for_the_running_copy() {
    let mut shell = Shell::new(4, |effect| {
        matches!(
            effect,
            Effect::AwaitDurable { .. } | Effect::FireAlarm { .. }
        )
    });
    shell.start();
    shell.serve(1, "a");
    shell.observe_alarm("a", NOW_MS as i64 - 1);
    let alarm = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
        .expect("the observed alarm arms its timer");
    let mut seen = shell.send(Event::TimerFired {
        timer: alarm,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    let (op, cell, epoch) = shell
        .held
        .iter()
        .find_map(|effect| match effect {
            Effect::FireAlarm {
                op, cell, epoch, ..
            } => Some((*op, cell.clone(), *epoch)),
            _ => None,
        })
        .expect("the due alarm fires");
    for at in [
        MONO_MS + 4_000,
        MONO_MS + 7_000,
        MONO_MS + 10_000,
        MONO_MS + 13_000,
    ] {
        renew_lease(&mut shell, at);
    }
    let deadline = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::OperationDeadline { op: current } if current == &op))
        .cloned()
        .expect("the firing arms its deadline");
    seen.extend(shell.send(Event::TimerFired {
        timer: deadline,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS + 15_000,
    }));
    // The deadline marked the firing and re-armed its own timer, but fired
    // nothing: still exactly one copy running. Firing the latest cell timer
    // proves it: the old code re-armed a `CellAlarm` here whose tick starts
    // the second copy, while the new code arms only the fallback deadline.
    assert!(
        seen.iter().any(|effect| matches!(
            effect,
            Effect::ScheduleTimer {
                timer: Timer::OperationDeadline { op: current },
                ..
            } if current == &op
        )),
        "the first deadline re-arms its fallback"
    );
    if let Some(tick) = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
    {
        shell.send(Event::TimerFired {
            timer: tick,
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS + 16_000,
        });
    }
    assert_eq!(
        shell
            .held
            .iter()
            .filter(|effect| matches!(effect, Effect::FireAlarm { .. }))
            .count(),
        1,
        "the first deadline must not re-fire a running alarm"
    );
    // The running copy answers late and settles the alarm: no refire, no
    // dangling firing state.
    shell.hold = |_| false;
    let settled = shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS + 20_000,
        result: Ok((AlarmSnapshot::without_wake(None), true, None)),
    });
    assert!(
        !settled
            .iter()
            .any(|effect| matches!(effect, Effect::FireAlarm { .. })),
        "the late answer settles without a second copy"
    );
    shell.state.validate().expect("state invariant");
}

/// The other half of upstream #256: retiring the op on the second expiry
/// re-fired the alarm while the first copy still ran (copies at 0 / 10.5 s
/// under a 5 s deadline), and aborting the copy instead would livelock
/// every handler past two deadlines. An expiry with the op still
/// outstanding now only renews the watch: no second `FireAlarm` however
/// many deadlines pass, and the late answer settles or retries with the
/// usual backoff. Fail-before: already re-fired at the first expiry.
#[test]
fn repeated_alarm_deadline_expiries_never_retire_a_running_copy() {
    let mut shell = Shell::new(4, |effect| {
        matches!(
            effect,
            Effect::AwaitDurable { .. } | Effect::FireAlarm { .. }
        )
    });
    shell.start();
    shell.serve(1, "a");
    shell.observe_alarm("a", NOW_MS as i64 - 1);
    let alarm = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
        .expect("the observed alarm arms its timer");
    shell.send(Event::TimerFired {
        timer: alarm,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    let (op, cell, epoch) = shell
        .held
        .iter()
        .find_map(|effect| match effect {
            Effect::FireAlarm {
                op, cell, epoch, ..
            } => Some((*op, cell.clone(), *epoch)),
            _ => None,
        })
        .expect("the due alarm fires");
    for at in [
        MONO_MS + 4_000,
        MONO_MS + 7_000,
        MONO_MS + 10_000,
        MONO_MS + 13_000,
        MONO_MS + 19_000,
        MONO_MS + 22_000,
        MONO_MS + 25_000,
        MONO_MS + 28_000,
        MONO_MS + 34_000,
        MONO_MS + 37_000,
        MONO_MS + 40_000,
        MONO_MS + 43_000,
    ] {
        renew_lease(&mut shell, at);
    }
    // Three expiries with the copy still outstanding: each only renews the
    // watch, and none retires the firing into a second copy.
    for now_mono_ms in [MONO_MS + 15_000, MONO_MS + 30_000, MONO_MS + 45_000] {
        let deadline = shell
            .timers
            .iter()
            .rev()
            .find(
                |timer| matches!(timer, Timer::OperationDeadline { op: current } if current == &op),
            )
            .cloned()
            .expect("the firing keeps its deadline");
        let seen = shell.send(Event::TimerFired {
            timer: deadline,
            now_ms: NOW_MS,
            now_mono_ms,
        });
        assert!(
            seen.iter().any(|effect| matches!(
                effect,
                Effect::ScheduleTimer {
                    timer: Timer::OperationDeadline { op: current },
                    ..
                } if current == &op
            )),
            "the expiry renews its watch"
        );
        assert_eq!(
            shell
                .held
                .iter()
                .filter(|effect| matches!(effect, Effect::FireAlarm { .. }))
                .count(),
            1,
            "no expiry re-fires the running alarm"
        );
    }
    // The firing is still held, so the stale cell timer is a no-op: exactly
    // one `FireAlarm` is still outstanding.
    if let Some(tick) = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
    {
        shell.send(Event::TimerFired {
            timer: tick,
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS + 46_000,
        });
    }
    assert_eq!(
        shell
            .held
            .iter()
            .filter(|effect| matches!(effect, Effect::FireAlarm { .. }))
            .count(),
        1,
        "no expiry fires a second copy while the first is outstanding"
    );
    // The running copy answers late with a failure: the alarm re-arms, and
    // firing its timer starts the retry — the second copy runs only after
    // the first one ended.
    let settled = shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS + 47_000,
        result: Err(Failure::Ambiguous),
    });
    assert!(
        !settled
            .iter()
            .any(|effect| matches!(effect, Effect::FireAlarm { .. })),
        "the failed answer re-arms rather than re-firing at once"
    );
    let realarm = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
        .expect("the failed answer re-arms the alarm");
    shell.send(Event::TimerFired {
        timer: realarm,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS + 48_000,
    });
    assert!(
        shell.held.iter().any(|effect| matches!(
            effect,
            Effect::FireAlarm { op: current, .. } if current != &op
        )),
        "a failed alarm copy still retries, after the first one ended"
    );
    let deadlines = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::AlarmDeadline)
        .map(|(_, count)| count);
    assert_eq!(deadlines, Some(3), "every expiry is counted");
    shell.state.validate().expect("state invariant");
}

/// A node at its resident ceiling, holding only a cell whose alarm is due
/// within `alarm_resident_ms`, gets a request for another cell. Holding a
/// cell to save a wake is meant only for a node with room to spare, but the
/// refusal applied to demand shedding too: the waiter stayed parked until
/// its deadline, on every node whose residents all held near alarms.
#[test]
fn a_full_node_sheds_a_cell_whose_alarm_is_near() {
    let mut shell = Shell::new(1, |_| false);
    shell.start();
    shell.serve(1, "a");
    shell.observe_alarm("a", NOW_MS as i64 + 600_000);
    shell.serve(2, "b");
    shell.state.validate().expect("state invariant");
}

/// A drain holds a full batch of releases when a policy eviction arrives
/// for a resident the pump has not reached. The eviction used to take a
/// new handoff past `max_releases`: `validate` failed, and shutdown
/// flooded the store. During a drain any non-quiescing eviction now
/// finds no room and is refused.
#[test]
fn a_drain_refuses_a_policy_eviction_past_its_release_ceiling() {
    let mut shell = Shell::new(3, |effect| matches!(effect, Effect::ReleaseOwner { .. }));
    shell.start();
    shell.serve(1, "a");
    shell.serve(2, "b");
    shell.serve(3, "c");
    shell.send(Event::ReleaseAll);
    assert_eq!(shell.held.len(), 2, "the drain holds a full batch");
    assert_eq!(shell.state.handoffs_in_flight(), 2);

    // One of the three is still resident; the other two refuse as
    // transitioning. Only the resident can overrun the ceiling.
    for cell in ["a", "b", "c"] {
        let effects = shell.send(Event::Evict { cell: cell.into() });
        assert!(
            !effects.iter().any(|effect| matches!(
                effect,
                Effect::EnsureDurable { cell: c, .. } | Effect::StopRuntime { cell: c, .. }
                if c == cell
            )),
            "policy eviction of {cell} starts no handoff past the ceiling: {effects:?}"
        );
    }
    assert_eq!(shell.state.handoffs_in_flight(), 2);
    shell.state.validate().expect("state invariant");
}

/// Shed a cell, then let a peer claim its record before the release
/// lands: the release is rejected and the cell parks `Dormant` with no
/// release in flight, ready for a balancing move.
fn park_dormant(shell: &mut Shell) {
    shell.serve(1, "a");
    shell.serve(2, "b");
    assert_eq!(shell.held.len(), 1, "admitting b sheds a");
    let epoch = shell.owners["a"].epoch;
    shell.owners.insert(
        "a".into(),
        OwnerRecord {
            node: Some("n1".into()),
            epoch,
            etag: "peer".into(),
        },
    );
    let held = std::mem::take(&mut shell.held);
    for effect in held {
        if let Some(reply) = shell.answer(&effect) {
            shell.send(reply);
        }
    }
}

/// A wake hint arrives for a dormant cell while a balancing move is
/// releasing it. The hint used to reactivate the cell mid-move, leaving
/// the handoff mark set outside the pipeline: `validate` failed. Hints
/// now wait for the release, as requests already do.
#[test]
fn a_wake_hint_waits_for_a_balancing_move() {
    let mut shell = Shell::new(1, |effect| matches!(effect, Effect::ReleaseOwner { .. }));
    shell.start();
    park_dormant(&mut shell);
    let effects = shell.send(Event::Rebalance { cells: 1 });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReleaseOwner { cell, .. } if cell == "a")),
        "the balancing move releases a: {effects:?}"
    );

    let effects = shell.send(Event::WakeHint {
        cell: "a".into(),
        entry_ms: NOW_MS as i64,
        scope: WakeHintScope::Owned,
    });
    assert!(
        effects.is_empty(),
        "the hint waits for the move: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// An alarm timer reaches a dormant cell while a balancing move is releasing
/// its record. In meln1k/cellDST the timer reactivated the cell mid-move, and
/// the late release reply then started an owner read over the newer lifecycle
/// (aa27bc5, seeds 477773 and 4839226). Cello already defers the timer on the
/// cell's `handoff` mark, so nothing here may wake the cell before the move
/// ends, and the deferred timer must still fire it afterwards.
#[test]
fn an_alarm_wake_waits_for_a_balancing_handoff() {
    // No alarm is worth keeping resident here, or neither the eviction nor
    // the balancing move would pick the cell; the due time stays inside the
    // node lease's lifetime.
    let mut shell = Shell::with_config(
        |effect| matches!(effect, Effect::ReleaseOwner { .. }),
        Config {
            alarm_resident_ms: 0,
            ..config(2)
        },
    );
    shell.start();
    shell.serve(1, "a");
    let due_ms = NOW_MS + 1_000;
    shell.observe_alarm("a", due_ms as i64);
    shell.send(Event::Evict { cell: "a".into() });
    assert_eq!(
        shell.state.phase("a"),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );

    let effects = shell.send(Event::Rebalance { cells: 1 });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReleaseOwner { cell, .. } if cell == "a")),
        "the balancing move releases a: {effects:?}"
    );

    let alarm = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { cell, .. } if cell == "a"))
        .cloned()
        .expect("the armed alarm still has its timer");
    let effects = shell.send(Event::TimerFired {
        timer: alarm,
        now_ms: due_ms,
        now_mono_ms: MONO_MS + (due_ms - NOW_MS),
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { cell, .. } | Effect::Restore { cell, .. }
                | Effect::StartRuntime { cell, .. }
                if cell == "a"
        )),
        "the alarm wake waits for the move: {effects:?}"
    );
    let deferred = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: Timer::CellAlarm { cell, generation },
                at_mono_ms,
            } if cell == "a" => Some((
                Timer::CellAlarm {
                    cell: cell.clone(),
                    generation: *generation,
                },
                *at_mono_ms,
            )),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the deferred timer is kept: {effects:?}"));
    let deferred_wakes = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::AlarmTimerDeferredForDrain)
        .map(|(_, count)| count);
    assert_eq!(
        deferred_wakes,
        Some(1),
        "the handoff defers the timer rather than dropping it"
    );

    // The release fails, so the move ends without an adoption.
    let Some(Effect::ReleaseOwner { op, cell, .. }) = shell.held.pop() else {
        panic!("expected a held release: {:?}", shell.held);
    };
    assert_eq!(cell, "a");
    shell.send(Event::OwnerReleased {
        op,
        result: Err(Failure::Definite),
    });
    // The deferred timer fires the alarm the move held back: a wake the
    // handoff only delayed is not a wake it lost.
    let effects = shell.send(Event::TimerFired {
        timer: deferred.0,
        now_ms: due_ms,
        now_mono_ms: deferred.1,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { cell, .. } | Effect::Restore { cell, .. }
                | Effect::StartRuntime { cell, .. }
                if cell == "a"
        )),
        "the ended move wakes the alarm it deferred: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// The node lease fences while a balancing move holds a dormant cell.
/// The fence used to leave the handoff mark set on the fenced cell:
/// `validate` failed. A fenced node moves nothing, so the fence now
/// clears the mark.
#[test]
fn a_fence_clears_a_balancing_handoff() {
    let mut shell = Shell::new(1, |effect| matches!(effect, Effect::ReleaseOwner { .. }));
    shell.start();
    park_dormant(&mut shell);
    shell.send(Event::Rebalance { cells: 1 });

    let fence = shell
        .timers
        .iter()
        .find(|timer| matches!(timer, Timer::NodeLeaseFence { .. }))
        .cloned()
        .expect("the held lease arms its fence");
    let effects = shell.send(Event::TimerFired {
        timer: fence,
        now_ms: NOW_MS + TTL_MS,
        now_mono_ms: MONO_MS + TTL_MS,
    });
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { .. })));
    shell.state.validate().expect("state invariant");
}

/// A request's durability proof fails on a cell holding a regular socket.
/// The reset discards the runtime, and it used to drop the sockets only
/// once the stop landed: until then a stopping cell held a live
/// transport and `validate` failed. The sockets now go with the runtime.
#[test]
fn a_reset_drops_a_stopping_cell_s_sockets() {
    let mut shell = Shell::new(4, |effect| matches!(effect, Effect::AwaitDurable { .. }));
    shell.start();
    shell.serve(1, "a");
    shell.send(Event::WebSocketOpened {
        cell: "a".into(),
        websocket: 7,
        kind: WebSocketKind::Regular,
    });
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "a".into(),
        now_mono_ms: MONO_MS,
    });
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Complete { request: 2, .. })));
    shell.send(Event::OutputAt {
        request: 2,
        channel: Channel::Response,
        position: Some(1),
        observed: None,
        epoch: None,
        now_mono_ms: MONO_MS,
    });
    let proof = shell
        .held
        .iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the write waits for its proof");

    shell.hold = |_| false;
    shell.send(Event::DurableReached {
        op: proof,
        result: Err(Failure::Ambiguous),
        source: ProofSource::Bucket,
    });
    shell.state.validate().expect("state invariant");
}

/// A hibernatable socket's event reaches a quiescing cell. It used to run
/// locally, keeping a swapping cell busy past its single forced cancel
/// until a gate it raised waited for the swap that waited for it: the
/// cell never swapped and stopped serving. The event now waits for the
/// restarted runtime like any request.
#[test]
fn a_hibernatable_socket_event_waits_on_a_quiescing_cell() {
    let mut shell = Shell::new(1, |_| false);
    shell.start();
    shell.serve(1, "a");
    shell.send(Event::WebSocketOpened {
        cell: "a".into(),
        websocket: 7,
        kind: WebSocketKind::Hibernatable,
    });
    // An unfinished request keeps the cell active, so the drain quiesces
    // it without starting its eviction.
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "a".into(),
        now_mono_ms: MONO_MS,
    });
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Complete { request: 2, .. })));
    shell.send(Event::ReleaseAll);

    let effects = shell.send(Event::WebSocketRequestAt {
        request: 3,
        cell: "a".into(),
        websocket: 7,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 3,
                result: Ok(cello_logic::Route::Local)
            }
        )),
        "the hibernatable event waits for the restarted runtime: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A preserve retires a startup confirmation read that is still in
/// flight. It used to retire the owner read but leave the cell in the
/// confirmation set: `validate` failed. The preserve now settles the
/// confirmation too.
#[test]
fn a_preserve_settles_a_confirming_read() {
    let mut shell = Shell::new(4, |effect| matches!(effect, Effect::ReadOwner { .. }));
    shell.local_cells = vec![LocalCell {
        id: "c".into(),
        epoch: 3,
        live: false,
    }];
    shell.start();
    assert_eq!(shell.held.len(), 1, "the confirmation read is in flight");

    shell.send(Event::BeginPreserve);
    assert!(shell.state.ownership_confirmed());
    shell.state.validate().expect("state invariant");
}

/// Two cells' restores fail, so their folds never run and the acknowledged
/// tail stays unfolded on this node alone. The balancer and the drain used
/// to release such dormant records anyway, and the peer that claimed one
/// next restored from the bucket alone: the writes were gone. Both walks
/// now keep a cell whose last restore failed, and count the keep.
#[test]
fn a_drain_and_the_balancer_keep_a_cell_whose_fold_failed() {
    let mut shell = Shell::new(4, |_| false);
    shell.start();
    shell.serve(1, "a");
    shell.hold = |effect| matches!(effect, Effect::Restore { .. } | Effect::ReleaseOwner { .. });
    for (request, cell) in [(2, "b"), (3, "__Queue:q")] {
        shell.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: MONO_MS,
        });
    }
    for cell in ["b", "__Queue:q"] {
        let op = shell
            .held
            .iter()
            .find_map(|effect| match effect {
                Effect::Restore { op, cell: c, .. } if c == cell => Some(*op),
                _ => None,
            })
            .unwrap_or_else(|| panic!("{cell} waits for its restore"));
        shell.send(Event::RestoreCompleted {
            op,
            result: Err(Failure::Ambiguous),
        });
    }

    let effects = shell.send(Event::Rebalance { cells: 2 });
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReleaseOwner { .. })),
        "the balancer keeps cells whose fold failed: {effects:?}"
    );
    let kept = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::DormantKeptUnfolded)
        .map(|(_, count)| count);
    assert_eq!(kept, Some(1), "the keep is counted");

    let effects = shell.send(Event::ReleaseAll);
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ReleaseOwner { cell, .. } if cell == "b" || cell == "__Queue:q"
        )),
        "the drain keeps cells whose fold failed: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A takeover of a cell whose owner's lease expired without opening a log.
/// That session can still believe it holds the lease, by its own clock or
/// through a renewal that lands late, and open a log through a renewal
/// whose etag still matches; its fleet proofs then acknowledge writes into
/// the superseded epoch. The claim must wait for recovery, which seals the
/// absent log and so moves the etag (seeds 863, 9258, 15037).
#[test]
fn a_takeover_seals_a_lease_that_never_opened_a_log() {
    let mut shell = Shell::new(2, |effect| {
        matches!(
            effect,
            Effect::ReadNodeLease { .. } | Effect::RecoverNodeLog { .. }
        )
    });
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n1".into()),
            epoch: 3,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::ReadNodeLease { op, .. }) = shell.held.pop() else {
        panic!("expected a lease read: {:?}", shell.held);
    };
    let effects = shell.send(Event::NodeLeaseRead {
        op,
        now_ms: NOW_MS,
        result: Ok(Some(NodeLeaseRecord {
            node: "n1".into(),
            addr: "n1".into(),
            expires_ms: NOW_MS - 1,
            peer_protocol: 1,
            generation: "g1".into(),
            log_state: None,
            etag: "lease-n1".into(),
        })),
    });
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::CasOwner { .. })),
        "claimed before recovery: {effects:?}"
    );
    let Some(Effect::RecoverNodeLog { op, .. }) = shell.held.pop() else {
        panic!("expected node-log recovery: {effects:?}");
    };
    let effects = shell.send(Event::NodeLogRecovered { op, result: Ok(()) });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::CasOwner {
                epoch: 4,
                takeover: true,
                ..
            }
        )),
        "{effects:?}"
    );
}

/// A wake-maintenance coverage confirmation lands while a policy
/// eviction is proving durability. The alarm matches the one the core
/// already holds, so the report is maintenance finishing, not new
/// demand: it used to cancel the eviction, which the policy then
/// re-emitted while the cell had no pin. The eviction now runs on.
#[test]
fn a_coverage_confirmation_does_not_cancel_an_eviction() {
    let mut shell = Shell::new(2, |effect| matches!(effect, Effect::EnsureDurable { .. }));
    shell.start();
    shell.serve(1, "a");
    // Past the imminence window, or the policy eviction is refused.
    let at_ms = NOW_MS as i64 + 7_200_000;
    shell.observe_alarm("a", at_ms);
    let effects = shell.send(Event::Evict { cell: "a".into() });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::EnsureDurable { cell, .. } if cell == "a")),
        "the policy eviction proves durability: {effects:?}"
    );

    // Maintenance confirms the installation the core already holds.
    shell.observe_alarm("a", at_ms);
    let cancelled = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::AlarmCancelledEviction)
        .map(|(_, count)| count);
    assert_eq!(cancelled, Some(0), "coverage alone cancels no eviction");

    // The eviction is still proving: answering its held proof stops
    // the runtime instead of reaching a retired operation.
    let held = std::mem::take(&mut shell.held);
    shell.hold = |_| false;
    let mut stopped = false;
    for effect in held {
        if let Some(reply) = shell.answer(&effect) {
            stopped |= shell
                .send(reply)
                .iter()
                .any(|effect| matches!(effect, Effect::StopRuntime { cell, .. } if cell == "a"));
        }
    }
    assert!(stopped, "the eviction runs on after the confirmation");
    shell.state.validate().expect("state invariant");
}

/// A covered observation that moves the alarm still rescues the cell:
/// only coverage-only confirmations skip the eviction cancel.
#[test]
fn a_covered_alarm_change_still_cancels_an_eviction() {
    let mut shell = Shell::new(2, |effect| matches!(effect, Effect::EnsureDurable { .. }));
    shell.start();
    shell.serve(1, "a");
    let at_ms = NOW_MS as i64 + 7_200_000;
    shell.observe_alarm("a", at_ms);
    let effects = shell.send(Event::Evict { cell: "a".into() });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::EnsureDurable { cell, .. } if cell == "a")),
        "the policy eviction proves durability: {effects:?}"
    );

    shell.observe_alarm("a", at_ms + 60_000);
    let cancelled = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::AlarmCancelledEviction)
        .map(|(_, count)| count);
    assert_eq!(cancelled, Some(1), "a moved alarm still cancels");

    // The proof now reaches a retired operation: no stop follows.
    let held = std::mem::take(&mut shell.held);
    shell.hold = |_| false;
    let mut stopped = false;
    for effect in held {
        if let Some(reply) = shell.answer(&effect) {
            stopped |= shell
                .send(reply)
                .iter()
                .any(|effect| matches!(effect, Effect::StopRuntime { cell, .. } if cell == "a"));
        }
    }
    assert!(!stopped, "the cancelled eviction stops nothing");
    shell.state.validate().expect("state invariant");
}

/// Route one request per position on cell "a" and hold each response at the
/// output gate, so every request owns an open barrier waiting on its proof.
fn open_gated_writes(shell: &mut Shell, positions: &[u64]) {
    for (index, position) in positions.iter().enumerate() {
        let request = index as u64 + 1;
        shell.send(Event::RequestAt {
            request,
            cell: "a".into(),
            now_mono_ms: MONO_MS,
        });
        shell.send(Event::OutputAt {
            request,
            channel: Channel::Response,
            position: Some(*position),
            observed: None,
            epoch: None,
            now_mono_ms: MONO_MS,
        });
    }
}

/// Find the held durability gate proving `position`.
fn held_gate_op_for_position(held: &[Effect], position: u64) -> u64 {
    held.iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable {
                op, position: p, ..
            } if *p == position => Some(*op),
            _ => None,
        })
        .expect("the write waits for its proof")
}

/// Hold every durability proof and ownership read, so the test drives the
/// bucket-posture acknowledgement interleaving by hand.
fn bucket_gate_shell() -> Shell {
    Shell::new(4, |effect| {
        matches!(
            effect,
            Effect::AwaitDurable { .. } | Effect::VerifyOwnership { .. }
        )
    })
}

/// Prove one gate and append the effects the proof produced.
fn prove_gate(shell: &mut Shell, seen: &mut Vec<Effect>, position: u64) {
    let op = held_gate_op_for_position(&shell.held, position);
    seen.extend(shell.send(Event::DurableReached {
        op,
        result: Ok(position),
        source: ProofSource::Bucket,
    }));
}

fn verify_reads(seen: &[Effect]) -> Vec<u64> {
    seen.iter()
        .filter_map(|effect| match effect {
            Effect::VerifyOwnership { op, .. } => Some(*op),
            _ => None,
        })
        .collect()
}

/// Concurrent bucket-proof gates on one cell share a single ownership read:
/// the first proof to land opens the round, and every gate at or below its
/// cover joins it instead of issuing a read of its own.
#[test]
fn bucket_proof_gates_share_one_ownership_read() {
    const N: u64 = 8;
    let mut shell = bucket_gate_shell();
    shell.start();
    open_gated_writes(&mut shell, &(1..=N).collect::<Vec<_>>());
    // Proofs land largest-first, so the first one covers every gate and the
    // round never grows a queue.
    let mut seen = Vec::new();
    for position in (1..=N).rev() {
        prove_gate(&mut shell, &mut seen, position);
    }
    let reads = verify_reads(&seen);
    assert_eq!(
        reads.len(),
        1,
        "eight proven gates share one read: {seen:?}"
    );
    let released = shell.send(Event::OwnershipVerified {
        op: reads[0],
        result: Ok(()),
    });
    for request in 1..=N {
        assert!(
            released.iter().any(|effect| matches!(
                effect,
                Effect::Release {
                    request: r,
                    result: Ok(()),
                    ..
                } if *r == request
            )),
            "write {request} is acknowledged after the shared read: {released:?}"
        );
    }
    let joined = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::GateJoinedVerifyRound)
        .map(|(_, count)| count);
    assert_eq!(joined, Some(N - 1), "every later gate joined the round");
    let proven = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::GateProvenByBucket)
        .map(|(_, count)| count);
    assert_eq!(proven, Some(1), "one read proves every gate");
    shell.state.validate().expect("state invariant");
}

/// A gate past the in-flight read's cover does not join it: it issues its own
/// read at once instead of waiting for the first to finish, so sharing adds
/// no latency. Each read releases only the gates it answers, in either
/// completion order.
#[test]
fn a_gate_past_the_in_flight_read_gets_its_own_round() {
    let mut shell = bucket_gate_shell();
    shell.start();
    open_gated_writes(&mut shell, &[1, 2]);
    let mut seen = Vec::new();
    prove_gate(&mut shell, &mut seen, 1);
    let first = verify_reads(&seen);
    assert_eq!(first.len(), 1, "the first proof opens a round: {seen:?}");
    prove_gate(&mut shell, &mut seen, 2);
    let reads = verify_reads(&seen);
    assert_eq!(
        reads.len(),
        2,
        "the past-cover gate reads at once instead of queueing: {seen:?}"
    );
    let second = held_gate_op_for_position(&shell.held, 2);
    assert_eq!(
        reads[1], second,
        "the second read answers the past-cover gate"
    );
    shell.state.validate().expect("state invariant");
    let seen = shell.send(Event::OwnershipVerified {
        op: reads[1],
        result: Ok(()),
    });
    assert!(
        seen.iter().any(|effect| matches!(
            effect,
            Effect::Release {
                request: 2,
                result: Ok(()),
                ..
            }
        )),
        "the second read releases its gate: {seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|effect| matches!(effect, Effect::Release { request: 1, .. })),
        "the first gate still waits for the read issued after its proof: {seen:?}"
    );
    let seen = shell.send(Event::OwnershipVerified {
        op: reads[0],
        result: Ok(()),
    });
    assert!(
        seen.iter().any(|effect| matches!(
            effect,
            Effect::Release {
                request: 1,
                result: Ok(()),
                ..
            }
        )),
        "the first read releases its gate: {seen:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A read's cover is its issuing gate's own position, not the `durable` the
/// proof reported. A proof reporting more than its gate's position names no
/// capture of later commits, so a later gate must not join the read it
/// triggered.
#[test]
fn a_reported_watermark_does_not_widen_a_read_cover() {
    let mut shell = bucket_gate_shell();
    shell.start();
    open_gated_writes(&mut shell, &[1, 2]);
    let op = held_gate_op_for_position(&shell.held, 1);
    let mut seen = shell.send(Event::DurableReached {
        op,
        result: Ok(5),
        source: ProofSource::Bucket,
    });
    prove_gate(&mut shell, &mut seen, 2);
    assert_eq!(
        verify_reads(&seen).len(),
        2,
        "the later gate reads for itself: {seen:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A refused ownership read fails every gate it answered and resets the
/// cell; a stale result after the reset releases nothing.
#[test]
fn a_refused_read_fails_every_joined_gate_and_resets() {
    let mut shell = bucket_gate_shell();
    shell.start();
    open_gated_writes(&mut shell, &[1, 2, 3]);
    let mut seen = Vec::new();
    for position in [3, 2, 1] {
        prove_gate(&mut shell, &mut seen, position);
    }
    let reads = verify_reads(&seen);
    assert_eq!(reads.len(), 1, "the joined gates share one read: {seen:?}");
    let seen = shell.send(Event::OwnershipVerified {
        op: reads[0],
        result: Err(Failure::Definite),
    });
    for request in 1..=3 {
        assert!(
            seen.iter().any(|effect| matches!(
                effect,
                Effect::Release {
                    request: r,
                    result: Err(RequestError::DurabilityUnproven),
                    ..
                } if *r == request
            )),
            "write {request} fails after the refused read: {seen:?}"
        );
    }
    assert!(
        seen.iter()
            .any(|effect| matches!(effect, Effect::StopRuntime { cell, .. } if cell == "a")),
        "the refused read resets the cell: {seen:?}"
    );
    let refused = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::GateOwnershipRefused)
        .map(|(_, count)| count);
    assert_eq!(refused, Some(1), "the refused round is counted once");
    // A stale result after the reset releases nothing.
    let seen = shell.send(Event::OwnershipVerified {
        op: reads[0],
        result: Err(Failure::Definite),
    });
    assert!(
        !seen
            .iter()
            .any(|effect| matches!(effect, Effect::Release { .. })),
        "the stale read result releases nothing: {seen:?}"
    );
    let swept = held_gate_op_for_position(&shell.held, 1);
    let seen = shell.send(Event::DurableReached {
        op: swept,
        result: Ok(1),
        source: ProofSource::Bucket,
    });
    assert!(
        !seen
            .iter()
            .any(|effect| matches!(effect, Effect::Release { .. })),
        "a proof for a swept gate releases nothing: {seen:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A write at a position a verified proof already covers releases with no
/// new proof and no read; a write at a newer position still waits for its
/// own.
#[test]
fn a_write_at_a_verified_position_releases_without_a_new_read() {
    let mut shell = bucket_gate_shell();
    shell.start();
    open_gated_writes(&mut shell, &[5]);
    let mut seen = Vec::new();
    prove_gate(&mut shell, &mut seen, 5);
    let reads = verify_reads(&seen);
    assert_eq!(reads.len(), 1, "the proof opens a round: {seen:?}");
    shell.send(Event::OwnershipVerified {
        op: reads[0],
        result: Ok(()),
    });
    // A write the verified proof already covered releases at once.
    shell.send(Event::RequestAt {
        request: 2,
        cell: "a".into(),
        now_mono_ms: MONO_MS,
    });
    let seen = shell.send(Event::OutputAt {
        request: 2,
        channel: Channel::Response,
        position: Some(3),
        observed: None,
        epoch: None,
        now_mono_ms: MONO_MS,
    });
    assert!(
        seen.iter().any(|effect| matches!(
            effect,
            Effect::Release {
                request: 2,
                result: Ok(()),
                ..
            }
        )),
        "the covered write releases at once: {seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|effect| matches!(effect, Effect::AwaitDurable { .. })),
        "the covered write proves nothing anew: {seen:?}"
    );
    let fast = shell
        .state
        .probes()
        .find(|(probe, _)| *probe == Probe::GateReleasedProven)
        .map(|(_, count)| count);
    assert_eq!(fast, Some(1), "the fast path is counted");
    // A write past the verified position still waits for its own proof.
    shell.send(Event::RequestAt {
        request: 3,
        cell: "a".into(),
        now_mono_ms: MONO_MS,
    });
    let seen = shell.send(Event::OutputAt {
        request: 3,
        channel: Channel::Response,
        position: Some(6),
        observed: None,
        epoch: None,
        now_mono_ms: MONO_MS,
    });
    assert!(
        seen.iter()
            .any(|effect| matches!(effect, Effect::AwaitDurable { position: 6, .. })),
        "the newer write waits for its proof: {seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|effect| matches!(effect, Effect::Release { request: 3, .. })),
        "the newer write is not released: {seen:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// Find the held durability gate proving `position` on `cell`.
fn held_gate_op_for_cell_position(held: &[Effect], cell: &str, position: u64) -> u64 {
    held.iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable {
                op,
                cell: c,
                position: p,
                ..
            } if c == cell && *p == position => Some(*op),
            _ => None,
        })
        .expect("the write waits for its proof")
}

/// The epoch a bucket proof's ownership round names for `cell`.
fn verify_epoch_for_cell(held: &[Effect], cell: &str) -> u64 {
    held.iter()
        .find_map(|effect| match effect {
            Effect::VerifyOwnership { cell: c, epoch, .. } if c == cell => Some(*epoch),
            _ => None,
        })
        .expect("a proof opened an ownership read for the cell")
}

/// Prove one gate on `cell` and append the effects the proof produced.
fn prove_cell_gate(shell: &mut Shell, seen: &mut Vec<Effect>, cell: &str, position: u64) {
    let op = held_gate_op_for_cell_position(&shell.held, cell, position);
    seen.extend(shell.send(Event::DurableReached {
        op,
        result: Ok(position),
        source: ProofSource::Bucket,
    }));
}

/// A round-level fence read settles the gates its proof captured with no
/// per-gate ownership answer: the credited cell's writes release proven
/// while the uncredited cell's writes fail, and a gate past the cover keeps
/// waiting. The trapped per-gate reads stay unanswered, and a late answer to
/// one releases nothing.
#[test]
fn fence_round_verified_settles_covered_gates_without_per_gate_reads() {
    let mut shell = bucket_gate_shell();
    shell.start();
    open_gated_writes(&mut shell, &[1, 2, 9]);
    // One gated write on a second cell.
    shell.send(Event::RequestAt {
        request: 100,
        cell: "b".into(),
        now_mono_ms: MONO_MS,
    });
    shell.send(Event::OutputAt {
        request: 100,
        channel: Channel::Response,
        position: Some(7),
        observed: None,
        epoch: None,
        now_mono_ms: MONO_MS,
    });
    let mut seen = Vec::new();
    prove_cell_gate(&mut shell, &mut seen, "a", 1);
    prove_cell_gate(&mut shell, &mut seen, "a", 2);
    prove_cell_gate(&mut shell, &mut seen, "b", 7);
    let reads = verify_reads(&seen);
    assert_eq!(reads.len(), 3, "every proof opens its own round: {seen:?}");
    let epoch_a = verify_epoch_for_cell(&shell.held, "a");
    let epoch_b = verify_epoch_for_cell(&shell.held, "b");
    let settled = shell.send(Event::FenceRoundVerified {
        round: FenceRoundSettlement {
            order: ProofThenRead {
                proof_seq: 1,
                read_seq: 2,
            },
            cells: vec![
                FenceCellSettlement {
                    cell: "a".into(),
                    epoch: epoch_a,
                    cover: 2,
                    credit: CellCredit::Credit,
                },
                FenceCellSettlement {
                    cell: "b".into(),
                    epoch: epoch_b,
                    cover: 7,
                    credit: CellCredit::Uncredited,
                },
            ],
        },
    });
    for request in [1, 2] {
        assert!(
            settled.iter().any(|effect| matches!(
                effect,
                Effect::Release {
                    request: r,
                    result: Ok(()),
                    ..
                } if *r == request
            )),
            "credited write {request} is acknowledged: {settled:?}"
        );
    }
    assert!(
        settled.iter().any(|effect| matches!(
            effect,
            Effect::Release {
                request: 100,
                result: Err(RequestError::DurabilityUnproven),
                ..
            }
        )),
        "the uncredited write fails instead of hanging: {settled:?}"
    );
    assert!(
        !settled
            .iter()
            .any(|effect| matches!(effect, Effect::Release { request: 3, .. })),
        "the gate past the cover keeps waiting: {settled:?}"
    );
    assert!(
        !settled
            .iter()
            .any(|effect| matches!(effect, Effect::VerifyOwnership { .. })),
        "the round settles with no per-gate ownership read: {settled:?}"
    );
    for probe in [Probe::GateProvenByFenceRound, Probe::GateFenceRoundRefused] {
        let count = shell
            .state
            .probes()
            .find(|(found, _)| *found == probe)
            .map(|(_, count)| count);
        assert_eq!(count, Some(1), "the round outcome is counted once");
    }
    // The trapped per-gate reads stay unanswered, and a late answer to one
    // releases nothing: the fence read superseded them.
    assert_eq!(
        shell
            .held
            .iter()
            .filter(|effect| matches!(effect, Effect::VerifyOwnership { .. }))
            .count(),
        3,
        "no per-gate read was answered"
    );
    for op in reads {
        let quiet = shell.send(Event::OwnershipVerified { op, result: Ok(()) });
        assert!(
            !quiet
                .iter()
                .any(|effect| matches!(effect, Effect::Release { .. })),
            "a late read answers nothing: {quiet:?}"
        );
    }
    shell.state.validate().expect("state invariant");
}

/// A fence read issued at or before the proof is never accepted: even a
/// `Credit` verdict on the cell fails the covered gates instead of
/// acknowledging them.
#[test]
fn fence_round_before_its_proof_is_never_accepted() {
    for order in [
        ProofThenRead {
            proof_seq: 5,
            read_seq: 5,
        },
        ProofThenRead {
            proof_seq: 6,
            read_seq: 5,
        },
    ] {
        let mut shell = bucket_gate_shell();
        shell.start();
        open_gated_writes(&mut shell, &[1]);
        let mut seen = Vec::new();
        prove_gate(&mut shell, &mut seen, 1);
        let epoch = verify_epoch_for_cell(&shell.held, "a");
        let settled = shell.send(Event::FenceRoundVerified {
            round: FenceRoundSettlement {
                order,
                cells: vec![FenceCellSettlement {
                    cell: "a".into(),
                    epoch,
                    cover: 1,
                    credit: CellCredit::Credit,
                }],
            },
        });
        assert!(
            settled.iter().any(|effect| matches!(
                effect,
                Effect::Release {
                    request: 1,
                    result: Err(RequestError::DurabilityUnproven),
                    ..
                }
            )),
            "a read issued before the proof never settles as proven ({order:?}): {settled:?}"
        );
        let unordered = shell
            .state
            .probes()
            .find(|(probe, _)| *probe == Probe::GateFenceRoundUnordered)
            .map(|(_, count)| count);
        assert_eq!(unordered, Some(1), "the refused order is counted");
        shell.state.validate().expect("state invariant");
    }
}
/// A live owner lease that still names the cell's owner routes remotely: the
/// core never claims a cell — and never runs the takeover interlock — while
/// the owner is alive. A single-cell takeover from a live donor is refused
/// here, not folded: the fold only runs after whole-session recovery fences
/// the donor (see `NodeLogManager::{recover_serial, fold_cell}`). Fail-before:
/// claiming on a live lease routes `Local` (or emits `RecoverNodeLog`) here.
#[test]
fn a_live_matching_owner_lease_routes_remote_without_a_claim() {
    let mut shell = Shell::new(2, |effect| matches!(effect, Effect::ReadNodeLease { .. }));
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n1".into()),
            epoch: 3,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::ReadNodeLease { op, .. }) = shell.held.pop() else {
        panic!("expected a lease read: {:?}", shell.held);
    };
    let effects = shell.send(Event::NodeLeaseRead {
        op,
        now_ms: NOW_MS,
        result: Ok(Some(NodeLeaseRecord {
            node: "n1".into(),
            addr: "n1".into(),
            expires_ms: NOW_MS + TTL_MS,
            peer_protocol: 1,
            generation: "g1".into(),
            log_state: None,
            etag: "lease-n1".into(),
        })),
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Ok(cello_logic::Route::Remote { .. }),
            }
        )),
        "a live matching owner routes remote: {effects:?}"
    );
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::RecoverNodeLog { .. } | Effect::CasOwner { .. }
        )),
        "no claim and no takeover interlock while the owner is live: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// Upstream #264: every contested renewal funnels through a readback, and a
/// readback that hangs on a stalled store used to wedge every renewal until
/// the fence timer — even with proven headroom left — because the read
/// carried no bound for the shell to enforce. The renewal readback now
/// carries the prior record's peer-visible expiry; the initial acquisition
/// (no prior authority) stays unbounded. Fail-before: the readback carried
/// no expiry, so the shell could not bound it.
#[test]
fn a_renewal_readback_carries_the_authority_bound() {
    let mut shell = Shell::new(4, |_| false);
    shell.start();
    shell.hold = |effect| {
        matches!(
            effect,
            Effect::CasNodeLease { .. } | Effect::ReadSelfNodeLease { .. }
        )
    };
    let renew = shell
        .timers
        .iter()
        .find(|timer| matches!(timer, Timer::NodeLeaseRenew { .. }))
        .cloned()
        .expect("the held lease arms its renew timer");
    shell.send(Event::TimerFired {
        timer: renew,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    let (cas_op, prior_expires) = match shell.held.as_slice() {
        [Effect::CasNodeLease { op, record, .. }] => (*op, record.expires_ms),
        held => panic!("the renew timer issues one lease CAS: {held:?}"),
    };
    shell.send(Event::NodeLeaseCasCompleted {
        op: cas_op,
        now_mono_ms: MONO_MS,
        result: Err(Failure::Ambiguous),
        stamped_log_state: None,
    });
    let bound = shell
        .held
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadSelfNodeLease {
                authority_expires_ms,
                ..
            } => Some(*authority_expires_ms),
            _ => None,
        })
        .expect("an ambiguous renewal reads back");
    assert_eq!(
        bound,
        Some(prior_expires),
        "the readback carries the prior expiry so the shell can bound it"
    );
    shell.state.validate().expect("state invariant");
}

/// An ingress-only node (`max_resident = 0`) that receives demand for a
/// cell whose owner died must look for fleet capacity instead of taking the
/// cell over itself. It used to park the request behind a residency slot it
/// could never free and fail `CapacityExhausted` at the deadline, even with
/// a healthy peer idle (denoland/celld#263).
#[test]
fn a_zero_capacity_node_hands_a_dead_owners_cell_to_a_peer() {
    let mut shell = Shell::new(0, |effect| {
        matches!(
            effect,
            Effect::ReadNodeLease { .. } | Effect::ReadCapacityPeers { .. }
        )
    });
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n1".into()),
            epoch: 3,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    // The owner is dead and its log is already sealed, so there is no
    // recovery detour: the core must ask the fleet for room.
    let Some(Effect::ReadNodeLease { op, .. }) = shell.held.pop() else {
        panic!("expected a lease read: {:?}", shell.held);
    };
    let effects = shell.send(Event::NodeLeaseRead {
        op,
        now_ms: NOW_MS,
        result: Ok(Some(NodeLeaseRecord {
            node: "n1".into(),
            addr: "n1".into(),
            expires_ms: NOW_MS - 1,
            peer_protocol: 1,
            generation: "g1".into(),
            log_state: Some(cello_logic::log_tier::LogState::Sealed),
            etag: "lease-n1".into(),
        })),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadCapacityPeers { .. })),
        "no capacity lookup for a takeover with no local room: {effects:?}"
    );
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ScheduleTimer {
                timer: Timer::QueuedActivation { .. },
                ..
            }
        )),
        "the request must not park behind a slot that never frees: {effects:?}"
    );
    let Some(Effect::ReadCapacityPeers { op, .. }) = shell.held.pop() else {
        panic!("expected a capacity lookup: {:?}", shell.held);
    };
    let effects = shell.send(Event::CapacityPeersRead {
        op,
        now_ms: NOW_MS,
        result: Ok(vec![cello_logic::CapacityPeer {
            node: "n2".into(),
            addr: "n2".into(),
            expires_ms: NOW_MS + TTL_MS,
            peer_protocol: 1,
            sampled_ms: NOW_MS,
            owned_cells: Some(0),
            placement_weight: None,
            bucket_format: None,
            resident_cells: 0,
            host_websockets: 0,
            rss_bytes: 0,
            in_use_bytes: None,
            pressured: false,
            memory_headroom: Some(true),
            restoring: 0,
            paced_handoff: false,
            rebalance_paused: false,
            draining: false,
        }]),
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Ok(cello_logic::Route::Remote { node, .. }),
            } if node == "n2"
        )),
        "the request must route to the peer with room: {effects:?}"
    );
}

/// A restored overdue alarm must not hot-loop a cell whose runtime will not
/// start. The failed start drops the in-process arming the restore seeded,
/// so the timer's fire finds no alarm instead of reactivating the cell for
/// another restore-then-fail cycle without application traffic
/// (denoland/celld#276).
#[test]
fn a_failed_start_disarms_the_restored_alarm() {
    let mut shell = Shell::new(2, |effect| {
        matches!(effect, Effect::Restore { .. } | Effect::StartRuntime { .. })
    });
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n0".into()),
            epoch: 1,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected a restore: {:?}", shell.held);
    };
    let effects = shell.send(Event::RestoreCompleted {
        op,
        result: Ok(cello_logic::RestoreOutcome {
            restored: true,
            alarm: Some(cello_logic::RestoredAlarm {
                at_ms: NOW_MS as i64 - 1_000,
                covered: true,
            }),
        }),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::StartRuntime { .. })),
        "a restored cell must start: {effects:?}"
    );
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    let effects = shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation: 0,
        result: Err(cello_logic::Failure::Definite),
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Err(RequestError::RuntimeFailed),
            }
        )),
        "the request must fail with the start: {effects:?}"
    );
    let Some(timer) = shell.timers.iter().find_map(|timer| match timer {
        Timer::CellAlarm { cell, generation } if cell == "c" => Some(Timer::CellAlarm {
            cell: cell.clone(),
            generation: *generation,
        }),
        _ => None,
    }) else {
        panic!("the restored alarm must have scheduled a timer");
    };
    let effects = shell.send(Event::TimerFired {
        timer,
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
        )),
        "a failed start must not reactivate on its restored alarm: {effects:?}"
    );
}

/// A failed start must not lose an uncovered restored alarm. No wake entry
/// exists for the scan to find, so the core re-arms the timer at scan pace:
/// the bumped generation retires the restore's immediate timer, and the new
/// timer reactivates the cell once per backoff. A second failure reschedules
/// again instead of storming.
#[test]
fn a_failed_start_rearms_the_uncovered_restored_alarm_at_scan_pace() {
    let mut shell = Shell::new(2, |effect| {
        matches!(effect, Effect::Restore { .. } | Effect::StartRuntime { .. })
    });
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n0".into()),
            epoch: 1,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected a restore: {:?}", shell.held);
    };
    let effects = shell.send(Event::RestoreCompleted {
        op,
        result: Ok(cello_logic::RestoreOutcome {
            restored: true,
            alarm: Some(cello_logic::RestoredAlarm {
                at_ms: NOW_MS as i64 - 1_000,
                covered: false,
            }),
        }),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::StartRuntime { .. })),
        "a restored cell must start: {effects:?}"
    );
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    let effects = shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation: 0,
        result: Err(cello_logic::Failure::Definite),
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Err(RequestError::RuntimeFailed),
            }
        )),
        "the request must fail with the start: {effects:?}"
    );
    // The restore's immediate timer plus the rearmed backoff one, waiting
    // out the scan-pace backoff instead of firing at once.
    let cell_timers: Vec<Timer> = shell
        .timers
        .iter()
        .filter(|timer| matches!(timer, Timer::CellAlarm { cell, .. } if cell == "c"))
        .cloned()
        .collect();
    assert_eq!(
        cell_timers.len(),
        2,
        "a failed start re-arms the uncovered alarm: {:?}",
        shell.timers
    );
    assert_eq!(
        shell.timer_at_mono[shell.timers.len() - 1],
        MONO_MS + 60_000,
        "the re-armed timer waits out the scan-pace backoff"
    );
    // The restore's immediate timer is retired: firing it reactivates
    // nothing.
    let effects = shell.send(Event::TimerFired {
        timer: cell_timers[0].clone(),
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
        )),
        "the retired immediate timer must not reactivate: {effects:?}"
    );
    // The rearmed timer reactivates the cell without new traffic.
    let effects = shell.send(Event::TimerFired {
        timer: cell_timers[1].clone(),
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
        )),
        "the rearmed timer must reactivate the cell: {effects:?}"
    );
    // Complete the retry's restore and fail its start the same way: a second
    // failure reschedules at the same pace instead of storming.
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected a restore on the retry: {:?}", shell.held);
    };
    let effects = shell.send(Event::RestoreCompleted {
        op,
        result: Ok(cello_logic::RestoreOutcome {
            restored: true,
            alarm: Some(cello_logic::RestoredAlarm {
                at_ms: NOW_MS as i64 - 1_000,
                covered: false,
            }),
        }),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::StartRuntime { .. })),
        "a restored cell must start: {effects:?}"
    );
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime restart: {:?}", shell.held);
    };
    shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation: 0,
        result: Err(cello_logic::Failure::Definite),
    });
    // The restore's immediate timer, the first re-arm, its scan-pace retry,
    // the retry's own restore timer, and the second re-arm: every older
    // timer stays retired and exactly one new generation waits.
    let cell_timers: Vec<Timer> = shell
        .timers
        .iter()
        .filter(|timer| matches!(timer, Timer::CellAlarm { cell, .. } if cell == "c"))
        .cloned()
        .collect();
    assert_eq!(
        cell_timers.len(),
        5,
        "each failure retires its timer and waits once: {:?}",
        shell.timers
    );
    assert_eq!(
        shell.timer_at_mono[shell.timers.len() - 1],
        MONO_MS + 60_000,
        "the second re-arm waits out the same backoff"
    );
    for stale in &cell_timers[..4] {
        let effects = shell.send(Event::TimerFired {
            timer: stale.clone(),
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS,
        });
        assert!(
            !effects.iter().any(|effect| matches!(
                effect,
                Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
            )),
            "a retired timer must never reactivate: {effects:?}"
        );
    }
    let effects = shell.send(Event::TimerFired {
        timer: cell_timers[4].clone(),
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
        )),
        "the latest re-armed timer must reactivate the cell: {effects:?}"
    );
}

/// Once retirement confirms a `.cron` class is gone, the core drops the
/// cell's in-process alarm. An uncovered alarm on an unstartable class would
/// otherwise re-arm at the failed-start backoff on every retry, forever
/// (denoland/celld#381).
#[test]
fn retiring_a_removed_cron_class_drops_the_uncovered_alarm() {
    let cell = ".cron:app";
    let mut shell = Shell::new(2, |effect| {
        matches!(effect, Effect::Restore { .. } | Effect::StartRuntime { .. })
    });
    shell.start();
    shell.owners.insert(
        cell.into(),
        OwnerRecord {
            node: Some("n0".into()),
            epoch: 1,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: cell.into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected a restore: {:?}", shell.held);
    };
    let effects = shell.send(Event::RestoreCompleted {
        op,
        result: Ok(cello_logic::RestoreOutcome {
            restored: true,
            alarm: Some(cello_logic::RestoredAlarm {
                at_ms: NOW_MS as i64 - 1_000,
                covered: false,
            }),
        }),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::StartRuntime { .. })),
        "a restored cell must start: {effects:?}"
    );
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation: 0,
        result: Err(cello_logic::Failure::Definite),
    });
    assert_eq!(
        shell.state.alarm_deadline_for_test(cell),
        Some(NOW_MS as i64 - 1_000),
        "the failed start re-arms the uncovered alarm before retirement"
    );
    let effects = shell.send(Event::RetireRemovedCron { cell: cell.into() });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ScheduleTimer {
                timer: Timer::CellAlarm { .. },
                ..
            }
        )),
        "retirement must not arm another timer: {effects:?}"
    );
    assert_eq!(
        shell.state.alarm_deadline_for_test(cell),
        None,
        "retirement drops the removed class's alarm"
    );
    let cell_timers: Vec<Timer> = shell
        .timers
        .iter()
        .filter(|timer| matches!(timer, Timer::CellAlarm { cell: armed, .. } if armed == cell))
        .cloned()
        .collect();
    for timer in cell_timers {
        let effects = shell.send(Event::TimerFired {
            timer,
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS,
        });
        assert!(
            !effects.iter().any(|effect| matches!(
                effect,
                Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
            )),
            "a dropped alarm must never reactivate the cell: {effects:?}"
        );
    }
    assert_eq!(shell.state.alarm_deadline_for_test(cell), None);
    shell.state.validate().expect("state invariant");
}

/// Whether `effects` stop `cell`'s runtime at `epoch` with a cleanup stop,
/// which proves its database durable and closes it.
fn cleanup_stop(effects: &[Effect], cell: &str, epoch: u64) -> bool {
    effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::StopRuntime {
                cell: stopped,
                epoch: stopped_epoch,
                cause: cello_logic::StopCause::Cleanup,
                ..
            } if stopped == cell && *stopped_epoch == epoch
        )
    })
}

/// A runtime start that fails after its restore leaves the database the
/// restore opened still open: the shell's `start_cell` returns without
/// closing it. Parked dormant straight away, nothing ever closed it, and the
/// next activation here opened the next epoch beside it, leaking the
/// replica's memory for good (meln1k/cellDST d9ee4bf). The failed start now
/// takes a cleanup stop, and the cell parks dormant only once it lands.
#[test]
fn a_failed_start_closes_the_database_its_restore_opened() {
    let mut shell = Shell::new(2, |effect| {
        matches!(
            effect,
            Effect::Restore { .. } | Effect::StartRuntime { .. } | Effect::StopRuntime { .. }
        )
    });
    shell.start();
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::Restore { op, spec, .. }) = shell.held.pop() else {
        panic!("expected a restore: {:?}", shell.held);
    };
    let epoch = spec.epoch;
    shell.send(Event::RestoreCompleted {
        op,
        result: Ok(RestoreOutcome {
            restored: true,
            alarm: None,
        }),
    });
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    let effects = shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation: 0,
        result: Err(Failure::Definite),
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Err(RequestError::RuntimeFailed),
            }
        )),
        "the request must fail with the start: {effects:?}"
    );
    assert!(
        cleanup_stop(&effects, "c", epoch),
        "a failed start must close the database its restore opened: {effects:?}"
    );
    // Until that stop lands, a new request must not open another epoch
    // beside the one still open.
    shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    assert!(
        !shell
            .held
            .iter()
            .any(|effect| matches!(effect, Effect::Restore { .. })),
        "no new epoch may restore beside the open one: {:?}",
        shell.held
    );
    let Some(Effect::StopRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected the cleanup stop: {:?}", shell.held);
    };
    shell.send(Event::RuntimeStopped { op });
    assert!(
        !matches!(
            shell.state.phase("c"),
            Some(cello_logic::Phase::Starting { .. } | cello_logic::Phase::Cleaning { .. })
        ),
        "the stop settles the failed start: {:?}",
        shell.state.phase("c")
    );
}

/// The second half of a generation swap fails to start. The swap stop proved
/// nothing and left the database open for the restart, so parking dormant
/// leaked the replica and left the epoch's last writes unproven. A cleanup
/// stop proves and closes it first (meln1k/cellDST 544fe1a, d9ee4bf).
#[test]
fn a_failed_swap_restart_closes_the_database_the_swap_left_open() {
    let mut shell = Shell::new(2, |effect| matches!(effect, Effect::StartRuntime { .. }));
    shell.start();
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::StartRuntime { op, epoch, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    let generation = shell.state.current_generation();
    shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation,
        result: Ok(()),
    });
    shell.send(Event::ActivityFinished { request: 1 });
    let effects = shell.send(Event::RestartRuntime { cell: "c".into() });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cause: cello_logic::StopCause::Swap,
                ..
            }
        )),
        "the restart swaps the runtime out first: {effects:?}"
    );
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected the swap's restart: {:?}", shell.held);
    };
    let effects = shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation,
        result: Err(Failure::Definite),
    });
    assert!(
        cleanup_stop(&effects, "c", epoch),
        "a failed swap restart must prove and close the database: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Dormant { epoch })
    );
}

/// A latched node's cut landed while a cell was still on its way in, and
/// that cell then landed: one cell left, one arrived, and the sample reads
/// flat. Judged on that, the walk down held the latch with no cut left to
/// measure and stopped shedding for good (meln1k/cellDST 400baf0, swarm 19).
/// A stop whose cut has seen a cell land since takes a fresh cut instead, so
/// the walk down keeps measuring and comes down to its floor.
#[test]
fn a_walk_down_recuts_after_a_cell_its_cut_was_taken_under_lands() {
    let mut shell = Shell::with_config(
        |effect| matches!(effect, Effect::Restore { cell, .. } if cell == "c"),
        Config {
            max_evictions: 1,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            pressure: pressure::PressureConfig::from_limits(None, Some(1)),
            ..config(5)
        },
    );
    shell.start();
    // Two residents and a restore still on its way in: three occupied, one of
    // them without memory of its own yet.
    shell.serve(1, "d");
    shell.serve(2, "e");
    shell.send(Event::RequestAt {
        request: 3,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    assert!(
        matches!(
            shell.state.phase("c"),
            Some(cello_logic::Phase::Restoring { .. })
        ),
        "the restore is in flight"
    );
    let high = pressure::Load {
        resident_cells: 3,
        rss_bytes: 1_100_000,
        in_use_bytes: 1_100_000,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        container_reserved_bytes: 0,
    };
    // The cut's own eviction stays unproven, so the walk down has not measured
    // it yet.
    shell.hold = |effect| matches!(effect, Effect::EnsureDurable { .. });
    let effects = shell.send(Event::LoadSampled {
        load: high,
        now_mono_ms: MONO_MS + 100,
    });
    let evicted = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::EnsureDurable { cell, .. } => Some(cell.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the cut evicts one resident: {effects:?}"));
    shell.hold = |_| false;
    let mut held_restore = None;
    for effect in std::mem::take(&mut shell.held) {
        if matches!(effect, Effect::Restore { .. }) {
            held_restore = Some(effect);
            continue;
        }
        if let Some(reply) = shell.answer(&effect) {
            shell.send(reply);
        }
    }
    assert_eq!(
        shell.state.phase(&evicted),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );
    // A flat sample says the cut gave nothing back — and takes no second cut
    // while the cell it was taken under is still on its way in.
    let effects = shell.send(Event::LoadSampled {
        load: high,
        now_mono_ms: MONO_MS + 200,
    });
    assert!(
        effects.is_empty(),
        "no cut is taken while the cell is still on its way in: {effects:?}"
    );
    // The cell lands. Its memory hides what the cut gave back, so the sample
    // stays flat, but the walk down has a fresh cut to take and the floor to
    // reach for it.
    let Some(Effect::Restore { op, .. }) = held_restore else {
        panic!("expected the held restore");
    };
    shell.send(Event::RestoreCompleted {
        op,
        result: Ok(RestoreOutcome {
            restored: false,
            alarm: None,
        }),
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 1 }),
        "the cell landed"
    );
    let effects = shell.send(Event::LoadSampled {
        load: pressure::Load {
            resident_cells: 2,
            ..high
        },
        now_mono_ms: MONO_MS + 300,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::EnsureDurable { cell, .. } if cell != &evicted
        )),
        "the walk down re-cuts and evicts down to its floor: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

fn zero_load(resident_cells: usize) -> pressure::Load {
    pressure::Load {
        resident_cells,
        rss_bytes: 0,
        in_use_bytes: 0,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        container_reserved_bytes: 0,
    }
}

#[test]
fn idle_evict_resumes_same_epoch_without_owner_read_or_claim() {
    let mut cfg = config(2);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_evict_ms = Some(2_000);
    cfg.resume_dormant_local = true;
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |_| false,
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    // Cold-create cell c at epoch 1.
    shell.serve(1, "c");
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 1 })
    );

    // Idle evict cell c -> Dormant { epoch: 1 }.
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 3_000,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );

    // Wake must reopen epoch 1 locally with zero ReadOwner / CasOwner.
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS + 4_000,
    });
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. } | Effect::CasOwner { .. })),
        "same-epoch dormant resume must skip ReadOwner and CasOwner: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Restore {
                cell,
                spec: cello_logic::RestoreSpec {
                    epoch: 1,
                    resume_local: true,
                    fresh: false,
                    took_over: false,
                    ..
                },
                ..
            } if cell == "c"
        )),
        "expected same-epoch resume_local restore: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 1 })
    );
    assert_eq!(shell.owners["c"].epoch, 1);
}

#[test]
fn dormant_resume_miss_falls_back_to_read_owner_and_next_epoch() {
    let mut cfg = config(2);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_evict_ms = Some(2_000);
    cfg.resume_dormant_local = true;
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |effect| {
            matches!(
                effect,
                Effect::Restore {
                    spec: cello_logic::RestoreSpec {
                        resume_local: true,
                        ..
                    },
                    ..
                }
            )
        },
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 3_000,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );

    // Request triggers same-epoch resume, which we hold and fail (cache miss).
    shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS + 4_000,
    });
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected held resume_local Restore: {:?}", shell.held);
    };
    let effects = shell.send(Event::RestoreCompleted {
        op,
        result: Err(cello_logic::Failure::Definite),
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 2,
                result: Err(_),
            }
        )),
        "a dormant resume miss must fall back rather than fail the request: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 2,
                result: Ok(cello_logic::Route::Local),
            }
        )),
        "fallback must finish the request locally: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 2 })
    );
    assert_eq!(shell.owners["c"].epoch, 2);
}

#[test]
fn released_dormant_cell_never_resumes_same_epoch() {
    let mut cfg = config(2);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_evict_ms = Some(2_000);
    cfg.resume_dormant_local = true;
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |effect| matches!(effect, Effect::AdoptReleased { .. }),
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 3_000,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );

    // Rebalance releases the dormant cell's ownership record; no peer adopts.
    shell.send(Event::Rebalance { cells: 1 });
    let Some(Effect::AdoptReleased { op, .. }) = shell.held.pop() else {
        panic!("expected AdoptReleased: {:?}", shell.held);
    };
    shell.send(Event::SuccessorAdopted {
        op,
        result: Err(cello_logic::Failure::Definite),
    });
    assert_eq!(shell.owners["c"].node, None);

    // Next request MUST ReadOwner and claim epoch 2, never resume_local epoch 1.
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS + 4_000,
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. })),
        "a released cell must re-read ownership: {effects:?}"
    );
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::Restore {
                spec: cello_logic::RestoreSpec {
                    resume_local: true,
                    ..
                },
                ..
            }
        )),
        "a released cell must never resume_local: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 2 })
    );
    assert_eq!(shell.owners["c"].epoch, 2);
}

#[test]
fn idle_isolate_parks_without_durability_and_wakes_directly_into_start() {
    let mut cfg = config(2);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_isolate_ms = Some(1_000);
    cfg.idle_evict_ms = Some(5_000);
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |_| false,
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    assert_eq!(shell.state.occupied(), 1);

    // Tier 1: isolate drop frees capacity with zero bucket I/O.
    let effects = shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 1_500,
    });
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::EnsureDurable { .. })),
        "Tier-1 park must not issue EnsureDurable: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cell,
                epoch: 1,
                cause: cello_logic::StopCause::Park,
                ..
            } if cell == "c"
        )),
        "Tier-1 idle must emit StopCause::Park: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Parked { epoch: 1 })
    );
    assert_eq!(shell.state.occupied(), 0);
    assert_eq!(shell.state.parked(), 1);
    assert!(
        shell
            .state
            .presence_snapshot()
            .cells
            .iter()
            .any(|c| c.id == "c" && c.epoch == 1),
        "parked cell keeps live DB and must stay in presence_snapshot"
    );

    // Wake from Parked starts the runtime directly with zero ReadOwner/Restore.
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS + 2_000,
    });
    assert!(
        !effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadOwner { .. } | Effect::CasOwner { .. } | Effect::Restore { .. }
        )),
        "Parked wake must skip ReadOwner, CasOwner, and Restore: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StartRuntime { cell, epoch: 1, .. } if cell == "c"
        )),
        "Parked wake must emit StartRuntime directly: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 1 })
    );
    assert_eq!(shell.state.occupied(), 1);
    assert_eq!(shell.state.parked(), 0);
}

#[test]
fn parked_cell_retires_at_idle_evict_ms_into_dormant() {
    let mut cfg = config(1);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_isolate_ms = Some(1_000);
    cfg.idle_evict_ms = Some(4_000);
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |_| false,
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 1_500,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Parked { epoch: 1 })
    );

    // Even when another active cell fills max_resident = 1, retiring a Parked
    // cell does not violate capacity invariants.
    shell.send(Event::RequestAt {
        request: 2,
        cell: "other".into(),
        now_mono_ms: MONO_MS + 4_000,
    });
    shell.send(Event::ActivityFinished { request: 2 });
    assert_eq!(shell.state.occupied(), 1);

    let effects = shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 4_500,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::EnsureDurable { cell, epoch: 1, .. } if cell == "c"
        )),
        "Tier-2 retirement of Parked cell must run EnsureDurable: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cell,
                epoch: 1,
                cause: cello_logic::StopCause::Evict { rebalance: false },
                ..
            } if cell == "c"
        )),
        "Tier-2 retirement of Parked cell must stop storage: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );
    assert_eq!(shell.state.parked(), 0);
}

#[test]
fn parked_cell_cancels_tier2_eviction_and_starts_runtime_before_serving() {
    let mut cfg = config(2);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_isolate_ms = Some(1_000);
    cfg.idle_evict_ms = Some(4_000);
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |effect| matches!(effect, Effect::EnsureDurable { .. }),
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 1_500,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Parked { epoch: 1 })
    );

    // Trigger Tier-2 eviction and hold EnsureDurable.
    shell.send(Event::LoadSampled {
        load: zero_load(0),
        now_mono_ms: MONO_MS + 4_500,
    });
    assert!(matches!(
        shell.state.phase("c"),
        Some(cello_logic::Phase::EnsuringDurability {
            epoch: 1,
            parked: true,
            ..
        })
    ));

    // Arriving request cancels Tier-2 eviction and starts a runtime (never
    // completes directly against a dropped isolate).
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS + 4_600,
    });
    let start_pos = effects
        .iter()
        .position(|e| matches!(e, Effect::StartRuntime { cell, epoch: 1, .. } if cell == "c"))
        .expect("must emit StartRuntime before serving");
    let complete_pos = effects
        .iter()
        .position(|e| {
            matches!(
                e,
                Effect::Complete {
                    request: 2,
                    result: Ok(cello_logic::Route::Local)
                }
            )
        })
        .expect("must complete request after Publish");
    assert!(
        start_pos < complete_pos,
        "StartRuntime must precede Route::Local completion: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Resident { epoch: 1 })
    );
}

#[test]
fn drain_flushes_parked_cells_through_full_eviction_and_release() {
    let mut cfg = config(2);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_isolate_ms = Some(1_000);
    cfg.idle_evict_ms = Some(60_000);
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |effect| matches!(effect, Effect::AdoptReleased { .. }),
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 1_500,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Parked { epoch: 1 })
    );

    let effects = shell.send(Event::ReleaseAll);
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::EnsureDurable { cell, epoch: 1, .. } if cell == "c"
        )),
        "drain must flush Parked cell durability: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cell,
                epoch: 1,
                cause: cello_logic::StopCause::Evict { rebalance: true },
                ..
            } if cell == "c"
        )),
        "drain must retire Parked cell storage: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::ReleaseOwner { cell, epoch: 1, .. } if cell == "c"
        )),
        "drain must release Parked cell ownership: {effects:?}"
    );
    assert_eq!(shell.state.parked(), 0);
}

#[test]
fn fence_stops_parked_cell_queued_in_waiting_capacity() {
    let mut cfg = config(1);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_isolate_ms = Some(1_000);
    cfg.idle_evict_ms = Some(60_000);
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |effect| matches!(effect, Effect::EnsureDurable { .. }),
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    // Park cell c (occupied -> 0), then occupy the sole slot with `other`.
    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 1_500,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Parked { epoch: 1 })
    );
    shell.send(Event::RequestAt {
        request: 2,
        cell: "other".into(),
        now_mono_ms: MONO_MS + 1_600,
    });
    shell.send(Event::ActivityFinished { request: 2 });

    // Waking c queues it in WaitingCapacity while `other` sheds (EnsureDurable held).
    shell.send(Event::RequestAt {
        request: 3,
        cell: "c".into(),
        now_mono_ms: MONO_MS + 1_700,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::WaitingCapacity)
    );

    // Fencing the node must emit StopRuntime(Fence) for c's open LTX handle.
    let fence_timer = shell
        .timers
        .iter()
        .find(|t| matches!(t, Timer::NodeLeaseFence { .. }))
        .cloned()
        .expect("node lease fence timer");
    let effects = shell.send(Event::TimerFired {
        timer: fence_timer,
        now_ms: NOW_MS + TTL_MS,
        now_mono_ms: MONO_MS + TTL_MS,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cell,
                epoch: 1,
                cause: cello_logic::StopCause::Fence,
                ..
            } if cell == "c"
        )),
        "fencing a WaitingCapacity Parked cell must emit StopRuntime(Fence): {effects:?}"
    );
}

#[test]
fn memory_pressure_shedding_retires_parked_cells() {
    let mut cfg = config(4);
    cfg.ownership_on_evict = OwnershipOnEvict::Sticky;
    cfg.idle_isolate_ms = Some(1_000);
    cfg.idle_evict_ms = Some(60_000);
    cfg.pressure = pressure::PressureConfig {
        high_bytes: Some(100),
        rss_hard_bytes: None,
    };
    let mut shell = Shell {
        state: State::new("n0", cfg),
        owners: BTreeMap::new(),
        next_etag: 1,
        local_cells: Vec::new(),
        hold: |_| false,
        held: Vec::new(),
        timers: Vec::new(),
        timer_at_mono: Vec::new(),
    };
    shell.start();

    shell.serve(1, "c");
    shell.send(Event::LoadSampled {
        load: zero_load(1),
        now_mono_ms: MONO_MS + 1_500,
    });
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Parked { epoch: 1 })
    );

    // High memory sample latches shedding with 0 resident cells: Parked cell
    // must still be retired to free SQLite/LTX memory.
    let effects = shell.send(Event::LoadSampled {
        load: pressure::Load {
            resident_cells: 0,
            rss_bytes: 200,
            in_use_bytes: 200,
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: None,
            container_reserved_bytes: 0,
        },
        now_mono_ms: MONO_MS + 2_000,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cell,
                epoch: 1,
                cause: cello_logic::StopCause::Evict { .. },
                ..
            } if cell == "c"
        )),
        "memory pressure shedding must retire Parked cells: {effects:?}"
    );
    assert_eq!(
        shell.state.phase("c"),
        Some(&cello_logic::Phase::Dormant { epoch: 1 })
    );
    assert_eq!(shell.state.parked(), 0);
}

/// L-44, second suspicion: an alarm timer that fires after the node lease
/// lapsed must neither fire the alarm nor drop it.
///
/// Authority loss is not a hiccup the process survives: the fence timer
/// halts the node at the same published expiry, and the wake entry is left
/// where it is so the successor discovers the alarm and fires it there
/// (once per fleet -- firing it here would overlap a takeover that is
/// already entitled to proceed). This asserts the drop path rather than
/// fixing it, because the state it leaves is what the successor needs: no
/// `FireAlarm`, no wake-entry change, and a halt behind it.
#[test]
fn an_alarm_due_after_the_lease_lapsed_waits_for_its_successor() {
    let mut shell = Shell::new(4, |_| false);
    shell.start();
    shell.serve(1, "a");
    // An alarm one millisecond in the past: due at the next timer fire.
    shell.observe_alarm("a", NOW_MS as i64 - 1);
    let alarm = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::CellAlarm { cell, .. } if cell == "a"))
        .cloned()
        .expect("the observed alarm arms its timer");
    // The lease was not renewed; every peer now reads this node's record as
    // dead and may already be seizing its cells.
    let effects = shell.send(Event::TimerFired {
        timer: alarm,
        now_ms: NOW_MS + TTL_MS,
        now_mono_ms: MONO_MS + TTL_MS,
    });
    assert!(
        !shell.state.node_authoritative(),
        "the lease lapsed, so the node holds no authority"
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::FireAlarm { .. })),
        "an alarm must not fire on a node that lost authority: {effects:?}"
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReconcileWakeEntry { .. })),
        "the successor's wake entry must be left untouched: {effects:?}"
    );
    // Dropped would mean lost: the alarm row belongs to the cell, and the
    // node that takes it next fires this same deadline.
    assert_eq!(
        shell.state.alarm_deadline_for_test("a"),
        Some(NOW_MS as i64 - 1),
        "the alarm stays armed for its successor"
    );
    let fence = shell
        .timers
        .iter()
        .find(|timer| matches!(timer, Timer::NodeLeaseFence { .. }))
        .cloned()
        .expect("the held lease armed its fence");
    let effects = shell.send(Event::TimerFired {
        timer: fence,
        now_ms: NOW_MS + TTL_MS,
        now_mono_ms: MONO_MS + TTL_MS,
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::Halt { .. })),
        "the lapse ends in a halt, not a node that keeps running without authority: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// The operation deadline bounds waits on store work, not the CPU-bound
/// isolate start. Under host CPU contention a healthy start can outlive the
/// wall deadline while making progress; expiring it failed cold activation
/// and left cron schedules unarmed. Fail-before: the start's op was given an
/// OperationDeadline timer.
#[test]
fn a_runtime_start_is_not_failed_by_the_operation_deadline() {
    let mut shell = Shell::new(2, |effect| {
        matches!(effect, Effect::Restore { .. } | Effect::StartRuntime { .. })
    });
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n0".into()),
            epoch: 1,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected a restore: {:?}", shell.held);
    };
    shell.send(Event::RestoreCompleted {
        op,
        result: Ok(RestoreOutcome {
            restored: true,
            alarm: None,
        }),
    });
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    let start_deadline = shell
        .timers
        .iter()
        .zip(shell.timer_at_mono.iter())
        .find_map(|(timer, at)| {
            matches!(timer, Timer::OperationDeadline { op: current } if *current == op)
                .then_some(*at)
        })
        .expect("a runtime start keeps a finite liveness deadline");
    assert_eq!(
        start_deadline,
        MONO_MS + RUNTIME_START_DEADLINE_MS,
        "the start liveness deadline is minutes-scale, not the 15 s operation deadline"
    );
    shell.hold = |_| false;
    // A slow but progressing start is allowed to finish well past the old
    // 15 s operation deadline, before the minutes-scale liveness bound.
    let effects = shell.send(Event::RuntimeStarted {
        op,
        isolate: None,
        generation: 0,
        result: Ok(()),
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Ok(_)
            }
        )),
        "the start publishes and routes the waiting request: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}

/// A stuck runtime start still has a finite liveness bound: waiters get
/// RuntimeFailed, and later requests fail fast rather than start a duplicate
/// runtime while the first executor task can still complete.
#[test]
fn a_stuck_runtime_start_times_out_without_duplicating() {
    let mut cfg = config(2);
    cfg.require_node_lease = false;
    let mut shell = Shell::with_config(
        |effect| matches!(effect, Effect::Restore { .. } | Effect::StartRuntime { .. }),
        cfg,
    );
    shell.start();
    shell.owners.insert(
        "c".into(),
        OwnerRecord {
            node: Some("n0".into()),
            epoch: 1,
            etag: "owned".into(),
        },
    );
    shell.send(Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: MONO_MS,
    });
    let Some(Effect::Restore { op, .. }) = shell.held.pop() else {
        panic!("expected a restore: {:?}", shell.held);
    };
    shell.send(Event::RestoreCompleted {
        op,
        result: Ok(RestoreOutcome {
            restored: true,
            alarm: None,
        }),
    });
    let Some(Effect::StartRuntime { op, .. }) = shell.held.pop() else {
        panic!("expected a runtime start: {:?}", shell.held);
    };
    let deadline = shell
        .timers
        .iter()
        .rev()
        .find(|timer| matches!(timer, Timer::OperationDeadline { op: current } if *current == op))
        .cloned()
        .expect("the start arms its liveness deadline");
    shell.hold = |_| false;
    let effects = shell.send(Event::TimerFired {
        timer: deadline,
        now_ms: NOW_MS + RUNTIME_START_DEADLINE_MS,
        now_mono_ms: MONO_MS + RUNTIME_START_DEADLINE_MS,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Err(RequestError::RuntimeFailed)
            }
        )),
        "the timed-out start fails its waiter: {effects:?}"
    );
    assert!(
        effects
            .iter()
            .all(|effect| !matches!(effect, Effect::StopRuntime { .. })),
        "the timed-out start is not retired while its executor can still finish: {effects:?}"
    );
    let effects = shell.send(Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms: MONO_MS + RUNTIME_START_DEADLINE_MS + 1,
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 2,
                result: Err(RequestError::RuntimeFailed)
            }
        )),
        "a request behind a stuck start fails fast: {effects:?}"
    );
    assert!(
        effects
            .iter()
            .all(|effect| !matches!(effect, Effect::StartRuntime { .. })),
        "no duplicate runtime starts while the first task is outstanding: {effects:?}"
    );
    shell.state.validate().expect("state invariant");
}
