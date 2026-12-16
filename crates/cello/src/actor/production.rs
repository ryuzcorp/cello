// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): drain immediately-ready effect completions and
// deliver bucket durability proofs highest-position first so concurrent gates
// from one upload round share one VerifyOwnership read.

//! The production selector for the Actor execution domain.

use super::*;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;

/// Order bucket-proof `DurableReached` completions descending by position in
/// place while leaving every other completion at its original slot.
fn order_completed_batch(batch: &mut [CompletedEffect]) {
    let mut slots: Vec<usize> = Vec::new();
    for (idx, item) in batch.iter().enumerate() {
        if matches!(
            item.event,
            Event::DurableReached {
                result: Ok(_),
                source: cello_logic::ProofSource::Bucket,
                ..
            }
        ) {
            slots.push(idx);
        }
    }
    if slots.len() <= 1 {
        return;
    }
    let mut gates: Vec<(u64, CompletedEffect)> = slots
        .iter()
        .map(|&idx| {
            let pos = match batch[idx].event {
                Event::DurableReached {
                    result: Ok(pos), ..
                } => pos,
                _ => unreachable!(),
            };
            let placeholder = CompletedEffect::plain(Event::DurableReached {
                op: 0,
                result: Ok(0),
                source: cello_logic::ProofSource::Bucket,
            });
            (pos, std::mem::replace(&mut batch[idx], placeholder))
        })
        .collect();
    gates.sort_unstable_by_key(|item| std::cmp::Reverse(item.0));
    for (slot, (_, effect)) in slots.into_iter().zip(gates) {
        batch[slot] = effect;
    }
}

impl Actor {
    /// Runs the production start-select-step loop.
    ///
    /// This selector stays unbiased because production permits every
    /// ready-input order. Direct callers can use [`Actor::start`] and
    /// [`Actor::step`] without this raw Tokio select.
    pub async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Message>) {
        let mut effects = FuturesUnordered::new();
        let mut delays = DelayQueue::new();
        let mut timer_slots = TimerSlots::<delay_queue::Key>::default();
        let mut out = StepOutput::default();
        self.start(&mut out);
        drain_step_output(&mut out, &mut effects, &mut delays, &mut timer_slots);
        loop {
            crate::asyncrt::select! {
                message = rx.recv() => {
                    let Some(message) = message else {
                        break;
                    };
                    self.step(ActorInput::Message(message), &mut out);
                    // Drain immediately-ready messages in a bounded burst so
                    // high-QPS warm reads amortize Tokio select/poll overhead
                    // without starving timers or effect completions.
                    for _ in 0..63 {
                        match rx.try_recv() {
                            Ok(next) => self.step(ActorInput::Message(next), &mut out),
                            Err(mpsc::error::TryRecvError::Empty) => break,
                            Err(mpsc::error::TryRecvError::Disconnected) => {
                                drain_step_output(&mut out, &mut effects, &mut delays, &mut timer_slots);
                                return;
                            }
                        }
                    }
                }
                Some(completed) = effects.next(), if !effects.is_empty() => {
                    let mut batch = vec![completed];
                    while let Some(Some(next)) = effects.next().now_or_never() {
                        batch.push(next);
                    }
                    order_completed_batch(&mut batch);
                    for completed in batch {
                        self.step(ActorInput::Completed(completed), &mut out);
                    }
                }
                Some(expired) = delays.next(), if !delays.is_empty() => {
                    let arm = expired.into_inner();
                    if timer_slots.fire(&arm.slot, arm.ordinal).is_some() {
                        self.step(ActorInput::TimerFired(arm.timer), &mut out);
                    }
                }
            }
            drain_step_output(&mut out, &mut effects, &mut delays, &mut timer_slots);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_completed_batch_delivers_bucket_proofs_highest_position_first() {
        let mut batch = vec![
            CompletedEffect::plain(Event::OwnershipVerified {
                op: 99,
                result: Ok(()),
            }),
            CompletedEffect::plain(Event::DurableReached {
                op: 1,
                result: Ok(10),
                source: cello_logic::ProofSource::Bucket,
            }),
            CompletedEffect::plain(Event::DurableReached {
                op: 2,
                result: Ok(20),
                source: cello_logic::ProofSource::Fleet,
            }),
            CompletedEffect::plain(Event::DurableReached {
                op: 3,
                result: Ok(30),
                source: cello_logic::ProofSource::Bucket,
            }),
            CompletedEffect::plain(Event::DurableReached {
                op: 4,
                result: Ok(25),
                source: cello_logic::ProofSource::Bucket,
            }),
        ];
        order_completed_batch(&mut batch);
        let summary: Vec<(u64, u64)> = batch
            .iter()
            .map(|item| match item.event {
                Event::OwnershipVerified { op, .. } => (op, 0),
                Event::DurableReached {
                    op,
                    result: Ok(pos),
                    ..
                } => (op, pos),
                _ => panic!("unexpected event"),
            })
            .collect();
        assert_eq!(summary, vec![(99, 0), (3, 30), (2, 20), (4, 25), (1, 10)]);
    }
}
