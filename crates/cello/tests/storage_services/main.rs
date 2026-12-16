#![allow(clippy::disallowed_methods)]

#[allow(dead_code)]
#[path = "../common/mod.rs"]
mod common;

mod alarm_single_flight_conformance;
mod cache_conformance;
mod cache_eviction_conformance;
mod cache_scope_conformance;
mod cron_disarm_conformance;
mod cron_rearm_conformance;
mod d1_concurrency_conformance;
mod d1_disconnect_conformance;
mod do_block_limit_conformance;
mod do_remote_conformance;
mod do_sql_boolean_compat;
mod facet_reset_conformance;
mod facet_storage_isolation;
mod queue_dlq_conformance;
mod queue_refusal_conformance;
mod static_dir_index_conformance;
mod transaction_overlap_conformance;
mod waituntil_tx_conformance;
mod workflow_budget_conformance;
