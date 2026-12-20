#![allow(clippy::disallowed_methods)]

#[allow(dead_code)]
#[path = "../common/mod.rs"]
mod common;

mod compat_flags_boot_conformance;
mod deploy_oidc_json;
mod deploy_secrets_conformance;
mod disk_full_conformance;
mod drain_outcome_conformance;
mod env_probe_conformance;
mod hermetic_spawn_guardrail;
mod node_identity_conformance;
mod retire_leftover_conformance;
mod shutdown_children_conformance;
mod staged_invoke;
mod telemetry_http_conformance;
mod trace_context_conformance;
