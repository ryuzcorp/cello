#![allow(clippy::disallowed_methods)]

#[allow(dead_code)]
#[path = "../common/mod.rs"]
mod common;

mod abort_drain_conformance;
mod abort_timeout_conformance;
mod abort_timer_conformance;
mod array_buffer_cap_conformance;
mod background_timers_conformance;
mod continuation_resume_conformance;
mod cpu_limit_conformance;
mod exec_carrier_conformance;
mod exec_signal_conformance;
mod globals_compat;
mod late_waituntil_conformance;
mod loader_abort_conformance;
mod loader_imports_conformance;
mod rpc_dispose_conformance;
mod rpc_stub_conformance;
mod runtime_isolate_conformance;
mod shared_waiter_conformance;
mod svc_abort_conformance;
mod svc_do_stub_conformance;
mod svc_stub_wait_conformance;
mod timer_shared_conformance;
mod woken_outbound_conformance;
