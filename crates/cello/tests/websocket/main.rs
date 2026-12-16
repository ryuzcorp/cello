#![allow(clippy::disallowed_methods)]

#[allow(dead_code)]
#[path = "../common/mod.rs"]
mod common;

mod do_later_ws_conformance;
mod do_ws_conformance;
mod ws_close_conformance;
mod ws_early_events_conformance;
mod ws_loader_upgrade_conformance;
mod ws_pre_accept_attachment_conformance;
mod ws_reset_handshake_conformance;
mod ws_unaccepted_backlog_conformance;
