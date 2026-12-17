//! Shared TLS trust roots, HTTP header wire validation, SSRF-safe tenant
//! egress policy, and outbound WebSocket dialing.

pub mod egress;
pub mod header_bytes;
pub mod tls_roots;
pub mod ws_client;
