#![allow(clippy::disallowed_methods)]

#[allow(dead_code)]
#[path = "../common/mod.rs"]
mod common;

mod cancelled_lazy_conformance;
mod fetch_api_conformance;
mod fetch_disconnect_conformance;
mod fetch_stream_body_conformance;
mod fetch_streaming_upload_conformance;
mod fetch_timeout_conformance;
mod fetch_used_body_conformance;
mod gzip_decode_conformance;
mod ingress_header_bytes_conformance;
mod js_tee_budget_conformance;
mod response_stream_budget_conformance;
mod stream_cancel_conformance;
mod stream_disconnect_conformance;
mod transform_backpressure_conformance;
