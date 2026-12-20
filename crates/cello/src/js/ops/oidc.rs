// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! The V8 surface over Cloudflare-compatible `oidc_tokens` and
//! `federated_credentials` bindings.
//!
//! `oidc_tokens` mints a short-lived JWT for the calling Worker's identity.
//! `federated_credentials` authorizes one host-sent request using a provider
//! credential exchanged and cached host-side; the provider credential itself
//! never crosses into the isolate. Both ops resolve their binding from the
//! isolate's own `WorkerConfig`, never from script input.

use super::*;

/// Clear any cancellation marks published for this direct op on every exit,
/// including early errors and cancellation during credential preparation.
struct RequestCancellationCleanup(RequestId);

impl Drop for RequestCancellationCleanup {
    fn drop(&mut self) {
        super::clear_request_cancellation(self.0);
    }
}

/// An opaque error reference for failures whose details stay host-side (such
/// as provider credentials or signing key material). One random 8-byte token
/// lets an operator join the guest-visible error to the host log.
fn internal_reference_error(context: &str, error: Option<&anyhow::Error>) -> String {
    let mut bytes = [0_u8; 8];
    getrandom::fill(&mut bytes).expect("OS random source unavailable");
    let reference = hex::encode(bytes);
    match error {
        Some(error) => tracing::error!(%error, %reference, "OIDC binding: {context}"),
        None => tracing::error!(%reference, "OIDC binding: {context}"),
    }
    format!("Internal error (reference: {reference})")
}

pub(super) fn op_oidc_get_token(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(_context) = event_context(scope) else {
        return retired_event_throw(scope);
    };
    let binding_name = args.get(0).to_rust_string_lossy(scope);
    let Some(config) = super::binding_policy::caller_config(scope) else {
        rv.set(rejected_promise(scope, "authorization_error"));
        return;
    };
    let Some(binding) = config
        .oidc_tokens
        .iter()
        .find(|binding| binding.environment == binding_name)
        .cloned()
    else {
        rv.set(rejected_promise(scope, "authorization_error"));
        return;
    };
    let Some(service) = crate::oidc::service() else {
        rv.set(rejected_promise(
            scope,
            &internal_reference_error("OIDC service is not installed on this node", None),
        ));
        return;
    };
    let identity = service.identity(&config.script_name, &config.version);
    let id = asyncrt::enqueue(async move {
        match service.issue_token(&binding, &identity).await {
            Ok(token) => Ok(token),
            Err(error) => Err(internal_reference_error("getToken failed", Some(&error))),
        }
    });
    rv.set(promise_for(scope, id));
}

pub(super) fn op_oidc_federated_fetch(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(context) = event_context(scope) else {
        return retired_event_throw(scope);
    };
    if let Err(error) = context.charge_subrequest() {
        return loader_throw(scope, &error);
    }
    let compat = scope
        .get_slot::<Arc<BundleFs>>()
        .map(|bundle| bundle.config.compat)
        .unwrap_or_default();
    let binding_name = args.get(0).to_rust_string_lossy(scope);
    let Some(config) = super::binding_policy::caller_config(scope) else {
        return loader_throw(scope, "authorization_error");
    };
    let Some(binding) = config
        .federated_credentials
        .iter()
        .find(|binding| binding.environment == binding_name)
        .cloned()
    else {
        return loader_throw(scope, "authorization_error");
    };
    let script_name = config.script_name.clone();
    let version = config.version.clone();
    let method = args.get(1).to_rust_string_lossy(scope);
    let url = args.get(2).to_rust_string_lossy(scope);
    let body_arg = args.get(3);
    let stream_arg = args.get(5);
    let body: Option<RequestBody> = if body_arg.is_undefined() || body_arg.is_null() {
        None
    } else if stream_arg.is_number() {
        Some(RequestBody::Stream(
            stream_arg.number_value(scope).unwrap_or(0.0) as u64,
        ))
    } else {
        match view_bytes(body_arg) {
            Some(bytes) => Some(RequestBody::Bytes(bytes.into())),
            None => return loader_throw(scope, "fetch: the request body is not a typed array"),
        }
    };
    let raw_headers = args.get(4).to_rust_string_lossy(scope);
    let headers: Vec<(String, String)> = match serde_json::from_str(&raw_headers) {
        Ok(headers) => headers,
        Err(error) => {
            return loader_throw(
                scope,
                &format!("fetch: the request headers are not a name/value list: {error}"),
            )
        }
    };
    // The host frames the request body itself (see op_fetch): a
    // worker-supplied content-length or transfer-encoding describes a body
    // the host already holds and would frame this one wrongly.
    let headers: Vec<(String, String)> = headers
        .into_iter()
        .filter(|(name, _)| {
            !name.eq_ignore_ascii_case("content-length")
                && !name.eq_ignore_ascii_case("transfer-encoding")
        })
        .collect();
    let cancellable = args.get(6).boolean_value(scope);
    let expected_length = args.get(7).number_value(scope).and_then(|length| {
        (length.is_finite()
            && (0.0..18446744073709551616.0).contains(&length)
            && length.fract() == 0.0)
            .then_some(length as u64)
    });
    let has_body = body.is_some();
    let mut body_guard = match body.as_ref().and_then(RequestBody::stream_id) {
        Some(stream_id) => match transfer_own_body_stream(scope, stream_id) {
            Some(guard) => guard,
            None => return loader_throw(scope, "fetch: the body stream is not owned"),
        },
        None => RequestBodyGuard(None),
    };
    // The tenant egress policy, judged before anything is sent.
    let egress_policy = crate::egress::EgressPolicy::global();
    let client = if !egress_policy.is_open() && egress_policy.has_port_scoped_entries() {
        tenant_pinned_client(&egress_policy, crate::egress::initial_hop_port(&url))
    } else {
        HTTP_MANUAL.get_or_init(tenant_manual_client).clone()
    };
    let gate = egress_gate_request(&context, cello_logic::Channel::Fetch);
    // Shares the cancel registry, id encoding and `__do_call_cancel` op with
    // ordinary fetches, so background expiry and shutdown stop this call too.
    let (request_id, mut cancel, cancel_guard) = {
        let request_id = next_do_request_id();
        let (cancel_sender, cancel_receiver) = tokio::sync::oneshot::channel();
        do_call_cancels()
            .lock()
            .unwrap()
            .insert(request_id, (cancel_sender, None));
        context.record_child_cancel(request_id);
        maybe_record_adopted_call(scope, &context, request_id);
        (
            request_id,
            cancel_receiver,
            Some(DoCallCancelGuard::new(request_id)),
        )
    };
    let stream_service = http_stream_service();
    let cancellation_cleanup = RequestCancellationCleanup(request_id);
    let id = asyncrt::enqueue(async move {
        // Held, not disarmed: every early return below removes the registry
        // entry as the guard drops. The cancellation cleanup is captured by
        // the future so even an unpolled drop clears its marks.
        let _cancel_guard = cancel_guard;
        let _cancellation_cleanup = cancellation_cleanup;
        await_egress_gate(gate).await?;
        // Judge the destination before anything leaves the process.
        if let Err(refusal) = crate::egress::check_fetch_url(&egress_policy, &url).await {
            let (scheme, host, port) = crate::egress::log_target_parts(&url)
                .unwrap_or_else(|| ("?".to_string(), refusal.host.clone(), 0));
            tracing::warn!(
                event = "egress_refused",
                scheme = %scheme,
                host = %host,
                port = port,
                ip = %refusal.ip,
                reason = refusal.reason,
                "worker egress refused"
            );
            return Err(crate::egress::fetch_refusal_message(&refusal));
        }
        let Some(service) = crate::oidc::service() else {
            return Err(internal_reference_error(
                "OIDC service is not installed on this node",
                None,
            ));
        };
        let identity = service.identity(&script_name, &version);
        let request = crate::oidc::FederatedRequest {
            method: &method,
            url: &url,
            headers: &headers,
            has_body,
        };
        let (prepared, torn_down) = crate::asyncrt::select_biased! {
            "a cancel that is ready wins a tie during credential preparation, \
             so an aborted request stops further provider exchanges";
            _ = &mut cancel => (None, !take_explicit_abort(request_id)),
            result = service.authorize_federated(&client, &binding, &identity, &request) => {
                (Some(result), false)
            }
        };
        if torn_down {
            return Ok(asyncrt::OpOut::Dropped);
        }
        let Some(prepared) = prepared else {
            return Err("fetch: the request was aborted".to_string());
        };
        let prepared = prepared?;
        let crate::oidc::PreparedFederated {
            url: signed_url,
            headers: signed_headers,
            cache_key,
            credential_issued_at,
        } = prepared;
        let m = reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::GET);
        let mut rb = client.request(m, &signed_url);
        // A worker-named `accept-encoding` takes the body raw; otherwise the
        // runtime owns the coding and decodes a gzip/deflate response. Judge
        // the final signed header list: a provider may strip it.
        let auto_decode = !signed_headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("accept-encoding"));
        let empty_body_needs_length = body
            .as_ref()
            .is_some_and(|body| matches!(body, RequestBody::Bytes(bytes) if bytes.is_empty()));
        for (name, value) in signed_headers {
            let header_value = match reqwest::header::HeaderValue::from_bytes(value.as_bytes()) {
                Ok(header_value) => header_value,
                Err(error) => return Err(format!("fetch: {error}")),
            };
            rb = rb.header(name, header_value);
        }
        if let Some(body) = body {
            rb = match body {
                RequestBody::Absent => rb,
                RequestBody::Bytes(bytes) => rb.body(bytes),
                RequestBody::Stream(stream_id) => match body_guard.take_stream(stream_id) {
                    Ok(stream) => {
                        if let Some(length) = expected_length {
                            rb = rb.header(reqwest::header::CONTENT_LENGTH, length);
                        }
                        rb.body(reqwest::Body::wrap_stream(stream))
                    }
                    Err(error) => return Err(error),
                },
            };
        }
        if empty_body_needs_length {
            rb = rb.header(reqwest::header::CONTENT_LENGTH, 0);
        }
        // The budget bounds connect, send and the response head; a live
        // response body keeps streaming under the HTTP stream idle bound.
        let fetch_timeout = crate::env_vars::positive_or("CELLO_FETCH_TIMEOUT_S", 120)
            .expect("validated CELLO_FETCH_TIMEOUT_S")
            .min(crate::env_vars::MAX_TIMEOUT_SECONDS);
        let timeout_error = format!("fetch: no response head within {fetch_timeout} s");
        let now_ms = unix_now_ms();
        let fetch_deadline_ms = now_ms.saturating_add(fetch_timeout.saturating_mul(1_000) as i64);
        let head_timeout = std::time::Duration::from_millis(fetch_timeout.saturating_mul(1_000));
        let send = async move {
            match crate::asyncrt::timeout(head_timeout, rb.send()).await {
                Ok(Ok(response)) => Ok(response),
                Ok(Err(error)) => Err(fetch_request_error(
                    &error,
                    compat.fetch_invalid_response_type_error,
                )),
                Err(_) => Err(timeout_error),
            }
        };
        let (sent, torn_down) = crate::asyncrt::select_biased! {
            "a cancel that is ready wins a tie, so an aborted request never \
             hands back a response and never leaves a body stream nobody reads";
            // Consume the explicit mark here, not just peek it: a direct
            // call has no callee entry to take it.
            _ = &mut cancel => (None, !take_explicit_abort(request_id)),
            result = send => (Some(result), false),
        };
        // Swallow a teardown published for this call so it cannot leak.
        take_request_cancellation(Some(request_id));
        if torn_down {
            return Ok(asyncrt::OpOut::Dropped);
        }
        let Some(sent) = sent else {
            return Err("fetch: the request was aborted".to_string());
        };
        let resp = sent?;
        let status = resp.status().as_u16();
        if status == 401 {
            service.evict_after_unauthorized(&cache_key, credential_issued_at);
        }
        let final_url = resp.url().clone();
        let encoding = crate::http_streams::fetch_body_encoding(&resp, auto_decode);
        let response_headers = resp
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_string(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect::<Vec<_>>();
        // A null-body status carries no body; drop the response and register
        // no stream so the harness hands the Worker a null body.
        if matches!(status, 101 | 204 | 205 | 304) {
            drop(resp);
            return Ok(asyncrt::OpOut::from(
                serde_json::json!({
                    "status": status,
                    "headers": response_headers,
                    "url": final_url.as_str(),
                    "redirected": false,
                    "fetchDeadlineMs": fetch_deadline_ms,
                    "bodyBytes": [],
                })
                .to_string(),
            ));
        }
        let source = match encoding {
            crate::http_streams::FetchBodyEncoding::Identity => {
                HttpStreamSource::Stream(crate::http_streams::response_body_stream(resp))
            }
            coding => HttpStreamSource::Stream(crate::http_streams::idle_bounded_stream(
                crate::http_streams::decoded_fetch_stream(resp, coding),
            )),
        };
        let Some(stream_id) = stream_service.register_source(source) else {
            return Err(format!("fetch: {HTTP_STREAM_REGISTRATION_CLOSED}"));
        };
        Ok(asyncrt::OpOut::from(
            serde_json::json!({
                "status": status,
                "streamId": stream_id,
                "headers": response_headers,
                "url": final_url.as_str(),
                "redirected": false,
                "fetchDeadlineMs": fetch_deadline_ms,
            })
            .to_string(),
        ))
    });
    let promise = promise_for(scope, id);
    if cancellable {
        attach_cancel_id(scope, promise, request_id);
    }
    rv.set(promise);
}
