// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! The V8 surface over an `artifacts` binding.
//!
//! A binding is a capability over one Artifacts namespace. Repository
//! metadata and repo-scoped tokens live in the fleet bucket under the
//! `artifacts/` prefix; Git objects, manifests and smart HTTP are served by
//! `git` on the same bucket. The binding returns a JSON envelope with an
//! explicit error `{code, numericCode, message}` so the JS shim can throw an
//! `ArtifactsError` carrying Cloudflare's error code without losing it in a
//! generic V8 exception.

use super::*;

use crate::artifacts::meta::ArtifactsError;
use serde_json::Value;

fn error_envelope(error: &ArtifactsError) -> String {
    serde_json::json!({
        "ok": false,
        "error": {
            "code": error.code,
            "numericCode": error.numeric_code,
            "message": error.message,
        },
    })
    .to_string()
}

pub(super) fn op_artifacts_call(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let namespace = args.get(0).to_rust_string_lossy(scope);
    let operation = args.get(1).to_rust_string_lossy(scope);
    let request_text = args.get(2).to_rust_string_lossy(scope);
    let request = serde_json::from_str::<Value>(&request_text);
    let Some(event) = event_context(scope) else {
        return retired_event_throw(scope);
    };
    let declared = super::binding_policy::caller_config(scope).is_some_and(|config| {
        config
            .artifacts_bindings
            .iter()
            .any(|(_, bound)| bound == &namespace)
    });
    if !declared {
        let body = error_envelope(&ArtifactsError::new(
            "GATE_DENIED",
            10004,
            format!("Artifacts namespace {namespace:?} is not bound in this Worker"),
        ));
        let id = asyncrt::enqueue(async move { Ok::<String, String>(body) });
        rv.set(promise_for(scope, id));
        return;
    }
    // Lifecycle, token and write operations are durable state changes; they
    // take the same output gate as R2 writes. Content and metadata reads do
    // not need a write gate because they commit nothing.
    let write = matches!(
        operation.as_str(),
        "create" | "delete" | "import" | "fork" | "create_token" | "revoke_token"
    );
    let gate = write.then(|| egress_gate_request(&event, cello_logic::Channel::R2));
    let id = asyncrt::enqueue(async move {
        if let Some(gate) = gate {
            if let Err(error) = await_egress_gate(gate).await {
                return Ok(error_envelope(&ArtifactsError::internal(error)));
            }
        }
        let request = match request {
            Ok(value) => value,
            Err(error) => {
                return Ok(error_envelope(&ArtifactsError::invalid_input(format!(
                    "invalid Artifacts request: {error}"
                ))));
            }
        };
        let Some(service) = crate::artifacts::service() else {
            return Ok(error_envelope(&ArtifactsError::internal(
                "Artifacts service is not installed on this node",
            )));
        };
        match service.call(&namespace, &operation, &request).await {
            Ok(value) => Ok(serde_json::json!({ "ok": true, "value": value }).to_string()),
            Err(error) => Ok(error_envelope(&error)),
        }
    });
    rv.set(promise_for(scope, id));
}
