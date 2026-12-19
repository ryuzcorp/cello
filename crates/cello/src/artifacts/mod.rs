// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Cloudflare Artifacts-compatible repository storage and Git smart HTTP.
//!
//! Cello runs Artifacts on the fleet bucket it already owns. Git object
//! storage, compare-and-swap manifests, packs/bundles and the smart-HTTP
//! protocol are provided by `ryuz_git`; this module adds the Artifacts service
//! model on top: namespace/repository metadata, repo-scoped tokens, content
//! reads, imports and forks, plus the Workers binding bridge.

pub mod meta;
pub mod service;
pub mod store;

pub use service::ArtifactsService;

use std::sync::OnceLock;

use axum::body::Body;
use axum::http::Request;
use axum::response::Response;

static SERVICE: OnceLock<ArtifactsService> = OnceLock::new();

/// Install the process's Artifacts service once a fleet bucket is open.
pub fn install_service(service: ArtifactsService) {
    let _ = SERVICE.set(service);
}

pub fn service() -> Option<&'static ArtifactsService> {
    SERVICE.get()
}

/// Serve a Git smart-HTTP request from the public ingress.
///
/// The public remote URL is `{origin}/git/{namespace}/{repo}.git`. The
/// `ryuz_git` router expects the repository path at the root, so strip the
/// `/git` prefix before dispatching. Returns `None` when no Artifacts service
/// is installed or the path is not a Git route.
pub async fn serve_git(request: hyper::Request<hyper::body::Incoming>) -> Option<Response> {
    let service = SERVICE.get()?;
    let path = request.uri().path();
    if !path.starts_with("/git/") {
        return None;
    }
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or_else(|| path.to_string(), |value| value.as_str().to_string());
    let stripped = path_and_query.strip_prefix("/git")?;
    if !stripped.starts_with('/') {
        return None;
    }
    let uri: axum::http::Uri = stripped.parse().ok()?;
    let (mut parts, body) = request.into_parts();
    parts.uri = uri;
    let request = Request::from_parts(parts, Body::new(body));
    use tower::ServiceExt as _;
    match service.router().clone().oneshot(request).await {
        Ok(response) => Some(response),
        Err(never) => match never {},
    }
}

#[cfg(test)]
mod tests {
    use super::meta::*;

    #[test]
    fn repo_names_and_namespaces_follow_the_artifacts_charset() {
        assert!(validate_namespace("default").is_ok());
        assert!(validate_namespace("a").is_err());
        assert!(validate_namespace("bad/value").is_err());
        assert!(validate_repo_name("starter-repo.v1_x").is_ok());
        assert!(validate_repo_name(".hidden").is_err());
        assert!(validate_repo_name("").is_err());
    }
}
