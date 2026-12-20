// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Cloudflare Artifacts-compatible repository storage and Git smart HTTP.
//!
//! Cello runs Artifacts on the fleet bucket it already owns. Git object
//! storage, compare-and-swap manifests, packs/bundles and the smart-HTTP
//! protocol are provided by `git`; this module adds the Artifacts service
//! model on top: namespace/repository metadata, repo-scoped tokens, content
//! reads, imports and forks, plus the Workers binding bridge.

pub mod host;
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

/// Whether a request path is one of the Git smart-HTTP routes served from
/// the public ingress. Non-matching `/git/...` paths stay available to the
/// Worker itself.
pub fn is_git_route(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/git/") else {
        return false;
    };
    const SUFFIXES: [&str; 4] = [
        "/info/refs",
        "/git-upload-pack",
        "/git-receive-pack",
        "/info/lfs/objects/batch",
    ];
    if SUFFIXES
        .iter()
        .any(|suffix| rest.len() > suffix.len() && rest.ends_with(suffix))
    {
        return true;
    }
    rest.rsplit_once("/lfs/objects/")
        .is_some_and(|(repo, oid)| !repo.is_empty() && !oid.is_empty() && !oid.contains('/'))
}

/// Serve a Git smart-HTTP request from the public ingress.
///
/// The public remote URL is `{origin}/git/{namespace}/{repo}.git`. The
/// `git` router expects the repository path at the root, so strip the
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
    match service.router().oneshot(request).await {
        Ok(response) => Some(response),
        Err(never) => match never {},
    }
}

#[cfg(test)]
mod tests {
    use super::is_git_route;
    use super::meta::*;

    #[test]
    fn git_routes_match_only_smart_http_endpoints() {
        for path in [
            "/git/default/demo.git/info/refs",
            "/git/default/demo.git/git-upload-pack",
            "/git/default/demo.git/git-receive-pack",
            "/git/default/demo.git/info/lfs/objects/batch",
            "/git/default/demo.git/lfs/objects/abc123",
        ] {
            assert!(is_git_route(path), "{path}");
        }
        for path in [
            "/git/status",
            "/git/default/demo.git",
            "/git/default/demo.git/",
            "/git/default/demo.git/lfs/objects/",
            "/git/default/demo.git/lfs/objects/a/b",
            "/other/info/refs",
        ] {
            assert!(!is_git_route(path), "{path}");
        }
    }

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
