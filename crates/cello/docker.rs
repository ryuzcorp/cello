// Modified by Ryuz Corp (Cello): bounded control calls; tiered lifecycle bound.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A minimal Docker Engine API client over the daemon's unix socket.
//!
//! One HTTP/1.1 connection per call: the daemon is local, the calls are
//! rare (a container starts once), and a pooled client would have to be
//! taught about hijacked exec streams and long-polled waits anyway. Podman
//! serves the same API on its own socket, so nothing here names Docker
//! beyond the default socket path.

use crate::asyncrt;
use anyhow::{anyhow, Context};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_TYPE, HOST, UPGRADE};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixStream;

/// Unversioned paths: the daemon answers with its newest API, and every
/// call here uses fields that have been stable since API 1.24. A pinned
/// version is refused by a daemon whose minimum moved past it, which Docker
/// 29 did for 1.41.
const API: &str = "";

/// How long a single-shot control call waits for the daemon: killing,
/// signaling, inspecting, or resizing a container or exec, and the
/// network and image-inspect calls around them. Container create,
/// start, and remove get the longer `LIFECYCLE_TIMEOUT`. The daemon
/// answers these in milliseconds; past this bound it is wedged, and
/// the call fails instead of pinning its event forever (several run
/// under the IoContext lifetime, which the event waits out). Waits,
/// hijacked streams, and image transfers are inherently long and stay
/// unbounded: `call`, `post_octets`, and `hijack`.
pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a container lifecycle call waits for the daemon: create,
/// start, and remove. These touch storage and the runtime, so a
/// healthy call can legitimately take seconds: a force-remove unlinks
/// the whole writable layer (a large layer on slow disk exceeds 10 s),
/// a start under a sandboxed runtime measures seconds cold, and a
/// loaded host queues daemon ops with no SLA. 60 s is the docker-py
/// and Ansible default; past it the daemon is wedged, and the call
/// fails instead of pinning its event. The retry loops in
/// `container.rs` share this as their aggregate budget.
pub(crate) const LIFECYCLE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct Docker {
    socket: PathBuf,
    /// Every request this client sends, in order, for the engine
    /// conformance lanes: tests grab the client they hand the engine, run
    /// a real lifecycle, and match the captured requests against the
    /// engine manifest. Compiled out of production builds.
    #[cfg(test)]
    capture: Option<std::sync::Arc<std::sync::Mutex<Vec<CapturedRequest>>>>,
}

/// One request as it went on the wire, for manifest conformance.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct CapturedRequest {
    pub method: String,
    /// The request path including its query, exactly as built.
    pub path: String,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

/// A raw bidirectional stream the daemon hijacked for an exec or attach.
pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

pub struct Reply {
    pub status: StatusCode,
    pub body: Bytes,
}

impl Reply {
    pub fn json(&self) -> anyhow::Result<serde_json::Value> {
        serde_json::from_slice(&self.body).context("decode Docker response")
    }

    /// The daemon's `message` field, or the raw body.
    pub fn message(&self) -> String {
        self.json()
            .ok()
            .and_then(|value| value.get("message")?.as_str().map(str::to_string))
            .unwrap_or_else(|| String::from_utf8_lossy(&self.body).into_owned())
    }
}

impl Docker {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
            #[cfg(test)]
            capture: None,
        }
    }

    /// Start recording the requests this client sends. Test-only: the
    /// engine conformance lanes validate the captured traffic against the
    /// committed manifest, so an entry that stops describing a real
    /// request fails CI instead of passing the generator-only drift test.
    #[cfg(test)]
    pub(crate) fn with_capture(mut self) -> Self {
        self.capture = Some(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
        self
    }

    #[cfg(test)]
    pub(crate) fn captured(&self) -> Vec<CapturedRequest> {
        self.capture
            .as_ref()
            .map(|capture| capture.lock().unwrap().clone())
            .unwrap_or_default()
    }

    #[cfg(test)]
    fn record(&self, method: &str, path: &str, content_type: &str, body: &[u8]) {
        if let Some(capture) = &self.capture {
            capture.lock().unwrap().push(CapturedRequest {
                method: method.to_string(),
                path: path.to_string(),
                content_type: Some(content_type.to_string()),
                body: body.to_vec(),
            });
        }
    }

    /// The daemon socket: `DOCKER_HOST` when it names a unix socket, else
    /// the first of the well-known paths that exists. Docker Desktop and
    /// OrbStack put theirs under the home directory; Linux under `/var/run`.
    pub fn discover() -> Option<Self> {
        if let Ok(host) = std::env::var("DOCKER_HOST") {
            let path = host.strip_prefix("unix://")?;
            return Some(Self::new(path));
        }
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let candidates = [
            Some(PathBuf::from("/var/run/docker.sock")),
            home.as_ref()
                .map(|home| home.join(".orbstack/run/docker.sock")),
            home.as_ref()
                .map(|home| home.join(".docker/run/docker.sock")),
            Some(PathBuf::from("/run/podman/podman.sock")),
        ];
        // A connect, not a stat: the socket is a daemon's, not node
        // storage, and a stale socket file without a daemon behind it must
        // not win over the next candidate.
        candidates
            .into_iter()
            .flatten()
            .find(|path| std::os::unix::net::UnixStream::connect(path).is_ok())
            .map(Self::new)
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Which daemon serves this socket, from `GET /version`. A daemon
    /// that does not answer keeps Docker behavior: every option Cello
    /// sends is Docker's, so an unknown answer must not flip Podman
    /// handling on.
    pub async fn engine_kind(&self) -> EngineKind {
        let version = self
            .call_control("GET", "/version", None, "inspect server version")
            .await
            .ok()
            .and_then(|reply| reply.json().ok());
        version.map_or(EngineKind::Docker, |version| engine_kind_of(&version))
    }

    async fn connect(&self) -> anyhow::Result<UnixStream> {
        UnixStream::connect(&self.socket).await.with_context(|| {
            format!(
                "connect to the container engine at {}",
                self.socket.display()
            )
        })
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: Bytes,
    ) -> anyhow::Result<Request<Full<Bytes>>> {
        Request::builder()
            .method(method)
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(body))
            .context("build Docker request")
    }

    async fn send(
        &self,
        request: Request<Full<Bytes>>,
    ) -> anyhow::Result<(
        Response<Incoming>,
        hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    )> {
        let stream = self.connect().await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .context("HTTP handshake with the container engine")?;
        drive(connection);
        let response = sender
            .send_request(request)
            .await
            .context("send request to the container engine")?;
        Ok((response, sender))
    }

    /// One call, whole body. A long-polled `wait` is fine here: the body
    /// arrives only when the container exits.
    pub async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> anyhow::Result<Reply> {
        let body = match body {
            Some(value) => Bytes::from(serde_json::to_vec(&value)?),
            None => Bytes::new(),
        };
        #[cfg(test)]
        let recorded = body.clone();
        let request = self.request(method, path, body)?;
        let (response, _sender) = self.send(request).await?;
        // Record after the send: a socket failure must not count as an
        // attempted request in the manifest-conformance lanes.
        #[cfg(test)]
        self.record(method, path, "application/json", &recorded);
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .context("read Docker response")?
            .to_bytes();
        Ok(Reply { status, body })
    }

    /// `call`, failing on any non-success status with the daemon's message.
    pub async fn expect(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
    ) -> anyhow::Result<Reply> {
        let reply = self.call(method, path, body).await?;
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    /// One control call, whole body, answered within `CONTROL_TIMEOUT`.
    /// For the single-shot calls the daemon answers in milliseconds
    /// (see the constant); a wedged daemon fails the call instead of
    /// pinning the event that waits out the op.
    pub async fn call_control(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
    ) -> anyhow::Result<Reply> {
        self.call_with_timeout(method, path, body, what, CONTROL_TIMEOUT)
            .await
    }

    /// `call_control` with an explicit bound, so tests inject a short
    /// one instead of waiting out the production bound.
    #[cfg(test)]
    pub(crate) async fn call_control_with_timeout(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
        timeout: Duration,
    ) -> anyhow::Result<Reply> {
        self.call_with_timeout(method, path, body, what, timeout)
            .await
    }

    /// `call_control`, failing on any non-success status with the
    /// daemon's message.
    pub async fn expect_control(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
    ) -> anyhow::Result<Reply> {
        let reply = self.call_control(method, path, body, what).await?;
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    /// One lifecycle call, whole body, answered within `LIFECYCLE_TIMEOUT`.
    /// For container create, start, and remove (see the constant); a
    /// wedged daemon fails the call instead of pinning the event that
    /// waits out the op.
    pub async fn call_lifecycle(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
    ) -> anyhow::Result<Reply> {
        self.call_with_timeout(method, path, body, what, LIFECYCLE_TIMEOUT)
            .await
    }

    /// `call_lifecycle` with an explicit bound, so tests inject a short
    /// one instead of waiting out the production bound.
    #[cfg(test)]
    pub(crate) async fn call_lifecycle_with_timeout(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
        timeout: Duration,
    ) -> anyhow::Result<Reply> {
        self.call_with_timeout(method, path, body, what, timeout)
            .await
    }

    /// `call_lifecycle`, failing on any non-success status with the
    /// daemon's message.
    pub async fn expect_lifecycle(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
    ) -> anyhow::Result<Reply> {
        let reply = self.call_lifecycle(method, path, body, what).await?;
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    async fn call_with_timeout(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
        timeout: Duration,
    ) -> anyhow::Result<Reply> {
        match asyncrt::timeout(timeout, self.call(method, path, body)).await {
            Ok(result) => result,
            Err(_) => Err(anyhow!(
                "container engine did not answer {what} within {timeout:?}"
            )),
        }
    }

    /// Upload a request body that is not JSON: `POST /images/load` takes a
    /// tar. The whole body is in memory, which bounds an image at what a
    /// node can hold; a streaming upload is the next step when an image
    /// outgrows that.
    pub async fn post_octets(&self, path: &str, body: Bytes, what: &str) -> anyhow::Result<Reply> {
        #[cfg(test)]
        let recorded = body.clone();
        let request = Request::builder()
            .method("POST")
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/x-tar")
            .body(Full::new(body))
            .context("build Docker request")?;
        let (response, _sender) = self.send(request).await?;
        #[cfg(test)]
        self.record("POST", path, "application/x-tar", &recorded);
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .context("read Docker response")?
            .to_bytes();
        let reply = Reply { status, body };
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    /// `POST /exec/{id}/start` with `Upgrade: tcp`: the daemon answers 101
    /// and the connection becomes the process's stdin and its multiplexed
    /// stdout/stderr. The returned stream is that connection.
    pub async fn hijack(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> anyhow::Result<Box<dyn Stream>> {
        let body = Bytes::from(serde_json::to_vec(&body)?);
        #[cfg(test)]
        let recorded = body.clone();
        let request = Request::builder()
            .method("POST")
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/json")
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "tcp")
            .body(Full::new(body))
            .context("build Docker request")?;
        let (mut response, _sender) = self.send(request).await?;
        #[cfg(test)]
        self.record("POST", path, "application/json", &recorded);
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .map(|body| body.to_bytes())
                .unwrap_or_default();
            let reply = Reply { status, body };
            return Err(anyhow!(
                "exec start failed with [{}] {}",
                status.as_u16(),
                reply.message()
            ));
        }
        let upgraded = hyper::upgrade::on(&mut response)
            .await
            .context("upgrade the exec connection")?;
        Ok(Box::new(TokioIo::new(upgraded)))
    }
}

/// Which daemon serves the Engine API on this socket. Podman needs
/// different network options (its compat layer maps Docker's
/// `enable_icc:false` to netavark `isolate:true`, which drops all
/// external forwarded traffic) and different DNS handling (its
/// `resolv.conf` points at the netavark gateway the fence rejects),
/// so the container plane branches on this once per connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineKind {
    Docker,
    Podman,
}

/// Classify a `GET /version` document: Podman when any reported
/// component names it (Docker reports `Engine`, Podman reports
/// `Podman Engine` beside conmon and its OCI runtime), Docker
/// otherwise, so an unknown future daemon keeps today's behavior.
pub fn engine_kind_of(version: &serde_json::Value) -> EngineKind {
    let mut names = version
        .get("Components")
        .and_then(|components| components.as_array())
        .into_iter()
        .flatten()
        .filter_map(|component| component.get("Name")?.as_str());
    if names.any(|name| name.to_lowercase().contains("podman")) {
        EngineKind::Podman
    } else {
        EngineKind::Docker
    }
}

/// Poll the connection to completion. The daemon socket is outside the
/// execution boundary: no engine decision depends on when the daemon
/// answers, which is why the ambient runtime drives it, as `ws_client`
/// drives its handshakes.
#[allow(clippy::disallowed_methods)]
fn drive(connection: hyper::client::conn::http1::Connection<TokioIo<UnixStream>, Full<Bytes>>) {
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
}

/// Parse one frame header of Docker's multiplexed stream: one byte of
/// stream id (1 stdout, 2 stderr), three reserved, four of big-endian
/// length.
pub fn frame_header(header: &[u8; 8]) -> (u8, usize) {
    let length = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
    (header[0], length)
}

#[cfg(test)]
mod engine_kind_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn podman_version_detects_by_component_name() {
        let version = json!({
            "Platform": { "Name": "linux/amd64/fedora-45" },
            "Components": [
                { "Name": "Podman Engine", "Version": "4.9.3" },
                { "Name": "Conmon", "Version": "conmon version 2.1.10, commit: " },
                { "Name": "OCI Runtime (crun)", "Version": "crun version 1.14" },
            ],
        });
        assert_eq!(engine_kind_of(&version), EngineKind::Podman);
    }

    #[test]
    fn docker_version_stays_docker() {
        let version = json!({
            "Platform": { "Name": "Docker Engine - Community" },
            "Components": [{ "Name": "Engine", "Version": "29.1.2" }],
        });
        assert_eq!(engine_kind_of(&version), EngineKind::Docker);
    }

    #[test]
    fn unknown_daemon_keeps_docker_behavior() {
        assert_eq!(engine_kind_of(&serde_json::Value::Null), EngineKind::Docker);
        assert_eq!(
            engine_kind_of(&json!({ "Components": [] })),
            EngineKind::Docker
        );
    }
}
