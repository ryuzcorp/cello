// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): shared ephemeral-port boot helpers (0077).
// Modified by Ryuz Corp (Cello): hermetic spawn helper (cleared env).

//! Shared boot helpers for the black-box runner tests: each test boots the
//! real `cello dev` binary and polls TCP with wall-clock deadlines.
//!
//! The dev node's public port is ephemeral (`--port 0`); the node's own
//! announce lines on the supervisor's stderr (`--logs` forwards them) name
//! the addresses it bound. Tests take them through `forward_announce` +
//! `announced` instead of probing a port first, so no probe-then-bind race
//! can hand a test another test's node. The node is non-dumpable (patch
//! 0053), so `/proc/<pid>/fd` no longer names its listeners.
//!
//! Every spawn goes through [`cello_command`] (or [`apply_hermetic_env`]
//! for the one wrapper spawn), which clears the inherited environment and
//! rebuilds it from an explicit allowlist. A test that inherits the
//! developer's shell would otherwise pick up `CELLO_DEV_STATE` (state
//! outside the fixture), `RUST_LOG` (log-gated boot probes), ambient proxy
//! or TLS variables — and any stray `CELLD_*`, which makes cello refuse to
//! start at all.

use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

/// No extra environment entries: `cello_command(project, NO_EXTRA_ENV)`.
/// A typed empty array, since a bare `[]` gives the compiler nothing to
/// infer the pair types from.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub const NO_EXTRA_ENV: [(&str, &str); 0] = [];

/// The `cello` binary under test. The one place allowed to name
/// `CARGO_BIN_EXE_cello` (a guardrail test enforces it): test files take
/// the path through here so every spawn also gets the hermetic
/// environment from [`cello_command`].
pub fn cello_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_cello"))
}

/// Build the `cello` command with a hermetic environment: the inherited
/// environment is cleared, then rebuilt from an explicit allowlist —
/// `PATH`, `TMPDIR`, and `CELLO_ESBUILD` pass through when set, `HOME`
/// points at a fresh `.test-home` inside the test's own temp `project`
/// (docker socket discovery and certificate stores consult it, and scoping
/// it to the fixture keeps the developer's real home out of reach) — plus
/// exactly the `extra_env` the test passes. Entries applied last win, so a
/// test can still override an allowlisted key deliberately.
///
/// `CELLO_ESBUILD` is allowlisted (and nothing else is) so a developer or
/// CI run whose `esbuild` on `PATH` is a wrapper script can point the
/// `cello dev` child at the real binary without breaking hermeticity: the
/// `CELLD_HERMETIC_CANARY` tripwire stays cleared, so a spawn that leaked
/// the ambient environment would still refuse to start.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub fn cello_command(
    project: &Path,
    extra_env: impl IntoIterator<Item = (impl AsRef<OsStr>, impl AsRef<OsStr>)>,
) -> Command {
    let mut command = Command::new(cello_binary());
    apply_hermetic_env(&mut command, project, extra_env);
    command
}

/// Apply the hermetic environment from [`cello_command`] to an already
/// built command. For the wrapper spawn that transitively runs the cello
/// binary (the `bash` trap in the disk-full test, which `exec`s the
/// binary, preserving this environment into it).
#[allow(dead_code)] // Only the wrapper spawn uses this directly.
pub fn apply_hermetic_env<'a>(
    command: &'a mut Command,
    project: &Path,
    extra_env: impl IntoIterator<Item = (impl AsRef<OsStr>, impl AsRef<OsStr>)>,
) -> &'a mut Command {
    // The fixture tempdir outlives the child (tests hold it beside the
    // node), so this directory cannot vanish mid-run.
    let home = project.join(".test-home");
    std::fs::create_dir_all(&home).expect("create hermetic HOME");
    command.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
    if let Some(tmpdir) = std::env::var_os("TMPDIR") {
        command.env("TMPDIR", tmpdir);
    }
    // `deploy`/`dev` bundle through `CELLO_ESBUILD` when it names the esbuild
    // binary, falling back to `esbuild` on `PATH`. Forward it when set so a
    // developer whose `PATH` esbuild is a wrapper script can still run the
    // suite; everything else ambient stays cleared (in particular the
    // `CELLD_HERMETIC_CANARY` tripwire, which keeps proving the child sees
    // nothing ambient).
    if let Some(esbuild) = std::env::var_os("CELLO_ESBUILD") {
        command.env("CELLO_ESBUILD", esbuild);
    }
    command.env("HOME", &home);
    for (name, value) in extra_env {
        command.env(name, value);
    }
    command
}

/// Put a spawned `cello dev` supervisor in its own process group, so
/// [`kill_process_group`] can signal the whole supervisor tree on cleanup.
/// Must pair with [`kill_process_group`]: without the matching group kill,
/// the supervisor's `--no-control-plane` node child (which the product
/// places in a group of its own) would rely solely on its Linux PDEATHSIG
/// backstop.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub fn isolate_process_group(command: &mut Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        command.process_group(0);
    }
}

/// SIGKILL the supervisor's whole process group, then reap the direct
/// child. A bare `Child::kill` only signals the supervisor itself: when a
/// test binary dies (or a test forgets its node, panics mid-boot, or drops
/// a second reboot node) the supervisor never runs its graceful node stop,
/// and the node child would keep the fixture's tempdir port busy as an
/// orphan. The group kill reaches every supervisor-side helper process;
/// the node child itself dies through the product's PDEATHSIG backstop on
/// Linux (verified: SIGKILL on the supervisor leaves no `--no-control-plane`
/// survivor), and through the supervisor's graceful stop whenever the test
/// SIGTERMs it first.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub fn kill_process_group(child: &mut std::process::Child) {
    #[cfg(unix)]
    {
        // The group id equals the supervisor pid after
        // [`isolate_process_group`].
        let pgid = child.id() as libc::pid_t;
        unsafe {
            libc::kill(-pgid, libc::SIGKILL);
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// One address of a `cello dev` node, from the announce line the supervisor
/// forwards to its stderr: `cello listening on <addr> (` names the public
/// listener, `cello internal listening on <addr> (` the internal one.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub fn announced(lines: &Mutex<Vec<String>>, prefix: &str) -> Option<String> {
    lines
        .lock()
        .expect("announce lock")
        .iter()
        .find_map(|line| {
            let address = line.strip_prefix(prefix)?.split_once(' ')?.0;
            Some(address.to_string())
        })
}

/// Collect the supervisor's stderr lines, which carry the node's announce
/// lines. If the child exits before announcing, the caller panics with the
/// lines collected so far, so a future boot failure stays diagnosable.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub fn forward_announce(stderr: std::process::ChildStderr, lines: Arc<Mutex<Vec<String>>>) {
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok_and(|read| read > 0) {
            lines
                .lock()
                .expect("announce lock")
                .push(std::mem::take(&mut line));
        }
    });
}

/// Make a child pipe non-blocking so the test's own thread can drain logs on
/// demand. A dedicated reader thread is a second scheduling target: under CPU
/// contention it can lag behind the product, making count snapshots and
/// quiet-window assertions race the delivery of lines the child already wrote.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub fn set_nonblocking<R: std::os::unix::io::AsRawFd>(pipe: &R) {
    let fd = pipe.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert!(flags >= 0, "fcntl F_GETFL on child pipe failed");
    let result = unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
    assert!(result == 0, "fcntl F_SETFL O_NONBLOCK failed");
}

/// Split newly readable bytes of a non-blocking child pipe into complete
/// lines, retaining an incomplete trailing line for the next pump.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
#[derive(Default)]
pub struct LogPump {
    pending: Vec<u8>,
}

impl LogPump {
    #[allow(dead_code)] // Each test binary uses only the helpers it needs.
    pub fn drain<R: std::io::Read>(&mut self, pipe: &mut R, lines: &Mutex<Vec<String>>) {
        // Bound one pump call so a chatty child cannot starve the test loop;
        // the next pump picks up the rest.
        const MAX_DRAIN_BYTES: usize = 64 * 1024;
        let mut chunk = [0u8; 4096];
        let mut drained = 0usize;
        while drained < MAX_DRAIN_BYTES {
            let want = (MAX_DRAIN_BYTES - drained).min(chunk.len());
            match pipe.read(&mut chunk[..want]) {
                Ok(0) => {
                    if !self.pending.is_empty() {
                        let raw = std::mem::take(&mut self.pending);
                        lines
                            .lock()
                            .expect("announce lock")
                            .push(String::from_utf8_lossy(&raw).into_owned());
                    }
                    break;
                }
                Ok(read) => {
                    drained += read;
                    self.pending.extend_from_slice(&chunk[..read]);
                    let mut lines = lines.lock().expect("announce lock");
                    let mut start = 0;
                    while let Some(end) =
                        self.pending[start..].iter().position(|byte| *byte == b'\n')
                    {
                        let end = start + end;
                        lines
                            .push(String::from_utf8_lossy(&self.pending[start..=end]).into_owned());
                        start = end + 1;
                    }
                    if start > 0 {
                        self.pending.drain(..start);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
    }
}

/// A real `cello dev` node on an ephemeral port, killed on drop even if a
/// test panics. For tests that only need GETs and a WebSocket client.
#[allow(dead_code)] // Each test binary uses only the helpers it needs.
pub struct DevServer {
    child: std::process::Child,
    port: u16,
    internal_port: u16,
}

#[allow(dead_code)] // Each test binary uses only the helpers it needs.
impl DevServer {
    pub fn start(project: &Path, heap_limit_mb: usize) -> Self {
        Self::start_with_env(project, heap_limit_mb, NO_EXTRA_ENV)
    }

    /// [`Self::start`] with extra environment entries for the supervised
    /// node (operator tokens, webhook endpoints, tuning knobs).
    pub fn start_with_env(
        project: &Path,
        heap_limit_mb: usize,
        extra_env: impl IntoIterator<Item = (impl AsRef<OsStr>, impl AsRef<OsStr>)>,
    ) -> Self {
        let heap = heap_limit_mb.to_string();
        let mut base: Vec<(String, String)> = vec![
            ("NO_COLOR".to_string(), "1".to_string()),
            ("CELLO_V8_HEAP_LIMIT_MB".to_string(), heap),
        ];
        base.extend(extra_env.into_iter().map(|(key, value)| {
            (
                key.as_ref().to_string_lossy().into_owned(),
                value.as_ref().to_string_lossy().into_owned(),
            )
        }));
        let mut command = cello_command(project, base);
        command
            .arg("dev")
            .arg(project)
            .args(["--port", "0", "--no-watch", "--logs"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped());
        isolate_process_group(&mut command);
        let mut child = command.spawn().expect("spawn cello dev");
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(
            child.stderr.take().expect("piped stderr"),
            Arc::clone(&lines),
        );
        let mut server = Self {
            child,
            port: 0,
            internal_port: 0,
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            if let Some(status) = server.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited with {status}: {:?}",
                    lines.lock().expect("announce lock")
                );
            }
            if server.port == 0 {
                if let Some(addr) = announced(&lines, "cello listening on ") {
                    server.port = addr
                        .rsplit_once(':')
                        .and_then(|(_, port)| port.parse().ok())
                        .expect("announced address has a port");
                }
            }
            if server.internal_port == 0 {
                if let Some(addr) = announced(&lines, "cello internal listening on ") {
                    server.internal_port = addr
                        .rsplit_once(':')
                        .and_then(|(_, port)| port.parse().ok())
                        .expect("announced internal address has a port");
                }
            }
            if server.port != 0
                && server.internal_port != 0
                && server
                    .request("/.well-known/cello/health", b"Connection: close\r\n")
                    .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
            {
                return server;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "cello dev did not become ready"
            );
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    /// The port `cello dev` listens on, for a client other than [`Self::request`].
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The port the node's internal (operator) listener announced, for a
    /// client other than [`Self::request`].
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// GET with raw header lines, including `Connection: close`. `None`
    /// while the listener is not yet up.
    pub fn request(&self, path: &str, headers: &[u8]) -> Option<String> {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(60)))
            .expect("a read timeout");
        let mut head = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n").into_bytes();
        head.extend_from_slice(headers);
        head.extend_from_slice(b"\r\n");
        stream.write_all(&head).expect("the request is written");
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .unwrap_or_else(|error| panic!("GET {path} got no answer: {error}"));
        Some(String::from_utf8(response).expect("a UTF-8 response"))
    }
}

impl Drop for DevServer {
    fn drop(&mut self) {
        kill_process_group(&mut self.child);
    }
}

/// One shared multi-thread Tokio runtime per integration test binary, with
/// `asyncrt::set_host_handle` installed exactly once.
#[allow(dead_code)]
pub fn shared_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("shared test tokio runtime");
        cello::asyncrt::set_host_handle(rt.handle().clone());
        rt
    })
}
