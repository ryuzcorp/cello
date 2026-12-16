// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): RPC disposal regression test (upstream #260).

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! Upstream denoland/celld#260: `using result = await service.method()`
//! threw for a plain object or array result, because the result lacked
//! `Symbol.dispose` unless it carried stubs. workerd disposes aggregate
//! results even when they contain only data; primitives stay exempt.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/rpc-dispose")
        .canonicalize()
        .expect("fixture exists")
}

use super::common;
use common::{announced, cello_command, forward_announce};

/// Tempdir for one fixture copy: `/dev/shm` when usable, else the
/// default tempdir.
fn fixture_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    match builder.tempdir_in("/dev/shm") {
        Ok(dir) => dir,
        Err(error) => {
            eprintln!("fixture tempdir fell back to disk (/dev/shm unusable: {error}");
            builder.tempdir().expect("fixture tempdir")
        }
    }
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

/// Deploy the callee into the caller project's dev bucket before `dev` boots,
/// so the node loads both scripts (same pattern as svc_abort_conformance).
fn preseed_callee(app_project: &Path, callee_src: &Path) {
    let state = app_project.join(".cello/dev");
    std::fs::create_dir_all(state.join("runtime")).expect("state dir");
    let database = state.join("objects.sqlite3");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    cello::asyncrt::set_host_handle(rt.handle().clone());
    rt.block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        cello::fleet::validate_bucket(&bucket)
            .await
            .expect("validate bucket");
        bucket.probe_cas().await.expect("probe cas");
        let built = cello::deploy::build(&cello::deploy::Options {
            config: Some(callee_src.to_path_buf()),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: false,
            json: false,
            vars: cello::deploy::VarOverrides::None,
            local_images: true,
            sourcemap: None,
            no_activate: false,
            read_roots: Vec::new(),
        })
        .expect("build callee");
        cello::deploy::write(&bucket, &built)
            .await
            .expect("write callee");
        cello::wake_format::ensure_ready(&bucket)
            .await
            .expect("ensure ready");
    });
}

/// A booted `cello dev` and its address. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        let mut child = cello_command(app_project, [("NO_COLOR", "1")])
            .arg("dev")
            .arg(app_project)
            .arg("--port")
            .arg("0")
            .arg("--no-watch")
            .arg("--logs")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello dev");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let announced_lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&announced_lines));
        let mut node = Self {
            child,
            public: String::new(),
        };
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            let addr = announced(&announced_lines, "cello listening on ")?;
            probe(&addr, "/health").then_some(addr)
        });
        node
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream
        .write_all(wire.as_bytes())
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
    let raw = String::from_utf8(raw).map_err(|error| format!("utf8: {error}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no header/body split in {raw:?}"))?;
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    Ok((status, body.to_string()))
}

fn body_json(addr: &str, path: &str) -> serde_json::Value {
    let (status, body) = get(addr, path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "GET {path}: {body}");
    serde_json::from_str(&body).expect("JSON body")
}

fn probe(addr: &str, path: &str) -> bool {
    matches!(get(addr, path), Ok((200, _)))
}

fn poll_until(
    name: &str,
    deadline: Duration,
    mut condition: impl FnMut() -> Option<String>,
) -> String {
    let start = Instant::now();
    loop {
        if let Some(done) = condition() {
            return done;
        }
        if start.elapsed() > deadline {
            panic!("{name}: condition unmet within the deadline");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn set_rpc_dispose_flag(project: &Path, flag: &str) {
    set_compat_flags(project, &[flag]);
}

fn set_compat_flags(project: &Path, flags: &[&str]) {
    let path = project.join("wrangler.json");
    let mut config: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    config
        .as_object_mut()
        .unwrap()
        .insert("compatibility_flags".into(), serde_json::json!(flags));
    std::fs::write(path, serde_json::to_string_pretty(&config).unwrap()).unwrap();
}

#[test]
fn do_rpc_call_promises_are_disposable_and_cancel_with_flag() {
    for (flag, expects_abort) in [(None, false), (Some("rpc_dispose_cancels_call"), true)] {
        let fixture = fixture_dir();
        let project = fixture_tempdir("cello-rpc-do-dispose-");
        copy_dir(&fixture, project.path());
        if let Some(flag) = flag {
            set_rpc_dispose_flag(project.path(), flag);
        }
        let node = TestNode::boot(project.path());
        let out = body_json(&node.public, "/do-pending");
        assert_eq!(
            out.get("disposeType").and_then(|v| v.as_str()),
            Some("function"),
            "{flag:?} disposeType: {out}"
        );
        if expects_abort {
            assert_eq!(
                out.get("after"),
                Some(&serde_json::json!({
                    "error": {
                        "name": "AbortError",
                        "message": "The RPC call was canceled because its promise was disposed."
                    }
                })),
                "{flag:?} after dispose: {out}"
            );
        } else {
            assert_eq!(
                out.get("after"),
                Some(&serde_json::json!({ "ok": "done" })),
                "{flag:?} after dispose: {out}"
            );
        }
    }
}

#[test]
fn plain_rpc_results_support_using() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-rpc-dispose-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // Pure-data aggregates carry Symbol.dispose, like workerd.
    for kind in ["record", "array"] {
        let out = body_json(&node.public, &format!("/inspect?kind={kind}"));
        assert_eq!(
            out.get("hasDispose").and_then(|v| v.as_bool()),
            Some(true),
            "{kind} hasDispose"
        );
        let out = body_json(&node.public, &format!("/using?kind={kind}"));
        assert_eq!(
            out.get("using").and_then(|v| v.as_str()),
            Some("ok"),
            "{kind} using"
        );
    }
    // Primitives stay exempt, exactly as in workerd.
    let out = body_json(&node.public, "/inspect?kind=primitive");
    assert_eq!(out.get("result").and_then(|v| v.as_u64()), Some(1));
    assert_eq!(out.get("hasDispose").and_then(|v| v.as_bool()), Some(false));

    // The RPC call promise itself is disposable even without the cancel flag;
    // disposing after completion leaves the result and the promise readable.
    let call = body_json(&node.public, "/call-dispose");
    assert_eq!(
        call.get("disposeType").and_then(|v| v.as_str()),
        Some("function"),
        "call disposeType: {call}"
    );
    assert_eq!(call.get("first").and_then(|v| v.as_str()), Some("example"));
    assert_eq!(call.get("again").and_then(|v| v.as_str()), Some("example"));
}

#[test]
fn local_entrypoint_disposal_matches_rpc_flag() {
    for (flag, expects_cancel) in [(None, false), (Some("rpc_dispose_cancels_call"), true)] {
        let fixture = fixture_dir();
        let project = fixture_tempdir("cello-rpc-local-scheduled-");
        copy_dir(&fixture, project.path());
        if let Some(flag) = flag {
            set_rpc_dispose_flag(project.path(), flag);
        }
        let node = TestNode::boot(project.path());

        for via in ["local", "svc"] {
            let id = format!("{}-{}", flag.unwrap_or("legacy"), via);
            let out = body_json(
                &node.public,
                &format!("/entrypoint-pending?id={id}&via={via}"),
            );
            assert_eq!(
                out.get("disposeType").and_then(|v| v.as_str()),
                Some("function"),
                "{flag:?} {via} disposeType: {out}"
            );
            if expects_cancel {
                assert_eq!(
                    out.get("after"),
                    Some(&serde_json::json!({
                        "error": {
                            "name": "AbortError",
                            "message": "The RPC call was canceled because its promise was disposed."
                        }
                    })),
                    "{flag:?} {via} after dispose: {out}"
                );
                assert_eq!(
                    out.get("probe").and_then(|v| v.as_str()),
                    Some("absent"),
                    "{flag:?} {via} canceled callee must not finish: {out}"
                );
            } else {
                assert_eq!(
                    out.get("after"),
                    Some(&serde_json::json!({ "ok": "done" })),
                    "{flag:?} {via} after dispose: {out}"
                );
                assert_eq!(
                    out.get("probe").and_then(|v| v.as_str()),
                    Some("finished"),
                    "{flag:?} {via} legacy callee still finishes: {out}"
                );
            }
        }
    }
}

/// Default column (`service_binding_extra_handlers` unset): `scheduled()`
/// resolves through the service binding's RPC wildcard, so its promise is
/// always disposable and follows the RPC disposal rules/message.
#[test]
fn default_scheduled_disposal_uses_rpc_surface() {
    for (flag, expects_cancel) in [(None, false), (Some("rpc_dispose_cancels_call"), true)] {
        let fixture = fixture_dir();
        let project = fixture_tempdir("cello-rpc-scheduled-default-");
        copy_dir(&fixture, project.path());
        if let Some(flag) = flag {
            set_compat_flags(project.path(), &[flag]);
        }
        let node = TestNode::boot(project.path());
        let id = format!("{}-scheduled-default", flag.unwrap_or("legacy"));
        let out = body_json(&node.public, &format!("/scheduled-pending?id={id}"));
        assert_eq!(
            out.get("disposeType").and_then(|v| v.as_str()),
            Some("function"),
            "{flag:?} default scheduled disposeType: {out}"
        );
        if expects_cancel {
            assert_eq!(
                out.get("after"),
                Some(&serde_json::json!({
                    "error": {
                        "name": "AbortError",
                        "message": "The RPC call was canceled because its promise was disposed."
                    }
                })),
                "{flag:?} default scheduled after dispose: {out}"
            );
            assert_eq!(
                out.get("probe").and_then(|v| v.as_str()),
                Some("absent"),
                "{flag:?} default canceled scheduled handler must not finish: {out}"
            );
            let using_out = body_json(&node.public, &format!("/scheduled-using?id={id}-using"));
            assert_eq!(
                using_out.get("disposeType").and_then(|v| v.as_str()),
                Some("function"),
                "{flag:?} default scheduled using disposeType: {using_out}"
            );
            assert_eq!(
                using_out.get("events"),
                Some(&serde_json::json!([])),
                "{flag:?} default scheduled using unhandled rejection: {using_out}"
            );
            assert_eq!(
                using_out.get("probe").and_then(|v| v.as_str()),
                Some("absent"),
                "{flag:?} default scheduled using cancellation must not finish: {using_out}"
            );
        } else {
            assert_eq!(
                out.get("after"),
                Some(&serde_json::json!({})),
                "{flag:?} default legacy scheduled result is RPC undefined: {out}"
            );
            assert_eq!(
                out.get("probe").and_then(|v| v.as_str()),
                Some("finished"),
                "{flag:?} default legacy scheduled handler still finishes: {out}"
            );
        }
    }
}

/// Extra-handlers column (`service_binding_extra_handlers` set): the proper
/// Fetcher.scheduled() controller is installed, including its gated disposal
/// surface and scheduled-specific AbortError message.
#[test]
fn extra_scheduled_disposal_matches_extra_flag() {
    for (flags, expects_cancel) in [
        (vec!["service_binding_extra_handlers"], false),
        (
            vec!["service_binding_extra_handlers", "rpc_dispose_cancels_call"],
            true,
        ),
    ] {
        let fixture = fixture_dir();
        let project = fixture_tempdir("cello-rpc-scheduled-extra-");
        copy_dir(&fixture, project.path());
        set_compat_flags(project.path(), &flags);
        let node = TestNode::boot(project.path());
        let id = if expects_cancel {
            "extra-scheduled-flag"
        } else {
            "extra-scheduled-legacy"
        };
        let out = body_json(&node.public, &format!("/scheduled-pending?id={id}"));
        if expects_cancel {
            assert_eq!(
                out.get("disposeType").and_then(|v| v.as_str()),
                Some("function"),
                "{flags:?} extra scheduled disposeType: {out}"
            );
            assert_eq!(
                out.get("after"),
                Some(&serde_json::json!({
                    "error": {
                        "name": "AbortError",
                        "message": "The scheduled() call was canceled because its promise was disposed."
                    }
                })),
                "{flags:?} extra scheduled after dispose: {out}"
            );
            assert_eq!(
                out.get("probe").and_then(|v| v.as_str()),
                Some("absent"),
                "{flags:?} extra canceled scheduled handler must not finish: {out}"
            );
            let using_out = body_json(&node.public, &format!("/scheduled-using?id={id}-using"));
            assert_eq!(
                using_out.get("disposeType").and_then(|v| v.as_str()),
                Some("function"),
                "{flags:?} extra scheduled using disposeType: {using_out}"
            );
            assert_eq!(
                using_out.get("events"),
                Some(&serde_json::json!([])),
                "{flags:?} extra scheduled using unhandled rejection: {using_out}"
            );
            assert_eq!(
                using_out.get("probe").and_then(|v| v.as_str()),
                Some("absent"),
                "{flags:?} extra scheduled using cancellation must not finish: {using_out}"
            );
        } else {
            assert_eq!(
                out.get("disposeType").and_then(|v| v.as_str()),
                Some("undefined"),
                "{flags:?} extra legacy scheduled disposeType: {out}"
            );
            assert_eq!(
                out.get("after"),
                Some(&serde_json::json!({ "ok": { "outcome": "ok", "noRetry": false } })),
                "{flags:?} extra legacy scheduled result: {out}"
            );
            assert_eq!(
                out.get("probe").and_then(|v| v.as_str()),
                Some("finished"),
                "{flags:?} extra legacy scheduled handler still finishes: {out}"
            );
        }
    }
}

#[test]
fn cross_isolate_service_dispose_ends_callee_pending_io() {
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/rpc-dispose-svc")
        .canonicalize()
        .expect("fixture exists");
    let project = fixture_tempdir("cello-rpc-svc-dispose-");
    copy_dir(&fixture.join("caller"), project.path());
    preseed_callee(project.path(), &fixture.join("callee"));
    let node = TestNode::boot(project.path());
    let out = body_json(&node.public, "/run?id=cross");
    assert_eq!(
        out.get("started").and_then(|v| v.as_bool()),
        Some(true),
        "callee must have started before disposal: {out}"
    );
    assert_eq!(
        out.get("disposeType").and_then(|v| v.as_str()),
        Some("function"),
        "service RPC promise disposeType: {out}"
    );
    assert_eq!(
        out.get("after"),
        Some(&serde_json::json!({
            "error": {
                "name": "AbortError",
                "message": "The RPC call was canceled because its promise was disposed."
            }
        })),
        "service RPC disposal rejects the caller: {out}"
    );
    let log = out.get("log").expect("log object");
    assert_eq!(
        log.get("start").and_then(|v| v.as_str()),
        Some("cross"),
        "{out}"
    );
    assert!(
        log.get("after").is_none(),
        "canceled cross-isolate callee must not complete pending I/O: {out}"
    );
}
