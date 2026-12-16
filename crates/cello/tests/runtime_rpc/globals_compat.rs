// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): globals compatibility flags (#388, #389, #392).

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and speaks HTTP over TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! The `temporal`, `nodejs_process_version_24` and `wasm_source_url_support`
//! compatibility gates (#388, #389, #392).
//!
//! Workerd exposes `Temporal` plus `Date.prototype.toTemporalInstant` from
//! compatibility date 2026-12-01, reports Node.js 24 as `process.version`
//! from 2026-11-24, and names bundled Wasm stack frames by module name from
//! 2026-12-01. Each flag also enables the behaviour early and its `no_`
//! counterpart opts out. The Worker Loader follows the loaded Worker's own
//! compatibility.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/globals-compat")
        .canonicalize()
        .expect("fixture exists")
}

use super::common;
use common::{announced, cello_command, forward_announce};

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

/// Copy the fixture into `project` and write its `wrangler.json` with the
/// given compatibility date (absent when `None`) and flags.
fn copy_fixture(src: &Path, project: &Path, date: Option<&str>, flags: &[&str]) {
    std::fs::create_dir_all(project).expect("create fixture dir");
    for file in ["worker.js", "trap.wasm"] {
        std::fs::copy(src.join(file), project.join(file)).expect("copy fixture file");
    }
    let mut config: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(src.join("wrangler.json")).expect("fixture config"),
    )
    .expect("fixture config is JSON");
    match date {
        Some(date) => config["compatibility_date"] = serde_json::json!(date),
        None => {
            config
                .as_object_mut()
                .expect("config object")
                .remove("compatibility_date");
        }
    }
    if flags.is_empty() {
        config
            .as_object_mut()
            .expect("config object")
            .remove("compatibility_flags");
    } else {
        config["compatibility_flags"] = serde_json::json!(flags);
    }
    std::fs::write(
        project.join("wrangler.json"),
        serde_json::to_string_pretty(&config).expect("serialize config"),
    )
    .expect("write config");
}

/// A booted `cello dev`; killed on drop so a failure leaks no port.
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
            announced(&announced_lines, "cello listening on ")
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

fn route(addr: &str, path: &str) -> serde_json::Value {
    let (status, body) = get(addr, path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "GET {path} answered {status}: {body}");
    serde_json::from_str(&body)
        .unwrap_or_else(|error| panic!("GET {path} is not JSON: {error}: {body}"))
}

fn text(value: &serde_json::Value, path: &[&str]) -> String {
    let mut cursor = value;
    for key in path {
        cursor = match key.parse::<usize>() {
            Ok(index) if cursor.is_array() => cursor.get(index).unwrap_or(&serde_json::Value::Null),
            _ => cursor.get(*key).unwrap_or(&serde_json::Value::Null),
        };
    }
    match cursor {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn boot_with(project: &Path, date: Option<&str>, flags: &[&str]) -> TestNode {
    let src = fixture_dir();
    copy_fixture(&src, project, date, flags);
    TestNode::boot(project)
}

fn assert_temporal(answer: &serde_json::Value, enabled: bool) {
    let temporal = &answer["temporal"];
    if enabled {
        assert_eq!(text(temporal, &["global"]), "object");
        assert_eq!(text(temporal, &["instant"]), "0");
        assert_eq!(text(temporal, &["entryPoint"]), "function");
        assert_eq!(text(temporal, &["entryPointName"]), "toTemporalInstant");
        assert_eq!(text(temporal, &["entryPointLength"]), "0");
        assert_eq!(text(temporal, &["entryPointValue"]), "0");
        let names = temporal["names"].as_array().expect("Temporal names");
        assert!(names.iter().any(|name| name == "Instant"), "{names:?}");
        assert!(
            names.iter().any(|name| name == "ZonedDateTime"),
            "{names:?}"
        );
        // Temporal.Now shares Cello's frozen turn clock instead of reading the
        // native system clock.
        let now = &temporal["now"];
        for key in [
            "matchesDateNow",
            "wholeMs",
            "stable",
            "dateStable",
            "zonedMatchesInstant",
            "zonedTimeZoneDefault",
            "plainDateTimeMatches",
            "plainDateMatches",
            "plainTimeMatches",
        ] {
            assert_eq!(text(now, &[key]), "true", "now.{key}");
        }
        assert_eq!(text(now, &["explicitUtc"]), "UTC");
        for name in [
            "instant",
            "zonedDateTimeISO",
            "plainDateTimeISO",
            "plainDateISO",
            "plainTimeISO",
            "timeZoneId",
        ] {
            let descriptor = &now["descriptors"][name];
            assert_eq!(text(descriptor, &["writable"]), "true", "{name}");
            assert_eq!(text(descriptor, &["enumerable"]), "false", "{name}");
            assert_eq!(text(descriptor, &["configurable"]), "true", "{name}");
            assert_eq!(text(descriptor, &["name"]), name, "{name}");
            assert_eq!(text(descriptor, &["length"]), "0", "{name}");
            assert_eq!(
                descriptor["own"],
                serde_json::json!(["length", "name"]),
                "{name}"
            );
        }
        for key in [
            "instant",
            "instantMatchesDate",
            "zoned",
            "zonedMatchesDate",
            "plainDateTime",
            "plainDate",
            "plainTime",
        ] {
            assert_eq!(
                text(temporal, &["monkeypatch", key]),
                "true",
                "monkeypatch.{key}"
            );
        }
    } else {
        assert_eq!(text(temporal, &["global"]), "undefined");
        assert_eq!(text(temporal, &["entryPoint"]), "undefined");
        assert_eq!(text(temporal, &["entryPointName"]), "null");
        assert_eq!(text(temporal, &["now"]), "null");
        assert_eq!(text(temporal, &["monkeypatch"]), "null");
    }
}

fn assert_process(answer: &serde_json::Value, node24: bool) {
    let process = &answer["process"];
    let (version, node) = if node24 {
        ("v24.22.2", "24.22.2")
    } else {
        ("v22.23.4", "22.23.4")
    };
    assert_eq!(text(process, &["version"]), version);
    assert_eq!(text(process, &["versionsNode"]), node);
    assert_eq!(
        process["nonEmptyVersions"],
        serde_json::json!([["node", node]])
    );
}

fn assert_wasm(answer: &serde_json::Value, expected_source_url: Option<&str>) {
    let frame = answer["wasmFrame"].as_str().unwrap_or_else(|| {
        panic!("no wasm frame in {answer}");
    });
    assert_eq!(answer["wasmMessage"], "unreachable");
    if let Some(source_url) = expected_source_url {
        let expected = format!("at {source_url}:wasm-function[0]:0x21");
        assert!(frame.contains(&expected), "{frame}");
        assert!(!frame.contains("wasm://wasm/"), "{frame}");
    } else {
        assert!(frame.contains("wasm://wasm/"), "{frame}");
        assert!(!frame.contains("trap.wasm:wasm-function"), "{frame}");
    }
}

#[test]
fn globals_follow_the_compatibility_date() {
    // Before Node 24, Temporal and Wasm source URLs: all three are off.
    let legacy_project = fixture_tempdir("cello-globals-legacy-");
    let legacy = boot_with(legacy_project.path(), Some("2026-11-23"), &[]);
    let answer = route(&legacy.public, "/compat");
    assert_temporal(&answer, false);
    assert_process(&answer, false);
    assert_wasm(&answer, None);
    assert_eq!(
        answer["flags"],
        serde_json::json!({
            "temporal": false,
            "nodejs_process_version_24": false,
            "wasm_source_url_support": false,
            "new_module_registry": true,
        })
    );
    drop(legacy);

    // Node 24 turns on at 2026-11-24; Temporal and Wasm wait for 2026-12-01.
    let node24_project = fixture_tempdir("cello-globals-node24-");
    let node24 = boot_with(node24_project.path(), Some("2026-11-24"), &[]);
    let answer = route(&node24.public, "/compat");
    assert_temporal(&answer, false);
    assert_process(&answer, true);
    assert_wasm(&answer, None);
    assert_eq!(
        answer["flags"],
        serde_json::json!({
            "temporal": false,
            "nodejs_process_version_24": true,
            "wasm_source_url_support": false,
            "new_module_registry": true,
        })
    );
    drop(node24);

    let eve_project = fixture_tempdir("cello-globals-eve-");
    let eve = boot_with(eve_project.path(), Some("2026-11-30"), &[]);
    let answer = route(&eve.public, "/compat");
    assert_temporal(&answer, false);
    assert_process(&answer, true);
    assert_wasm(&answer, None);
    drop(eve);

    // 2026-12-01 enables Temporal and Wasm source URLs; the new module
    // registry names the frame by its file:///bundle URL.
    let current_project = fixture_tempdir("cello-globals-current-");
    let current = boot_with(current_project.path(), Some("2026-12-01"), &[]);
    let answer = route(&current.public, "/compat");
    assert_temporal(&answer, true);
    assert_process(&answer, true);
    assert_wasm(&answer, Some("file:///bundle/trap.wasm"));
    assert_eq!(
        answer["flags"],
        serde_json::json!({
            "temporal": true,
            "nodejs_process_version_24": true,
            "wasm_source_url_support": true,
            "new_module_registry": true,
        })
    );
}

#[test]
fn globals_flags_override_the_date() {
    // Explicit enables at an old date turn all three on.
    let enable_project = fixture_tempdir("cello-globals-enable-");
    let enable = boot_with(
        enable_project.path(),
        Some("2026-11-01"),
        &[
            "temporal",
            "nodejs_process_version_24",
            "wasm_source_url_support",
        ],
    );
    let answer = route(&enable.public, "/compat");
    assert_temporal(&answer, true);
    assert_process(&answer, true);
    assert_wasm(&answer, Some("trap.wasm"));
    assert_eq!(
        answer["flags"],
        serde_json::json!({
            "temporal": true,
            "nodejs_process_version_24": true,
            "wasm_source_url_support": true,
            "new_module_registry": false,
        })
    );
    drop(enable);

    // Explicit opts-out at a date past every gate turn all three off.
    let disable_project = fixture_tempdir("cello-globals-disable-");
    let disable = boot_with(
        disable_project.path(),
        Some("2026-12-14"),
        &[
            "no_temporal",
            "no_nodejs_process_version_24",
            "no_wasm_source_url_support",
        ],
    );
    let answer = route(&disable.public, "/compat");
    assert_temporal(&answer, false);
    assert_process(&answer, false);
    assert_wasm(&answer, None);
    assert_eq!(
        answer["flags"],
        serde_json::json!({
            "temporal": false,
            "nodejs_process_version_24": false,
            "wasm_source_url_support": false,
            "new_module_registry": true,
        })
    );
}

#[test]
fn absent_compatibility_date_defaults_newest() {
    let project = fixture_tempdir("cello-globals-undated-");
    let node = boot_with(project.path(), None, &[]);
    let answer = route(&node.public, "/compat");
    assert_temporal(&answer, true);
    assert_process(&answer, true);
    assert_wasm(&answer, Some("file:///bundle/trap.wasm"));
}

#[test]
fn new_module_registry_follows_date_and_flags() {
    let cases: [(&str, &str, &[&str], &str, bool); 5] = [
        // 2026-11-16 is before new_module_registry; 2026-11-17 turns it on.
        (
            "cello-globals-reg-before-",
            "2026-11-16",
            &["wasm_source_url_support"],
            "trap.wasm",
            false,
        ),
        (
            "cello-globals-reg-at-",
            "2026-11-17",
            &["wasm_source_url_support"],
            "file:///bundle/trap.wasm",
            true,
        ),
        (
            "cello-globals-reg-date-",
            "2026-12-14",
            &[],
            "file:///bundle/trap.wasm",
            true,
        ),
        (
            "cello-globals-reg-legacy-",
            "2026-12-14",
            &["legacy_module_registry"],
            "trap.wasm",
            false,
        ),
        (
            "cello-globals-reg-flag-",
            "2026-11-01",
            &["wasm_source_url_support", "new_module_registry"],
            "file:///bundle/trap.wasm",
            true,
        ),
    ];
    for (prefix, date, flags, expected_url, new_registry) in cases {
        let project = fixture_tempdir(prefix);
        let node = boot_with(project.path(), Some(date), flags);
        let answer = route(&node.public, "/compat");
        assert_wasm(&answer, Some(expected_url));
        assert_eq!(
            text(&answer, &["flags", "new_module_registry"]),
            new_registry.to_string(),
            "{date} {flags:?}"
        );
    }
}

#[test]
fn worker_loader_follows_loaded_compatibility() {
    let project = fixture_tempdir("cello-globals-loader-");
    let node = boot_with(project.path(), Some("2026-11-01"), &[]);
    let answer = route(&node.public, "/loader");

    // legacy (2026-11-23) compiles the bytes with no source URL first.
    let legacy = &answer["legacy"];
    assert_eq!(text(legacy, &["temporal"]), "undefined");
    assert_eq!(text(legacy, &["version"]), "v22.23.4");
    assert_eq!(text(legacy, &["versionsNode"]), "22.23.4");
    assert_eq!(
        legacy["flags"],
        serde_json::json!({
            "temporal": false,
            "nodejs_process_version_24": false,
            "wasm_source_url_support": false,
            "new_module_registry": true,
        })
    );
    let frame = legacy["wasmFrame"].as_str().expect("legacy frame");
    assert!(frame.contains("wasm://wasm/"), "{frame}");
    assert!(!frame.contains("lib/trap.wasm:wasm-function"), "{frame}");

    // The same bytes/module name loaded with the flag on must recompile with
    // the loaded Worker's own source-URL form, not reuse the disabled cache
    // entry (and the legacy and URL forms must not collide either).
    let enabled = [
        ("flagOn", "lib/trap.wasm", false),
        ("dateOn", "file:///bundle/lib/trap.wasm", true),
        ("dateOnLegacy", "lib/trap.wasm", false),
        ("newRegFlag", "file:///bundle/lib/trap.wasm", true),
        ("flagOnAgain", "lib/trap.wasm", false),
    ];
    for (key, source_url, new_registry) in enabled {
        let child = &answer[key];
        assert_eq!(text(child, &["temporal"]), "object", "{key}");
        assert_eq!(text(child, &["instant"]), "0", "{key}");
        assert_eq!(text(child, &["entryPoint"]), "function", "{key}");
        assert_eq!(text(child, &["temporalNowMatchesDate"]), "true", "{key}");
        assert_eq!(text(child, &["version"]), "v24.22.2", "{key}");
        assert_eq!(text(child, &["versionsNode"]), "24.22.2", "{key}");
        assert_eq!(
            child["flags"],
            serde_json::json!({
                "temporal": true,
                "nodejs_process_version_24": true,
                "wasm_source_url_support": true,
                "new_module_registry": new_registry,
            }),
            "{key}"
        );
        let frame = child["wasmFrame"].as_str().expect("enabled frame");
        let expected = format!("at {source_url}:wasm-function[0]:0x21");
        assert!(frame.contains(&expected), "{key}: {frame}");
    }

    // And loading the compiled bytes with the opt-out returns to the hash;
    // the cache keeps the two compiled forms apart in both directions.
    let off = &answer["flagOff"];
    assert_eq!(text(off, &["temporal"]), "undefined");
    assert_eq!(text(off, &["entryPoint"]), "undefined");
    assert_eq!(text(off, &["version"]), "v22.23.4");
    assert_eq!(text(off, &["versionsNode"]), "22.23.4");
    assert_eq!(
        off["flags"],
        serde_json::json!({
            "temporal": false,
            "nodejs_process_version_24": false,
            "wasm_source_url_support": false,
            "new_module_registry": true,
        })
    );
    let frame = off["wasmFrame"].as_str().expect("disabled frame");
    assert!(frame.contains("wasm://wasm/"), "{frame}");
    assert!(!frame.contains("lib/trap.wasm:wasm-function"), "{frame}");
}

#[test]
fn contradictory_flags_refuse_startup() {
    let pairs = [
        ("temporal", "no_temporal"),
        ("nodejs_process_version_24", "no_nodejs_process_version_24"),
        ("wasm_source_url_support", "no_wasm_source_url_support"),
        ("new_module_registry", "legacy_module_registry"),
    ];
    for (enable, disable) in pairs {
        let project = fixture_tempdir("cello-globals-bad-flags-");
        let src = fixture_dir();
        copy_fixture(&src, project.path(), Some("2026-12-14"), &[enable, disable]);
        let mut child = cello_command(project.path(), [("NO_COLOR", "1")])
            .arg("dev")
            .arg(project.path())
            .arg("--port")
            .arg("0")
            .arg("--no-watch")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello dev");
        let deadline = Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.try_wait().expect("poll child") {
                break status;
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("cello dev booted with contradictory {enable}/{disable} flags");
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .expect("piped stderr")
            .read_to_string(&mut stderr)
            .expect("read stderr");
        assert!(!status.success(), "startup must fail: {stderr}");
        let expected =
            format!("Compatibility flags are mutually contradictory: {enable} vs {disable}");
        assert!(stderr.contains(&expected), "stderr: {stderr}");
    }
}
