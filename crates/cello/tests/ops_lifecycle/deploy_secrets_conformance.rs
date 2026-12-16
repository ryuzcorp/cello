// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): deploy --secrets-file conformance (upstream #403).

// A black-box runner, not node code: it boots the real `cello` binary and
// polls TCP with wall-clock deadlines, so the execution boundary's injected
// clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! `cello deploy --secrets-file` (ryuzcorp/cello#403): secrets become
//! `secret_text` bindings readable as `env.NAME`, override a config var of the
//! same name, inherit unmentioned secrets from the active deployment, and
//! never echo their values on any command's output or error. The runtime leg
//! deploys into the local development store and serves the deployed Worker
//! through the real node binary.

use super::common;
use common::{announced, cello_command};
use serde_json::Value;
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn write_project(dir: &Path, extra_config: &str, worker: &str) {
    std::fs::write(
        dir.join("wrangler.json"),
        format!(
            "{{\"name\": \"secret-runtime\", \"main\": \"worker.js\", \
              \"compatibility_date\": \"2026-01-01\", \"no_bundle\": true\
              {extra_config}}}"
        ),
    )
    .unwrap();
    std::fs::write(dir.join("worker.js"), worker).unwrap();
}

fn run_cello(project: &Path, args: &[&str]) -> std::process::Output {
    cello_command(project, [("NO_COLOR", "1")])
        .args(args)
        .output()
        .expect("run cello")
}

fn output_text(output: &std::process::Output) -> String {
    format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn deploy_secrets_file_dry_run_prints_names_not_values() {
    let project = tempfile::tempdir().unwrap();
    write_project(
        project.path(),
        "",
        "export default { fetch() { return new Response('ok'); } };",
    );
    let marker = "dry-run-secret-marker-403";
    let secrets = project.path().join("secrets.env");
    std::fs::write(&secrets, format!("API_TOKEN={marker}\n")).unwrap();
    let project_arg = project.path().to_str().unwrap();
    let secrets_arg = secrets.to_str().unwrap();

    let json = run_cello(
        project.path(),
        &[
            "deploy",
            project_arg,
            "--dry-run",
            "--secrets-file",
            secrets_arg,
            "--json",
        ],
    );
    let text = output_text(&json);
    assert!(
        json.status.success(),
        "deploy --dry-run --secrets-file --json failed: {text}"
    );
    assert!(
        !text.contains(marker),
        "the secret value reached --json/dry-run output: {text}"
    );
    let row: Value = serde_json::from_slice(&json.stdout).expect("one JSON deployment row");
    assert_eq!(row["worker"], "secret-runtime");
    assert_eq!(row["dry_run"], true);
    assert_eq!(
        row["version"].as_str().expect("version").len(),
        16,
        "version shape: {row}"
    );

    let text_run = run_cello(
        project.path(),
        &[
            "deploy",
            project_arg,
            "--dry-run",
            "--secrets-file",
            secrets_arg,
        ],
    );
    let text = output_text(&text_run);
    assert!(
        text_run.status.success(),
        "deploy --dry-run --secrets-file failed: {text}"
    );
    assert!(
        !text.contains(marker),
        "the secret value reached dry-run output: {text}"
    );
    assert!(
        text.contains("env.API_TOKEN (Secret)"),
        "the report must name the secret binding: {text}"
    );
}

#[test]
fn deploy_secrets_file_refuses_bad_files_names_and_collisions() {
    let project = tempfile::tempdir().unwrap();
    write_project(
        project.path(),
        r#", "kv_namespaces": [{"binding": "KV", "id": "kv-id"}]"#,
        "export default { fetch() { return new Response('ok'); } };",
    );
    let project_arg = project.path().to_str().unwrap();
    let marker = "rejected-secret-marker-403";

    let cases: Vec<(&str, String, &str)> = vec![
        (
            "missing",
            project.path().join("missing.env").display().to_string(),
            "read secrets file",
        ),
        (
            "malformed JSON",
            {
                let path = project.path().join("bad.json");
                std::fs::write(&path, format!("{{\"TOKEN\": \"{marker}\"")).unwrap();
                path.display().to_string()
            },
            "parse secrets file",
        ),
        (
            "non-string JSON",
            {
                let path = project.path().join("number.json");
                std::fs::write(&path, r#"{"TOKEN": 987654321}"#).unwrap();
                path.display().to_string()
            },
            "must be a string",
        ),
        (
            "malformed dotenv",
            {
                let path = project.path().join("bad.env");
                std::fs::write(&path, format!("BROKEN LINE {marker}\n")).unwrap();
                path.display().to_string()
            },
            "is not valid",
        ),
        (
            "invalid binding name",
            {
                let path = project.path().join("bad-name.env");
                std::fs::write(&path, format!("bad-name={marker}\n")).unwrap();
                path.display().to_string()
            },
            "invalid secret binding name",
        ),
        (
            "reserved CELLO_NODE",
            {
                let path = project.path().join("node.env");
                std::fs::write(&path, format!("CELLO_NODE={marker}\n")).unwrap();
                path.display().to_string()
            },
            "reserved for the node's own identity",
        ),
        (
            "collision with KV",
            {
                let path = project.path().join("collision.env");
                std::fs::write(&path, format!("KV={marker}\n")).unwrap();
                path.display().to_string()
            },
            "declared by both",
        ),
    ];
    for (label, secrets, expected) in cases {
        let output = run_cello(
            project.path(),
            &[
                "deploy",
                project_arg,
                "--dry-run",
                "--secrets-file",
                &secrets,
            ],
        );
        let text = output_text(&output);
        assert!(!output.status.success(), "{label} must be refused: {text}");
        assert!(
            text.contains(expected),
            "{label}: error must mention {expected:?}: {text}"
        );
        assert!(
            !text.contains(marker),
            "{label}: error echoed the secret value: {text}"
        );
        assert!(
            !text.contains("987654321"),
            "{label}: error echoed a non-string value: {text}"
        );
    }
}

static SHARED_RT: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    cello::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});
static BLOCK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn block_on<F: Future>(future: F) -> F::Output {
    let runtime = &*SHARED_RT;
    let _guard = BLOCK_LOCK.lock().expect("block lock");
    runtime.block_on(future)
}

const SCRIPT: &str = "secret-runtime";

fn build_secrets(
    project: &Path,
    explicit: BTreeMap<String, String>,
    inherited: BTreeMap<String, String>,
) -> cello::deploy::Built {
    cello::deploy::build(&cello::deploy::Options {
        config: Some(project.join("wrangler.json")),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: cello::deploy::VarOverrides::Secrets {
            explicit,
            inherited,
        },
        local_images: true,
        sourcemap: None,
        no_activate: false,
        read_roots: Vec::new(),
    })
    .expect("build secret deployment")
}

struct Node {
    child: Child,
    public: String,
}

impl Node {
    fn boot(project: &Path, database: &Path) -> Self {
        let mut child = cello_command(
            project,
            [
                ("CELLO_INTERNAL_DEV_STORE", database.to_str().unwrap()),
                ("CELLO_NODE", "secrets-node"),
                (
                    "CELLO_TEST_DATA_DIR",
                    project.join(".test-data").to_str().unwrap(),
                ),
                ("NO_COLOR", "1"),
            ],
        )
        .args([
            "--no-control-plane",
            "--bucket",
            "cello-dev",
            "--listen",
            "127.0.0.1:0",
            "--internal-listen",
            "127.0.0.1:0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn cello node");
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        for stream in [
            Box::new(stdout) as Box<dyn Read + Send>,
            Box::new(stderr) as Box<dyn Read + Send>,
        ] {
            let lines = Arc::clone(&lines);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                while reader.read_line(&mut line).is_ok_and(|read| read > 0) {
                    lines
                        .lock()
                        .expect("announce lock")
                        .push(std::mem::take(&mut line));
                }
            });
        }
        let mut node = Self {
            child,
            public: String::new(),
        };
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello node exited during boot: {status}: {}",
                    lines.lock().expect("announce lock").join("\n")
                );
            }
            if node.public.is_empty() {
                if let Some(addr) = announced(&lines, "cello listening on ") {
                    node.public = addr;
                }
            }
            if !node.public.is_empty() && probe(&node.public, "/") {
                return node;
            }
            if Instant::now() >= deadline {
                let answer = if node.public.is_empty() {
                    "no public listener announced".to_string()
                } else {
                    format!("{:?}", get(&node.public, "/"))
                };
                panic!(
                    "cello node did not become ready: {answer}\n{}",
                    lines.lock().expect("announce lock").join("")
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for Node {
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

fn probe(addr: &str, path: &str) -> bool {
    matches!(get(addr, path), Ok((200, _)))
}

#[test]
fn deployed_secrets_are_readable_and_inherited() {
    let project = tempfile::tempdir().unwrap();
    write_project(
        project.path(),
        r#", "compatibility_flags": ["nodejs_compat"]"#,
        r#"export default {
  fetch(request, env) {
    return Response.json({
      a: env.SECRET_A ?? null,
      b: env.SECRET_B ?? null,
      c: env.SECRET_C ?? null,
      pa: globalThis.process?.env?.SECRET_A ?? null,
      pb: globalThis.process?.env?.SECRET_B ?? null,
      pc: globalThis.process?.env?.SECRET_C ?? null,
    });
  },
};"#,
    );
    let state = project.path().join(".cello/dev");
    std::fs::create_dir_all(&state).unwrap();
    let database = state.join("objects.sqlite3");

    let inherited = block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        cello::fleet::validate_bucket(&bucket)
            .await
            .expect("validate bucket");
        bucket.probe_cas().await.expect("probe cas");
        cello::wake_format::ensure_ready(&bucket)
            .await
            .expect("ensure ready");
        let first = build_secrets(
            project.path(),
            BTreeMap::from([
                ("SECRET_A".to_string(), "first-a".to_string()),
                ("SECRET_B".to_string(), "first-b".to_string()),
            ]),
            BTreeMap::new(),
        );
        assert!(first
            .manifest
            .required_features
            .iter()
            .any(|feature| feature == "secret-text-v1"));
        cello::deploy::write(&bucket, &first)
            .await
            .expect("deploy first");
        let inherited = cello::deploy::inherited_secrets(&bucket, SCRIPT)
            .await
            .expect("read inherited secrets");
        assert_eq!(
            inherited,
            BTreeMap::from([
                ("SECRET_A".to_string(), "first-a".to_string()),
                ("SECRET_B".to_string(), "first-b".to_string()),
            ]),
            "the active deployment's secrets must be inherited"
        );
        // The next deploy is a plain `cello deploy` (no file): every old
        // secret persists. Then an explicit file updates one and adds one.
        let second = build_secrets(
            project.path(),
            BTreeMap::from([
                ("SECRET_B".to_string(), "second-b".to_string()),
                ("SECRET_C".to_string(), "new-c".to_string()),
            ]),
            inherited,
        );
        let secret_names: Vec<String> = cello::deploy::secret_text_bindings(&second.manifest)
            .into_keys()
            .collect();
        assert_eq!(
            secret_names,
            vec!["SECRET_A", "SECRET_B", "SECRET_C"],
            "omitted secrets persist, mentioned ones are replaced"
        );
        cello::deploy::write(&bucket, &second)
            .await
            .expect("deploy second");
        cello::deploy::inherited_secrets(&bucket, SCRIPT)
            .await
            .expect("read second inherited secrets")
    });
    assert_eq!(
        inherited,
        BTreeMap::from([
            ("SECRET_A".to_string(), "first-a".to_string()),
            ("SECRET_B".to_string(), "second-b".to_string()),
            ("SECRET_C".to_string(), "new-c".to_string()),
        ])
    );

    let node = Node::boot(project.path(), &database);
    let (status, body) = get(&node.public, "/").expect("GET /");
    assert_eq!(status, 200, "GET /: {body}");
    let reply: Value = serde_json::from_str(&body).expect("JSON body");
    assert_eq!(reply["a"], "first-a", "env.SECRET_A: {reply}");
    assert_eq!(reply["b"], "second-b", "env.SECRET_B: {reply}");
    assert_eq!(reply["c"], "new-c", "env.SECRET_C: {reply}");
    assert_eq!(reply["pa"], "first-a", "process.env.SECRET_A: {reply}");
    assert_eq!(reply["pb"], "second-b", "process.env.SECRET_B: {reply}");
    assert_eq!(reply["pc"], "new-c", "process.env.SECRET_C: {reply}");
}

#[test]
fn secret_put_and_delete_change_the_served_environment() {
    let project = tempfile::tempdir().unwrap();
    write_project(
        project.path(),
        r#", "compatibility_flags": ["nodejs_compat"]"#,
        r#"export default {
  fetch(request, env) {
    return Response.json({
      a: env.SECRET_A ?? null,
      b: env.SECRET_B ?? null,
      c: env.SECRET_C ?? null,
      pa: globalThis.process?.env?.SECRET_A ?? null,
      pb: globalThis.process?.env?.SECRET_B ?? null,
      pc: globalThis.process?.env?.SECRET_C ?? null,
    });
  },
};"#,
    );
    let state = project.path().join(".cello/dev");
    std::fs::create_dir_all(&state).unwrap();
    let database = state.join("objects.sqlite3");

    let after = block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        cello::fleet::validate_bucket(&bucket)
            .await
            .expect("validate bucket");
        bucket.probe_cas().await.expect("probe cas");
        cello::wake_format::ensure_ready(&bucket)
            .await
            .expect("ensure ready");
        let first = build_secrets(
            project.path(),
            BTreeMap::from([
                ("SECRET_A".to_string(), "first-a".to_string()),
                ("SECRET_B".to_string(), "first-b".to_string()),
            ]),
            BTreeMap::new(),
        );
        cello::deploy::write(&bucket, &first)
            .await
            .expect("deploy first");

        let names = cello::deploy::list_secrets(&bucket, SCRIPT)
            .await
            .expect("list secrets");
        assert_eq!(names, vec!["SECRET_A".to_string(), "SECRET_B".to_string()]);
        assert!(
            !format!("{names:?}").contains("first-a") && !format!("{names:?}").contains("first-b"),
            "list must carry names only: {names:?}"
        );

        let deleted = cello::deploy::delete_secret(&bucket, SCRIPT, "SECRET_B")
            .await
            .expect("delete secret");
        assert_eq!(deleted.action, cello::deploy::SecretAction::Delete);
        assert_ne!(deleted.version, first.version);
        let after_delete = cello::deploy::inherited_secrets(&bucket, SCRIPT)
            .await
            .expect("read secrets after delete");
        assert!(
            !after_delete.contains_key("SECRET_B"),
            "a deleted secret must not be inherited by the next deploy: {after_delete:?}"
        );

        let put = cello::deploy::put_secret(&bucket, SCRIPT, "SECRET_C", "put-c")
            .await
            .expect("put secret");
        assert_eq!(put.action, cello::deploy::SecretAction::Put);
        cello::deploy::inherited_secrets(&bucket, SCRIPT)
            .await
            .expect("read secrets after put")
    });
    assert_eq!(
        after,
        BTreeMap::from([
            ("SECRET_A".to_string(), "first-a".to_string()),
            ("SECRET_C".to_string(), "put-c".to_string()),
        ])
    );

    let node = Node::boot(project.path(), &database);
    let (status, body) = get(&node.public, "/").expect("GET /");
    assert_eq!(status, 200, "GET /: {body}");
    let reply: Value = serde_json::from_str(&body).expect("JSON body");
    assert_eq!(reply["a"], "first-a", "env.SECRET_A: {reply}");
    assert_eq!(
        reply["b"],
        Value::Null,
        "deleted secret must leave env: {reply}"
    );
    assert_eq!(reply["c"], "put-c", "env.SECRET_C: {reply}");
    assert_eq!(reply["pa"], "first-a", "process.env.SECRET_A: {reply}");
    assert_eq!(
        reply["pb"],
        Value::Null,
        "deleted secret must leave process.env: {reply}"
    );
    assert_eq!(reply["pc"], "put-c", "process.env.SECRET_C: {reply}");
}
