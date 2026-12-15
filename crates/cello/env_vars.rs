// Modified by Ryuz Corp (Cello): validate CELLO_MEMORY_SCOPE; CELLO_CACHE_MAX_BYTES validation; tenant egress policy; CELLO_CACHE_SCOPE validation; CELLO_DEPLOY_AWS_* validation; CELLO_SQLITE_CACHE_KB validation; CELLO_C_TRIM_MB validation; CELLO_BUCKET_BUNDLES startup validation (0070); CELLO_BUCKET_BUNDLES defaults off (0075); CELLO_TMP_MAX_BYTES validation (upstream #280); CELLO_SQL_STATEMENT_MS validation (upstream #274); CELLO_MAX_CELLS_PER_ISOLATE validation (upstream #278).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Strict runtime environment parsing.
//!
//! An unset variable selects its caller's documented default. A supplied
//! variable must contain a valid value, so a typo cannot silently change the
//! configuration of a running node.

use anyhow::{anyhow, bail};
use regex::Regex;
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::sync::LazyLock;

pub const DEFAULT_SHUTDOWN_TOTAL_MS: u64 = 40_000;

/// Shared by deployment assembly, managed deployment validation and serving
/// nodes. Operators must configure the same policy on all three paths.
pub fn max_asset_file_bytes() -> anyhow::Result<u64> {
    // A manifest can contain thousands of entries. Cache the policy so each
    // entry neither allocates an environment string nor observes a new limit.
    // Keep parse failures fallible for library callers that skip startup validation.
    static LIMIT: std::sync::OnceLock<Result<u64, String>> = std::sync::OnceLock::new();
    LIMIT
        .get_or_init(|| {
            positive_or("CELLO_MAX_ASSET_FILE_BYTES", 25 * 1024 * 1024)
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .copied()
        .map_err(|message| anyhow!("{message}"))
}

/// One process stop budget and the internal waits derived from it.
/// The absolute deadline also bounds progress extensions, so neither wait
/// grants time beyond the supervisor-facing process budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownTiming {
    pub total_ms: u64,
    pub drain_token_wait_ms: u64,
    pub drain_no_progress_ms: u64,
}

impl ShutdownTiming {
    fn from_total_ms(total_ms: u64) -> Self {
        // Preserve the 30-second token wait and 25-second no-progress window
        // at the default 40-second bound. Derive both when that bound changes:
        // independent defaults made a shorter supervisor grace fail startup.
        // Split the arithmetic so even the largest accepted u64 cannot wrap.
        let drain_token_wait_ms = (total_ms / 4) * 3 + (total_ms % 4) * 3 / 4;
        let drain_no_progress_ms = ((total_ms / 8) * 5 + (total_ms % 8) * 5 / 8).max(1);
        Self {
            total_ms,
            drain_token_wait_ms,
            drain_no_progress_ms,
        }
    }
}

/// A variable cello no longer reads, and the sentence that names what an
/// operator must write instead.
///
/// The lists below enumerate the names cello knows, so a name that is not on
/// one of them is never looked at and never reported. That is correct for a
/// name cello never had, but wrong for one it removed: the operator set the
/// removed name on purpose, and the behaviour it bought is gone. A node whose
/// unit file still carries the name would boot clean, log nothing, and serve a
/// deployment that no longer has the binding, so the defect would surface as a
/// `TypeError` in a request handler on a node the operator believes they just
/// configured. Refusing the boot moves that failure to the moment the operator
/// can still read the unit file.
struct Removed {
    name: &'static str,
    /// What the operator must write in place of the line they delete.
    replacement: &'static str,
    /// Whether the removed reader ignored an empty value. Only a value that
    /// once changed the node is stale, so this decides whether `NAME=` is a
    /// line to delete or a line that never did anything. It is a property of
    /// the reader that went away, so each entry must state it for itself: a
    /// removed variable whose reader treated `NAME=` as meaningful sets
    /// `false`, and an operator who templated it to an empty string then still
    /// gets the refusal they need.
    empty_was_inert: bool,
}

const REMOVED: &[Removed] = &[
    Removed {
        name: "CELLO_TEST_OTEL_SWEEP_MS",
        replacement: "remove this setting; cello manages the telemetry retention cadence",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_OTEL_SINK",
        replacement: "set CELLO_OTEL=1 for the fleet bucket or CELLO_OTEL=<collector URL> for OTLP",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_AI_BINDING",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_AI_URL",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_PACED_HANDOFF",
        replacement:
            "remove this setting; cello hands off ownership within CELLO_SHUTDOWN_TOTAL_MS",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_LOG_GROUP_COMMIT_MS",
        replacement: "remove this setting; cello uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_QUEUE_PRODUCER_GROUP_MS",
        replacement: "remove this setting; cello uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_LOG_BUNDLE",
        replacement: "remove this setting; fleet durability uses bundled tiering",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_PRESENCE_SHADOW",
        replacement:
            "remove this setting; managed presence no longer compares a shadow lease report",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_STORAGE_PROBE",
        replacement: "remove this setting; cello checks the storage contract before serving",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_EVICTIONS",
        replacement: "remove this setting; cello uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_LOG_CAPTURE_WORKERS",
        replacement: "remove this setting; cello uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_REBALANCE_BATCH_CELLS",
        replacement: "remove this setting; cello uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_CLOUD_RESTART_ON_DEPLOY",
        replacement: "remove this setting; managed deployments are adopted in place",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_OUTPUT_GATE",
        replacement: "remove this setting; cello always waits for durability proof",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_DRAIN_TOKEN_WAIT_MS",
        replacement: "set only CELLO_SHUTDOWN_TOTAL_MS; cello derives the drain-token wait",
        // Zero disabled the token wait, and an empty value failed parsing.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_SHUTDOWN_DRAIN_MS",
        replacement:
            "set only CELLO_SHUTDOWN_TOTAL_MS; cello derives the handoff no-progress interval",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_MAX_LOADED_WORKERS",
        replacement: "remove this setting; cello manages Dynamic Worker admission",
        // Even an empty value failed in the old typed reader. Refuse it rather
        // than silently changing the operator's configured admission policy.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLO_WORKER_LOADER",
        replacement: "declare `worker_loaders` in the project config",
        // The reader this replaced was
        // `var("CELLO_WORKER_LOADER").ok().filter(|name| !name.is_empty())`, so
        // an empty value never bound a loader. A deployment system that
        // templates every known name to an empty string must not lose an
        // upgrade on a node that never used the feature.
        empty_was_inert: true,
    },
    Removed {
        name: "CELLO_VARS_FILE",
        replacement: "set `vars` in the Wrangler config, `cello deploy --secrets-file PATH` for deploy secrets, or `.dev.vars` for `cello dev`",
        // The former reader used the path verbatim, so `CELLO_VARS_FILE=`
        // selected an empty path and failed instead of doing nothing. An
        // operator must therefore delete the empty setting.
        empty_was_inert: false,
    },
];

/// The removed `CELLO_VAR_<NAME>` family. It is a prefix and not a name, so
/// the table above cannot hold it: cello never knew which names an operator
/// used. A node started with any of them would run with no override at all,
/// which reads inside a Worker as a missing secret with nothing in the log.
const REMOVED_PREFIX: (&str, &str) = (
    "CELLO_VAR_",
    "set `vars` in the Wrangler config, `cello deploy --secrets-file PATH` for deploy secrets, or `.dev.vars` for `cello dev`",
);

/// The pre-rename `CELLD_*` family. Cello 0.1.0 renamed every `CELLD_*`
/// variable to `CELLO_*` with no fallback: a node started with e.g.
/// `CELLD_OPERATOR_TOKEN` set would otherwise run with no operator token
/// and leave the internal listener open with nothing in the log. Fail
/// closed and name the new spelling. This check runs inside `validate`,
/// which every process entry point (node, `cello dev`, operator CLIs)
/// calls before serving anything.
const RENAMED_PREFIX: (&str, &str) = ("CELLD_", "CELLO_");

/// Refuse a stale pre-rename `CELLD_*` setting found in `vars`, naming the
/// new spelling. Pure over the injected iterator so tests pin the refusal
/// without touching the process environment (parallel tests share it);
/// `validate` passes the real environment.
fn refuse_renamed(mut vars: impl Iterator<Item = (OsString, OsString)>) -> anyhow::Result<()> {
    let (old_prefix, new_prefix) = RENAMED_PREFIX;
    if let Some(name) = vars.find_map(|(name, _)| {
        let name = name.to_string_lossy().into_owned();
        name.starts_with(old_prefix).then_some(name)
    }) {
        let renamed = format!("{new_prefix}{}", &name[old_prefix.len()..]);
        bail!(
            "{name} was renamed to {renamed} and is no longer read; \
             refusing to start rather than running with silently ignored configuration"
        );
    }
    Ok(())
}

/// Validate every typed production variable before the runtime starts.
///
/// Some consumers cache a value or read it from a synchronous callback, so
/// they cannot return a configuration error at the point of use. This pass
/// makes those reads infallible without giving malformed values a default.
pub fn validate() -> anyhow::Result<()> {
    // The renamed prefix first: a stale `CELLD_*` setting is the most likely
    // operator error after an upgrade, and everything below would silently
    // ignore it.
    refuse_renamed(std::env::vars_os())?;
    // Each entry carries its own empty-value rule, because whether `NAME=` was
    // inert is a property of the reader that went away and not of removal.
    for removed in REMOVED {
        let Some(value) = std::env::var_os(removed.name) else {
            continue;
        };
        if removed.empty_was_inert && value.is_empty() {
            continue;
        }
        bail!("{} is removed; {}", removed.name, removed.replacement);
    }
    let (prefix, replacement) = REMOVED_PREFIX;
    if let Some(name) = std::env::vars_os().find_map(|(name, _)| {
        let name = name.to_string_lossy().into_owned();
        name.starts_with(prefix).then_some(name)
    }) {
        bail!("{name} is removed; {replacement}");
    }

    for name in [
        "CELLO_CLOUD",
        "CELLO_LTX_COMPACTION",
        "CELLO_LTX_PAGED",
        "CELLO_SKIP_ORPHAN_LTX_CHECK",
        "CELLO_RESUME_DORMANT_LOCAL",
        "CELLO_TRUST_FORWARDED_HEADERS",
        "CELLO_UNSAFE_PUBLIC_ADVERTISE",
    ] {
        flag(name, false)?;
    }

    // Off by default: only an explicit `1` enables. `flag` rejects anything
    // else at startup, so the per-flush read never sees garbage.
    flag("CELLO_BUCKET_BUNDLES", false)?;

    for name in [
        "CELLO_ACTIVATIONS",
        "CELLO_C_TRIM_MB",
        "CELLO_DEPLOY_POLL_S",
        "CELLO_HANDLER_BUDGET_S",
        "CELLO_IDLE_ISOLATE_S",
        "CELLO_IDLE_EVICT_S",
        "CELLO_LOG_PIPELINE",
        "CELLO_LTX_COMPACTIONS",
        "CELLO_LTX_COMPACTION_MIN_TXIDS",
        "CELLO_LTX_DURABILITY_TIMEOUT_SECS",
        "CELLO_MAX_CELL_REQUESTS",
        "CELLO_MAX_ASSET_FILE_BYTES",
        "CELLO_MAX_OUTBOUND_WEBSOCKETS",
        "CELLO_MAX_REQUEST_BODY_BYTES",
        "CELLO_MAX_REQUESTS",
        "CELLO_RECOVERY_RETRY_MS",
        "CELLO_RECOVERY_RETRIES",
        "CELLO_MAX_STATELESS_ISOLATES",
        "CELLO_OPERATION_DEADLINE_MS",
        "CELLO_SQL_STATEMENT_MS",
        "CELLO_PLACEMENT_WEIGHT",
        "CELLO_RELEASES",
        "CELLO_SQLITE_CACHE_KB",
        "CELLO_TOKIO_THREADS",
        "CELLO_TTL_MS",
        "CELLO_TMP_MAX_BYTES",
        "CELLO_WAKER_TICK_MS",
    ] {
        positive::<u64>(name)?;
    }

    // The two stream timeouts share the day ceiling: past it a "bound" no
    // longer bounds anything, so a value that large is a misconfiguration,
    // never an intentional disable (the switch for that is not setting it).
    for name in ["CELLO_FETCH_TIMEOUT_S", "CELLO_HTTP_STREAM_IDLE_S"] {
        bounded_timeout_seconds(name)?;
    }

    for name in [
        "CELLO_ADMISSION_WAIT_MS",
        "CELLO_ALARM_RESIDENT_MS",
        "CELLO_ASSET_CACHE_BYTES",
        "CELLO_CACHE_MAX_BYTES",
        "CELLO_DEPLOY_MAX_AGE_S",
        "CELLO_LOCAL_CACHE_MAX_BYTES",
        "CELLO_LTX_TRUNCATE_PAGES",
        "CELLO_LTX_RETENTION_SECS",
        "CELLO_LOG_HEDGE_MS",
        "CELLO_LOG_WINDOW",
        "CELLO_LOG_WINDOW_BYTES",
        "CELLO_MAX_RESIDENT_CELLS",
        "CELLO_MAX_RSS_MB",
        "CELLO_READY_FLEET_GATE_MS",
        "CELLO_REBALANCE_INTERVAL_MS",
    ] {
        optional::<u64>(name)?;
    }

    shutdown_timing()?;

    positive::<usize>("CELLO_MAX_DYNAMIC_WORKER_CODE_BYTES")?;
    positive::<usize>("CELLO_MAX_CELLS_PER_ISOLATE")?;

    if let Some(value) = optional::<u64>("CELLO_PRESENCE_HEARTBEAT_MS")? {
        if !(50..=30_000).contains(&value) {
            bail!("CELLO_PRESENCE_HEARTBEAT_MS must be between 50 and 30000, not {value}");
        }
    }

    if let Some(megabytes) = positive::<usize>("CELLO_V8_HEAP_LIMIT_MB")? {
        if megabytes.checked_mul(1024 * 1024).is_none() {
            bail!("CELLO_V8_HEAP_LIMIT_MB is too large: {megabytes}");
        }
    }

    if let Some(megabytes) = positive::<usize>("CELLO_V8_EXTERNAL_LIMIT_MB")? {
        if megabytes.checked_mul(1024 * 1024).is_none() {
            bail!("CELLO_V8_EXTERNAL_LIMIT_MB is too large: {megabytes}");
        }
    }

    if let Some(value) = value("CELLO_LOG_TRANSPORT")? {
        if !matches!(value.as_str(), "http" | "stream") {
            bail!("CELLO_LOG_TRANSPORT must be http or stream, not {value:?}");
        }
    }

    // The tenant egress policy refuses to boot on invalid values: an
    // operator who misspells CELLO_EGRESS opted into a policy, and
    // silently running open (or closed) would betray that intent.
    if let Err(error) = crate::egress::EgressPolicy::from_env() {
        bail!("{error}");
    }

    if let Some(value) = value("CELLO_PRESSURE_OWNERSHIP")? {
        if !matches!(value.as_str(), "release" | "sticky") {
            bail!("CELLO_PRESSURE_OWNERSHIP must be release or sticky, not {value:?}");
        }
    }
    if let Some(value) = value("CELLO_MEMORY_SCOPE")? {
        if !matches!(value.as_str(), "container" | "self") {
            bail!("CELLO_MEMORY_SCOPE must be container or self, not {value:?}");
        }
    }
    if let Some(value) = value("CELLO_CACHE_SCOPE")? {
        if !matches!(value.as_str(), "script" | "deployment") {
            bail!("CELLO_CACHE_SCOPE must be script or deployment, not {value:?}");
        }
    }
    if let Some(node) = value("CELLO_NODE")? {
        crate::machine::validate_node_name(&node).map_err(|error| anyhow!("CELLO_NODE {error}"))?;
    }
    // All-or-nothing, so a node never reads a deployment with a partial
    // credential pair (see `deploy_credentials`).
    deploy_credentials()?;
    Ok(())
}

/// Resolve all shutdown timing from the operator's complete process bound.
/// Token acquisition consumes at most three quarters of that bound. The
/// no-progress interval is five eighths, with a one-millisecond minimum.
/// The process deadline still caps every shutdown phase and progress reset.
pub fn shutdown_timing() -> anyhow::Result<ShutdownTiming> {
    let total_ms = positive("CELLO_SHUTDOWN_TOTAL_MS")?.unwrap_or(DEFAULT_SHUTDOWN_TOTAL_MS);
    Ok(ShutdownTiming::from_total_ms(total_ms))
}

/// The deployment-artifact credential, if the process was given one: the
/// access key and secret are both required, and the session token is
/// optional with them. A node reads `deploy/` and `deploy-blobs/` through
/// this pair, so it can read a deployment without holding the credential
/// that publishes one; unset keeps one credential for everything.
///
/// A partial setting is a configuration error, never a fallback: reading a
/// deployment with the publishing credential is exactly what the separate
/// pair exists to avoid. An empty value counts as unset.
pub fn deploy_credentials() -> anyhow::Result<Option<(String, String, Option<String>)>> {
    deploy_credentials_from(value)
}

/// [`deploy_credentials`] over an injected lookup, so the all-or-nothing
/// rule is testable without touching the process environment.
fn deploy_credentials_from(
    get: impl Fn(&str) -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Option<(String, String, Option<String>)>> {
    let get = |name: &str| get(name).map(|value| value.filter(|value| !value.is_empty()));
    let access_key_id = get("CELLO_DEPLOY_AWS_ACCESS_KEY_ID")?;
    let secret_access_key = get("CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY")?;
    let session_token = get("CELLO_DEPLOY_AWS_SESSION_TOKEN")?;
    match (access_key_id, secret_access_key) {
        (None, None) if session_token.is_none() => Ok(None),
        (None, None) => bail!(
            "CELLO_DEPLOY_AWS_SESSION_TOKEN needs CELLO_DEPLOY_AWS_ACCESS_KEY_ID and \
             CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY"
        ),
        (Some(_), None) => bail!(
            "CELLO_DEPLOY_AWS_ACCESS_KEY_ID is set without CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY"
        ),
        (None, Some(_)) => bail!(
            "CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY is set without CELLO_DEPLOY_AWS_ACCESS_KEY_ID"
        ),
        (Some(access_key_id), Some(secret_access_key)) => {
            Ok(Some((access_key_id, secret_access_key, session_token)))
        }
    }
}

/// Parse a dotenv file for `cello dev`. Malformed lines are skipped, because
/// `.env` and `.env.local` also serve other tools; the caller validates names
/// and collisions. It deliberately keeps Cello's existing literal parser:
/// it does not expand variables or strip inline comments.
pub(crate) fn parse_dotenv(contents: &str) -> BTreeMap<String, String> {
    let lines: Vec<&str> = contents.lines().collect();
    let mut vars = BTreeMap::new();
    let mut index = 0;
    while index < lines.len() {
        let line = lines[index].trim();
        index += 1;
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // dotenv accepts the `export NAME=value` form of a shell-sourced
        // file. Without the strip, the name `export NAME` fails binding
        // validation, and a `.env` that loaded before stops the build.
        let line = line.strip_prefix("export ").map_or(line, str::trim_start);
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        let (name, value) = (name.trim(), value.trim());
        if name.is_empty() {
            continue;
        }
        let value = match quoted_lines(value, &lines, &mut index) {
            Some(value) => value,
            // One matched pair of quotes comes off; a lone quote is part of
            // the value, as in dotenv, so a secret that ends in one survives.
            None => ['"', '\'']
                .into_iter()
                .find_map(|quote| value.strip_prefix(quote)?.strip_suffix(quote))
                .unwrap_or(value)
                .to_string(),
        };
        vars.insert(name.to_string(), value);
    }
    vars
}

/// Wrangler's dotenv line grammar (`dotenv@16.3.1`): optional `export`
/// whitespace, `KEY=value` or `KEY: value`, inline comments, single/double/
/// backtick quotes, and double-quoted `\n`/`\r` escapes. A leading BOM is
/// ignored; unmatched lines are skipped, as dotenv itself does.
static DOTENV_LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?m)^\s*(?:export\s+)?([A-Za-z0-9_.-]+)(?:\s*=\s*?|:\s+?)(\s*'(?:\\'|[^'])*'|\s*"(?:\\"|[^"])*"|\s*`(?:\\`|[^`])*`|[^#\r\n]+)?\s*(?:#.*)?$"#,
    )
    .expect("static dotenv line regex")
});

/// The process environment as Wrangler's `parseAndExpandDotEnv` sees it.
pub(crate) fn process_environment() -> BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect()
}

/// Parse a `cello deploy --secrets-file` dotenv file and expand it exactly
/// as Wrangler's `parseAndExpandDotEnv`: `dotenv@16.3.1` parse followed by
/// `dotenv-expand@13.0.0`. References resolve from the process environment
/// and earlier file entries; unresolved references become empty strings;
/// `\$` escapes a literal dollar sign; `$VAR`, `${VAR}`, and the `:-`/`-`/
/// `:+`/`+` default forms apply. After expansion, a file key present in the
/// process environment is replaced by the process environment value (even
/// an empty one), matching Wrangler's override quirk. JSON files do not
/// take this path and are never expanded or overridden.
pub(crate) fn parse_secrets_dotenv(
    contents: &str,
    process_env: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let parsed = parse_dotenv_ordered(contents);
    let mut running = BTreeMap::new();
    let mut expanded = Vec::with_capacity(parsed.len());
    for (key, value) in parsed {
        let expanded_value = match process_env.get(&key) {
            Some(env_value) if !env_value.is_empty() && *env_value != value => env_value.clone(),
            _ => expand_value(&value, process_env, &running),
        };
        let resolved = resolve_escape_sequences(&expanded_value);
        running.insert(key.clone(), resolved.clone());
        expanded.push((key, resolved));
    }
    expanded
        .into_iter()
        .map(|(key, value)| {
            let value = process_env.get(&key).cloned().unwrap_or(value);
            (key, value)
        })
        .collect()
}

/// Parsed `KEY=value` entries in first-seen order, with later duplicates
/// replacing the value (the order of a JavaScript object's keys).
fn parse_dotenv_ordered(contents: &str) -> Vec<(String, String)> {
    let normalized = contents.replace("\r\n", "\n").replace('\r', "\n");
    let normalized = normalized.strip_prefix('\u{feff}').unwrap_or(&normalized);
    let mut order = Vec::new();
    let mut values = BTreeMap::new();
    for captures in DOTENV_LINE.captures_iter(normalized) {
        let key = captures[1].to_string();
        let mut value = captures
            .get(2)
            .map_or("", |capture| capture.as_str())
            .to_string();
        value = value.trim().to_string();
        let maybe_quote = value.chars().next();
        if value.len() >= 2 {
            let first = value.as_bytes()[0];
            let last = value.as_bytes()[value.len() - 1];
            if first == last && matches!(first, b'\'' | b'"' | b'`') {
                value = value[1..value.len() - 1].to_string();
            }
        }
        if maybe_quote == Some('"') {
            value = value.replace("\\n", "\n").replace("\\r", "\r");
        }
        if !values.contains_key(&key) {
            order.push(key.clone());
        }
        values.insert(key, value);
    }
    order
        .into_iter()
        .map(|key| {
            let value = values.remove(&key).expect("ordered key exists");
            (key, value)
        })
        .collect()
}

fn resolve_escape_sequences(value: &str) -> String {
    value.replace("\\$", "$")
}

/// The earliest `dotenv-expand` default-operator match: `:-`/`:+` (two
/// bytes) or `+`/`-` (one byte), leftmost as the JS regex finds it.
fn expansion_operator(expression: &str) -> Option<(usize, usize, bool)> {
    let bytes = expression.as_bytes();
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b':' && index + 1 < bytes.len() && matches!(bytes[index + 1], b'+' | b'-') {
            return Some((index, 2, bytes[index + 1] == b'+'));
        }
        if matches!(*byte, b'+' | b'-') {
            return Some((index, 1, *byte == b'+'));
        }
    }
    None
}

/// One unescaped `$VAR` or `${...}` expansion in `value`: byte span and the
/// expression text.
fn first_expansion(value: &str) -> Option<(usize, usize, &str)> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'$' {
            index += 1;
            continue;
        }
        if index > 0 && bytes[index - 1] == b'\\' {
            index += 1;
            continue;
        }
        if bytes.get(index + 1) == Some(&b'{') {
            let mut end = index + 2;
            let mut found = None;
            while end < bytes.len() {
                match bytes[end] {
                    b'}' => {
                        found = Some(end);
                        break;
                    }
                    b'{' => break,
                    _ => end += 1,
                }
            }
            if let Some(close) = found {
                if close > index + 2 {
                    return Some((index, close + 1, &value[index + 2..close]));
                }
            }
        } else if bytes
            .get(index + 1)
            .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_')
        {
            let mut end = index + 2;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            return Some((index, end, &value[index + 1..end]));
        }
        index += 1;
    }
    None
}

fn expand_value(
    value: &str,
    process_env: &BTreeMap<String, String>,
    running: &BTreeMap<String, String>,
) -> String {
    let mut result = value.to_string();
    let mut seen = HashSet::new();
    while let Some((start, end, expression)) = first_expansion(&result) {
        let expression = expression.to_string();
        let template = result[start..end].to_string();
        seen.insert(result.clone());
        let (key, default_value, plus) = match expansion_operator(&expression) {
            Some((index, width, plus)) => {
                (&expression[..index], &expression[index + width..], plus)
            }
            None => (expression.as_str(), "", false),
        };
        let env = process_env
            .get(key)
            .or_else(|| running.get(key))
            .map(String::as_str);
        let replacement = if plus {
            if env.is_some_and(|value| !value.is_empty()) {
                default_value.to_string()
            } else {
                String::new()
            }
        } else {
            match env.filter(|value| !value.is_empty()) {
                Some(value) if !seen.contains(value) => value.to_string(),
                _ => default_value.to_string(),
            }
        };
        result = result.replacen(&template, &replacement, 1);
        if running.get(key).is_some_and(|value| value == &result) {
            break;
        }
    }
    result
}

/// A quoted value that continues on the following lines, as dotenv reads a
/// PEM key, joined by newlines without its quotes. Line by line, each base64
/// line of the key became a variable of its own or a name that fails binding
/// validation. `None` leaves `index` untouched: the value ends on its own
/// line, or no later line closes the quote, so the opening quote is a lone
/// character of a one-line value.
fn quoted_lines(value: &str, lines: &[&str], index: &mut usize) -> Option<String> {
    let quote = value
        .chars()
        .next()
        .filter(|quote| matches!(quote, '"' | '\''))?;
    let first = &value[1..];
    if first.ends_with(quote) {
        return None;
    }
    let mut rest = *index;
    let mut joined = first.to_string();
    while rest < lines.len() {
        let line = lines[rest];
        rest += 1;
        joined.push('\n');
        match line.trim_end().strip_suffix(quote) {
            Some(last) => {
                joined.push_str(last);
                *index = rest;
                return Some(joined);
            }
            None => joined.push_str(line),
        }
    }
    None
}

pub fn value(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(anyhow!("read {name}: {error}")),
    }
}

/// The largest accepted value for a seconds-based timeout
/// (`CELLO_FETCH_TIMEOUT_S`, `CELLO_HTTP_STREAM_IDLE_S`). A bound past a day
/// has stopped bounding anything: it would effectively disable the protection
/// the knob exists for, so it is refused at startup instead of silently
/// honoured.
pub const MAX_TIMEOUT_SECONDS: u64 = 86_400;

/// Parse an optional seconds-based timeout: unset/blank means "the consumer's
/// default", anything else must be positive and at most
/// [`MAX_TIMEOUT_SECONDS`].
pub fn parse_bounded_timeout(name: &str, value: Option<String>) -> anyhow::Result<Option<u64>> {
    let Some(seconds) = parse_positive::<u64>(name, value)? else {
        return Ok(None);
    };
    if seconds > MAX_TIMEOUT_SECONDS {
        bail!("{name} must be at most {MAX_TIMEOUT_SECONDS} seconds, not {seconds}");
    }
    Ok(Some(seconds))
}

/// [`parse_bounded_timeout`] over the process environment.
pub fn bounded_timeout_seconds(name: &str) -> anyhow::Result<Option<u64>> {
    parse_bounded_timeout(name, value(name)?)
}

pub fn flag(name: &str, default: bool) -> anyhow::Result<bool> {
    let value = value(name)?;
    parse_flag(name, value.as_deref(), default)
}

pub fn parse_flag(name: &str, value: Option<&str>, default: bool) -> anyhow::Result<bool> {
    match value {
        None => Ok(default),
        Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(other) => bail!("{name} must be 0 or 1, not {other:?}"),
    }
}

pub fn optional<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    parse_optional(name, value(name)?)
}

pub fn parse_optional<T>(name: &str, value: Option<String>) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value
        .map(|value| {
            value
                .parse::<T>()
                .map_err(|error| anyhow!("{name} has invalid value {value:?}: {error}"))
        })
        .transpose()
}

pub fn with_default<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    Ok(optional(name)?.unwrap_or(default))
}

pub fn positive<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    parse_positive(name, value(name)?)
}

pub fn parse_positive<T>(name: &str, value: Option<String>) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let Some(value) = parse_optional::<T>(name, value)? else {
        return Ok(None);
    };
    if value <= T::default() {
        bail!("{name} must be greater than zero, not {value}");
    }
    Ok(Some(value))
}

pub fn positive_or<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    Ok(positive(name)?.unwrap_or(default))
}

#[cfg(test)]
mod deploy_credential_tests {
    use super::*;

    fn parse(pairs: &[(&str, &str)]) -> anyhow::Result<Option<(String, String, Option<String>)>> {
        deploy_credentials_from(|name| {
            Ok(pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string()))
        })
    }

    #[test]
    fn unset_means_one_credential() {
        assert_eq!(parse(&[]).unwrap(), None);
    }

    #[test]
    fn the_pair_rides_together() {
        let parsed = parse(&[
            ("CELLO_DEPLOY_AWS_ACCESS_KEY_ID", "id"),
            ("CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY", "secret"),
        ])
        .unwrap();
        assert_eq!(parsed, Some(("id".into(), "secret".into(), None)));
    }

    #[test]
    fn the_session_token_rides_with_the_pair() {
        let parsed = parse(&[
            ("CELLO_DEPLOY_AWS_ACCESS_KEY_ID", "id"),
            ("CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY", "secret"),
            ("CELLO_DEPLOY_AWS_SESSION_TOKEN", "token"),
        ])
        .unwrap();
        assert_eq!(
            parsed,
            Some(("id".into(), "secret".into(), Some("token".into())))
        );
    }

    #[test]
    fn a_partial_pair_is_a_configuration_error() {
        for pairs in [
            vec![("CELLO_DEPLOY_AWS_ACCESS_KEY_ID", "id")],
            vec![("CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY", "secret")],
            vec![("CELLO_DEPLOY_AWS_SESSION_TOKEN", "token")],
        ] {
            assert!(parse(&pairs).is_err(), "{pairs:?} must not parse");
        }
    }

    #[test]
    fn an_empty_value_is_unset() {
        let parsed = parse(&[
            ("CELLO_DEPLOY_AWS_ACCESS_KEY_ID", ""),
            ("CELLO_DEPLOY_AWS_SECRET_ACCESS_KEY", ""),
        ])
        .unwrap();
        assert_eq!(parsed, None);
    }
}

/// The stale-prefix refusal. Fails before the `RENAMED_PREFIX` check exists
/// (`validate` returns `Ok` and the stale setting is silently ignored).
#[cfg(test)]
mod renamed_prefix_tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
        pairs
            .iter()
            .map(|(name, value)| (OsString::from(name), OsString::from(value)))
            .collect()
    }

    #[test]
    fn stale_prefix_setting_refuses_to_start_and_names_the_cello_spelling() {
        // Pure over explicit vars: no process environment is touched, so
        // this test can never race a sibling test or the harness env.
        let message = refuse_renamed(
            vars(&[
                ("CELLO_OPERATOR_TOKEN", "token"),
                ("CELLD_OPERATOR_TOKEN", "stale"),
            ])
            .into_iter(),
        )
        .expect_err("a stale CELLD_* setting must refuse to start")
        .to_string();
        assert!(
            message.contains("CELLD_OPERATOR_TOKEN was renamed to CELLO_OPERATOR_TOKEN"),
            "refusal must name the new spelling, got: {message}"
        );
    }

    #[test]
    fn clean_environment_still_validates() {
        refuse_renamed(vars(&[("CELLO_OPERATOR_TOKEN", "token"), ("PATH", "/bin")]).into_iter())
            .expect("an env without CELLD_* validates");
    }
}

#[cfg(test)]
mod timeout_ceiling_tests {
    use super::*;

    /// Both stream timeouts accept up to a day and refuse anything past it:
    /// a larger value would silently disable the bound the knob exists for.
    /// Pure over injected values, so it never touches the process env.
    #[test]
    fn seconds_bounds_accept_a_day_and_refuse_more() {
        for name in ["CELLO_FETCH_TIMEOUT_S", "CELLO_HTTP_STREAM_IDLE_S"] {
            assert_eq!(parse_bounded_timeout(name, None).unwrap(), None);
            assert_eq!(
                parse_bounded_timeout(name, Some("1".into())).unwrap(),
                Some(1)
            );
            assert_eq!(
                parse_bounded_timeout(name, Some(MAX_TIMEOUT_SECONDS.to_string())).unwrap(),
                Some(MAX_TIMEOUT_SECONDS)
            );
            for bad in ["0", "86401", "100000000", "soon"] {
                let error = parse_bounded_timeout(name, Some(bad.into()))
                    .expect_err("out-of-range values must refuse startup");
                let message = format!("{error:#}");
                assert!(
                    message.contains(name),
                    "{bad}: refuses naming {name}: {message}"
                );
            }
        }
    }

    #[test]
    fn the_ceiling_is_exactly_one_day() {
        assert_eq!(MAX_TIMEOUT_SECONDS, 86_400);
    }
}
