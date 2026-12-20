---
title: Changelog
description: What shipped in each Cello release, from v0.6.3-ryuzcorp.4 to v0.6.0.
---

## Unreleased

## v0.8.0

0.8.0 lets a host platform drive storage and the data plane without a
Workers binding: an operator host API for Artifacts with push webhooks and
smart-HTTP access, an operator HTTP surface for D1/KV/R2/cells, the OIDC
workload identity in `deploy --json`, and `--no-deployment` storage-node
boot. No Worker-observable changes; the engine manifest is re-stamped to
`cello_version: "0.8.0"` with no content moves.

### New

- **Artifacts host control API** (`/_cello/artifacts/v1/...` on the internal
  listener, behind the operator token). Create/info/list/delete/fork,
  bundle upload (`import-bundle`: streamed to disk, 1 GiB cap, creates or
  fills an empty repository), token mint/list/revoke, and the content reads
  (`refs`, `log`, `commits`, `tree`, `blobs`, `file`) with the binding's
  camelCase shapes and `{code, message, numericCode}` errors.
- **Operator smart-HTTP access.** The operator token (Bearer or Basic
  password) fetches and pushes any ready repository on `/git/`, including
  read-only ones; unknown repositories still answer `401`.
- **Push webhooks.** With `CELLO_ARTIFACTS_WEBHOOK_URL` (+
  `CELLO_ARTIFACTS_WEBHOOK_SECRET`) set, the node POSTs signed,
  cursor-durable ref batches (`X-Artifacts-Signature`,
  `X-Artifacts-Delivery`, per-event `dedupKey`) with retry and a periodic
  sweep; creates/deletes announce best-effort.
- **Configurable push cap.** `CELLO_ARTIFACTS_MAX_PUSH_BYTES` (default
  32 MiB, valid `1 MiB`–`1 GiB`); a bad value refuses the boot.
- **Operator push-policy header.** `X-Artifacts-Push-Policy: fast-forward`
  pins fast-forward-only pushes; `any` grants admin semantics (force
  updates and deletions) for hosts that authorized the operation
  themselves. Absent stays fast-forward-only. Refusals arrive per ref as
  `ng <ref> <reason>` instead of failing the whole push.
- **`--no-deployment` storage-node boot.** A bucket-backed node can serve
  the internal host API, Artifacts smart-HTTP, and OIDC without a Worker
  deployment: it joins the bucket and serves instead of idling on the
  deployment pointer. For dedicated storage nodes driven by a host.
- **Operator HTTP data-plane API.** The internal listener (same operator-token gate as every other internal route; not served publicly) now exposes what `cello d1|kv|r2|cell` do at `/_cello/admin/v1`: D1 `query`/`execute`/`batch`/`schema`/`export`/`size`/`migrations pending+apply`, KV `get`/`put`/`delete`/`list`/`info`/`bulk-put`/`bulk-delete`, R2 `get` (streamed)/`head`/`put` (streamed, ingress-capped)/`delete`/`list`, and a `cells` listing. D1/KV dispatch to the owning cell with the operator-ingress marker; R2 and cells read the fleet store. Cell replies pass through verbatim. The CLIs were refactored onto the same payload builders, so the two callers cannot disagree about the protocol. No stored formats, engine manifest, or wire protocols change.
- **`cello deploy --json` reports the OIDC workload identity.** The deployment row carries an `oidc` object (`issuer`, `federated_issuer`, `subject`) when the deployment declares `oidc_tokens` or `federated_credentials` — `null` otherwise — computed from the same values the deploy report prints, so a host platform can record the identity without re-deriving it.

## v0.7.0

0.7.0 closes the cheap workerd gaps found by a five-slice review: a Fetch API body-ownership match, the empty-statement SQL error message, a disconnect-transcript re-probe on the current pinned workerd, and a batch of new gate pins (420 to 432 cases, 0 skipped). No configuration keys, stored formats, or wire changes; the engine manifest is re-stamped to `cello_version: "0.6.1"` with no content moves. (Numbered 0.7.0 because `v0.6.1` already exists as a discontinued-upstream tag and can never be released.)

### Behavior changes

- **`new Request(prior)` with a buffered body now steals it.** Copy-constructing a request from one with a buffered body marks the original used and moves the bytes, matching workerd; `clone()` still copies. Code that read both the copy and the original will now see the second read throw.
- **Empty-statement SQL errors match workerd's message.** `sql.exec("")` and whitespace-only inputs now produce workerd's exact error text instead of Cello's `SQL error:`-prefixed form.
- **Pre-abort `signal.reason` confirmed `undefined`.** Probing showed workerd also reports `undefined` before abort (the AbortError default applies to `abort()` with no argument); the gate now pins the agreement on both runtimes. No behavior change.

## v0.6.0

0.6.0 adds two new Workers bindings — Artifacts (Git-backed storage with smart-HTTP push/pull) and OIDC/federated credentials (fleet-issued JWTs plus host-side cloud exchanges) — and hardens the Git, Workers Sites, and runtime surfaces found by a full-codebase security review. No configuration key, stored manifest field (other than the version re-stamp), storage format, or wire protocol changes; the engine manifest is re-stamped to `cello_version: "0.6.0"` with no content moves.

### New bindings

- **Artifacts Workers binding and Git smart HTTP.** An `artifacts` binding gives a Worker the Cloudflare Artifacts Workers API (`artifacts/`), with Git smart HTTP served from the same origin. Repositories live in per-incarnation WAL slugs with lifecycle metadata (pending/ready/deleting), heartbeats, CAS delete claims, content-addressed bundle storage, ref caps, and uniform 401s for unknown repos.
- **OIDC tokens and federated credentials.** `oidc_tokens` bindings mint fleet-issuer JWTs (ES256/RS256) and `federated_credentials` bindings perform host-side AWS, GCP, Anthropic, and OpenAI exchanges, served from the fleet JWKS at `/_cello/oidc`. Both require Cello 0.6 or newer (`oidc-tokens-v1` and `federated-credentials-v1` feature gates).

### Behavior changes (security hardening)

- **Smart-HTTP authorization is strictly id-based.** The Git handlers only serve incarnation ids and refuse anything else before any bucket read; names are rewritten to ids before routing. A stale mirror whose record is gone is purged and refused instead of served, and a push racing a delete is refused instead of resurrecting the incarnation.
- **Unauthenticated Git requests fail cheap.** Requests without credentials are refused before any metadata or body I/O, and the pre-routing rewrite is skipped for them and bounded for the rest, so probes cannot drive fleet-bucket reads.
- **Import SSRF hardening.** Import URLs reject backslashes, whitespace, and control characters, pass the normalized URL to git, pin DNS, and require git 2.37+.
- **Runtime and serving bounds.** Unauthenticated pre-auth body buffering is capped with per-route limits; declined WebSocket bodies are capped at 1 MiB; peer-control headers are stripped on tunneled WebSocket 101s as well as DO responses; HTMLRewriter transforms run on a bounded pool; zlib output is capped at 32 MiB and scrypt at 256 MiB.
- **Worker-SQLite hardening.** `SQLITE_DBCONFIG_DEFENSIVE=1` and `TRUSTED_SCHEMA=0` on every Worker-SQLite open; FTS5 shadow tables are read-only.

## v0.5.3

0.5.3 fixes two runtime reliability issues: WebSocket batch capture no longer panics on a broken invariant, and D1 batch statements now respect the configured per-statement SQL deadline. No configuration key, stored manifest field, storage format, or wire protocol changes; the engine manifest is re-stamped to `cello_version: "0.5.3"`.

### Runtime fixes

- **WebSocket batch capture.** `WsBatch::capture` now returns the refused frame and a capture error instead of hitting `unreachable!` (which aborted the whole node under `panic = "abort"`). The WebSocket emitter logs the refusal and sends the frame uncaptured, preserving connection progress.
- **D1 batch statement deadlines.** Each statement in a D1 batch now gets its own `CELLO_SQL_STATEMENT_MS` deadline. Statement timeouts surface as the existing catchable timeout error and keep batch rollback semantics intact.

## v0.5.2

0.5.2 is a dependency-refresh release: the direct Rust dependencies and website docs toolchain are upgraded to current compatible releases, resolving all 27 open Dependabot alerts. No configuration key, stored manifest field, storage format, or wire protocol changes; the engine manifest is re-stamped to `cello_version: "0.5.2"`.

### Dependencies and security

- **RSA 0.10 / Marvin timing advisory.** Upgraded `rsa` 0.9 → 0.10 (fixes GHSA-c38w-74pg-36hr / CVE-2023-49092), moving RSA arithmetic to `crypto-bigint`; removed the obsolete `num-bigint-dig` profile entries. Node/WebCrypto RSA key generation, JWK/DER import-export, signing and OAEP behavior is preserved.
- **Rust workspace refresh.** Latest stable releases across the workspace, including RustCrypto (`aes`/`aes-gcm`/`cbc`/`ctr`/`ghash`, `chacha20poly1305`, `ed25519-dalek` 3, `dsa` 0.7, `p256`/`p384`/`p521` 0.14, `x25519-dalek` 3, `pkcs8` 0.11, `sha2` 0.11), `rand` 0.10, `reqwest` 0.13, `axum` 0.8, `rusqlite` 0.44, `object_store` 0.14, `parquet` 60, `v8` 158.1, `tikv-jemallocator` 0.8, `urlpattern` 0.6, and the remaining workspace and transitive lock entries.
- **Website/docs dependencies.** Bumped `@fontsource-variable/geist`/`geist-mono` 5.3.1, `coatx` 0.1.0-beta.3, and `blume` 2.3.2; regenerated `package-lock.json` with minimal overrides for transitive `postcss-selector-parser`, `path-to-regexp`, `css-what` and `tar`. Babel stays on 7.x because `@stylexjs/babel-plugin@0.19.2` is built against Babel 7. Resolves the 26 website dev advisories; `npm audit` is clean.

## v0.5.1

0.5.1 delivers end-to-end runtime performance (#405), node/fleet memory-footprint reductions (#406), workspace crate modularization, and 420/420 `workerd-diff` conformance parity with zero skips. No breaking configuration, storage format, or wire protocol changes.

### Performance & latency (#405)

- **Durable write & replication path.** Preallocated follower WAL writes, default framed stream transport, lease-renewal coalescing, HEAD ETag verification on bucket reads, parallel failover recovery, and 1-RTT `release_owner` handoffs cut end-to-end write and failover latency while preserving RPO=0 output gating and monotonic epoch fencing.
- **V8 isolate & hot crate optimization.** Pre-baked V8 startup snapshot, shared V8 bytecode caching, zero-copy host-to-JS buffer boundaries, and `opt-level = 3` on hot runtime and storage crates (`cello-logic`, `cello-ltx`, SQLite/V8 bindings) speed up both warm requests and cold cell activation.
- **Head-to-head release benchmarks (Linux x86_64, AMD Ryzen AI MAX+ 395, loopback):**
  - Concurrent SQLite Durable Object writes (`c=16`, RPO=0 output-gated): **5,073 req/s** (`2.45 ms` p50) — **3.3×** `celld 0.6.3` (`1,519 req/s`) and **5.0×** `workerd` (`1,016 req/s`).
  - Single-client SQLite DO write (`c=1`): **1.40 ms** p50 (**3.5×** faster than `celld 0.6.3`'s `4.89 ms`).
  - Cold SQLite cell activation (50 fresh DOs): **8.66 ms** p50 (**2.2×** faster than `celld 0.6.3`'s `19.21 ms`).
  - Stateless Worker throughput: **55,914 req/s** on 1 thread (`+11%` vs `workerd`'s `50,356 req/s`), **128,699 req/s** on 4 threads (`0.026 ms` p50).
  - Warm DO SQLite read (`c=1`): **0.095 ms** p50 (**1.37×** faster than `workerd`'s `0.130 ms`).

### Memory & fleet density (#406)

- **Node & allocator memory bounds.** Bounded allocator arenas with immediate dirty-page purge (`jemalloc` / glibc), cgroup-aware worker-thread and pool sizing, and idle cohosted service scale-to-zero drop idle serving RSS to **62.1 MB** (**−33%** vs `celld 0.6.3`'s `92.7 MB`, and leaner than `workerd`'s `66.7 MB`).
- **Isolate, SQLite & LTX footprint.** 4-bit snapshot page deduplication, shared external ASCII module strings, byte-capped V8 code cache, immediate cell-isolate and generation reaping, compact `PageMap` and bitset `HydratedSet`, streaming restore, and bounded durability maps with `State::cells` pruning reduce serving RSS by **11%–21%** across 100–500 resident SQLite cells vs `celld 0.6.3` and hold **~0.38 MB/cell** at 2,000 resident SQLite cells (~2,500 resident cells per 8 GB node, `~$0.02/resident cell-month`).

### Architecture & verification

- **Workspace crate modularization.** Extracted three decoupled crates (~6,000 LOC) out of `crates/cello`: `crates/security` (`cello-security`: Linux Landlock hardening, operator token auth, Wasm builtin inspection), `crates/net` (`cello-net`: TLS roots, header-bytes, egress filtering, WebSocket client), and `crates/cache` (`cello-cache`: Workers Cache API store).
- **`workerd-diff` conformance.** **420 / 420** differential test cases passing with zero skips against pinned `workerd 1.20261211.1`.
- **Engine manifest.** Re-stamped `website/docs/reference/engine-manifest.json` to `cello_version: "0.5.1"` (no manifest schema changes).

## v0.5.0

- **Workers AI, Email, version metadata and subrequest limits.**
  Wrangler config accepts `ai: { binding, service }` with a workerd-shaped
  `AI` binding (`run` with JSON, SSE streaming and binary responses,
  `models`, `toMarkdown`) over the cohosted proxy wire
  `POST /ai/<action>`; `send_email` entries with local workerd allow-list
  errors, `cloudflare:email` `EmailMessage`, and
  `POST https://<service>/send` delivery; `version_metadata:
  { binding, id, tag, timestamp }`; and `limits.subrequests` as the
  per-invocation cap (`Worker exceeded subrequest limit of N`). New
  deployments use the `ai-v1`, `send-email-v1`, `version-metadata-v1` and
  `subrequests-v1` node features; AI and email target services are
  co-hosted automatically. `cloudflare:ai` and `cloudflare:email` load as
  builtin modules.

**Behavior changes.** No configuration key or stored manifest field is removed. Review these changes before upgrading:

- **The `ai`, `send_email`, `version_metadata` and `limits.subrequests` config keys now deploy, and each requires a matching node feature.** A deployment that sets any of them carries `ai-v1`, `send-email-v1`, `version-metadata-v1` or `subrequests-v1` and needs Cello 0.5.0+ nodes; upgrade every fleet node before deploying one. Deployments that do not use the new keys keep their manifest and version ids unchanged.
- **`limits.subrequests` caps outgoing subrequests per invocation.** Global `fetch()`, service-binding calls (including the same-script fast path and service-backed AI/email bindings), Durable Object stub `fetch()`/RPC calls and `connect()` count, and the attempt that crosses the cap counts too. Past the cap the operation fails with `Worker exceeded subrequest limit of N` while the isolate keeps serving; each invocation starts its count at zero. Without `limits.subrequests` there is no subrequest cap, as before.
- **Workers AI and outbound Email run through a deployed service binding, not Cloudflare.** `ai.service` and each `send_email[].service` must name a deployed script (co-hosted automatically without a `services` entry). AI calls use `POST https://<service>/ai/<action>` and email delivery uses `POST https://<service>/send`; the `send_email` allow-lists are enforced locally, `version_metadata` exposes the host-supplied `{ id, tag, timestamp }`, and there is no inbound `email` handler. `cloudflare:ai` and `cloudflare:email` now load as builtin modules.

## v0.4.3

0.4.3 closes the workerd compatibility and fleet-safety gaps in #397, #399, #401/#402 and #403, and stabilizes runtime starts and conformance waits under CPU contention. JWK exports and RSA import policy match workerd, deploy-time secrets and `cello secret` commands land on immutable version manifests with pointer CAS, the new module registry and Node compatibility matrix follow workerd's flags and dates, WebSocket closing handshakes and hibernation delivery match workerd, and runtime starts no longer fail on the short store-operation deadline. Existing deployment version ids are unchanged; deployments carrying secrets require `secret-text-v1` nodes (Cello 0.4.3+), so upgrade every fleet node before deploying secrets.

**Behavior changes.** No configuration key or stored manifest field is removed. Review these changes before upgrading:

- **Node compatibility globals and bare `node:` names now require `nodejs_compat_v2` (#397).** `nodejs_compat_v2` is implied by `nodejs_compat` for compatibility dates on or after 2024-09-23 and default on from 2026-08-04. Without it, bare Node specifier mapping, `import.meta.resolve` mapping, `process.getBuiltinModule()` and the `process`, `Buffer`, `global`, `setImmediate` and `clearImmediate` globals are absent, so Workers that used them without Node compatibility break until they declare `nodejs_compat`/`nodejs_compat_v2` or a newer compatibility date. `node:async_hooks` is available with `nodejs_als` alone, `node:process` is always available, and `node:fs`/`node:os` require `enable_nodejs_fs_module`/`enable_nodejs_os_module` (implied by `nodejs_compat` from 2025-09-15). Internal Node modules Cello uses keep working without the user-facing globals.
- **JS module URLs and `import.meta` follow `new_module_registry` from compatibility date 2026-11-17** (also on with no compatibility date, and disabled at runtime for `python_workers`). Stack frames, `import.meta.url`/`main`/`filename`/`dirname`/`resolve` and URL-relative resolution use percent-encoded `file:///bundle/...` URLs; `legacy_module_registry` or earlier dates keep bare module names and an empty `import.meta`. Worker Loader module names must end in `.js` or `.py` (explicit module kinds are exempt), reserved `cloudflare:`/`workerd:`/`data:` bundle names are refused under the new registry, and Worker Loader accepts explicit `cjs`, `text`, `data` and `json` module kinds.
- **WebSocket closing state, close-reply policy and hibernation delivery changed (#401/#402).** `close()` keeps `readyState` CLOSING until the peer's Close frame or a transport drop arrives, then CLOSED, and reports the peer's code and reason; `send()` after `close()` throws workerd's `TypeError("Can't call WebSocket send() after close().")`. A received Close frame is auto-replied by default from compatibility date 2026-04-07 under `web_socket_auto_reply_to_close`, so the close event sees CLOSED; `web_socket_manual_reply_to_close` or `accept({ allowHalfOpen: true })` leaves the socket CLOSING until the application replies. The policy applies on inbound, outbound and fetch-upgrade sockets. A bare TCP disconnect dispatches `close(1006, "WebSocket disconnected without sending Close frame.", false)` with no error event, and hibernatable manual-close transports are released when their owning cell retires. Same-isolate `WebSocketPair` traffic between regular-accepted and `state.acceptWebSocket()` ends reaches DO hibernation handlers in order with tags, attachments and auto-response matching; local-only hibernatable ends are closed on isolate eviction instead of silently dropped, and auto-response timestamps advance per exchange.
- **JWK exports and JWK/DER RSA import policy match workerd (#399).** Asymmetric and symmetric JWK exports carry `ext`, `key_ops` and the per-algorithm `alg` (`EdDSA` for Ed25519, none for `NODE-ED25519`, `RS*`/`PS*`/`RSA-OAEP[-hash]` for RSA) in workerd's field order (`kty`, `key_ops`, `alg`, `ext`, key fields). JWK import validates Web IDL coercion, `ext`, `use`, `key_ops`, curve and `alg` in workerd's order and messages (including missing RSA hash `TypeError`, `oth` type, EC leading zeros, RSA CRT all-or-none and modulus/exponent `OperationError`), and subtle `spki`/`pkcs8` RSA imports enforce the same modulus/exponent policy while Node's importer stays exempt. RSA `modulusLength` is rounded to full bytes, HMAC refuses SHA-224 like workerd, RSA keys up to 16384 bits work across decode paths, and RSA key generation uses a faster BPSW'21 prime search kept on the isolate thread. Cello remains stricter than workerd in four documented cases: an even modulus, repeated `p`/`q` prime factors, a `d`-only private key, and CRT `dp`/`dq`/`qi` values that do not match the key are refused.
- **Config vars named `__proto__` are omitted with a warning (#403),** while an explicit secret named `__proto__` is refused. Deployment version ids now hash every manifest field including crons; existing ids are unchanged, and version manifests are immutable — every writer refuses to rewrite a different manifest at an existing version prefix. Deploy and secret writes commit against the fleet pointer snapshot and a concurrent deploy or secret write loses with `lost a race; re-run ...`; fleet pointers carry a `revision` nonce that older nodes ignore.
- **Deployments with `secret_text` bindings require `secret-text-v1` nodes (Cello 0.4.3+).** Upgrade every fleet node before deploying secrets. `cello deploy --secrets-file PATH` accepts a JSON object or Wrangler-compatible dotenv file (process environment overrides same-named file keys), creates `secret_text` bindings, inherits unmentioned active secrets, and never prints values; `cello secret list|put|delete` manages active-deployment secrets. Values are stored in plaintext in the fleet bucket's immutable version manifests: purging requires deleting the secret and discarding old versions, and `cello activate` of an older version restores that version's snapshot of secrets.
- **Runtime starts are no longer failed by the short store-operation deadline.** `StartRuntime` remains exempt from the short operation deadline, so CPU-bound cold activation and cron rearm survive a loaded node, while a five-minute liveness bound still releases waiters and refuses duplicate starts when a non-JS start hangs (`StartTimedOut`). Module compilation and top-level evaluation run under the CPU watchdog with Cloudflare's one-second startup floor, and an overrun reports a startup CPU error rather than the request CPU limit.

### Web Crypto and `node:crypto` (#399)

- **JWK export fields, import validation and RSA import policy** are documented in `docs/reference/cloudflare-compat.md`: asymmetric and symmetric exports use workerd's field order and `alg` naming, imports validate fields before parsing and map failures to workerd's errors, subtle RSA `spki`/`pkcs8` imports apply the modulus/exponent policy, and the four stricter RSA refusals are documented. RSA `modulusLength` reports full bytes (`RSA_size()*8`), and HMAC refuses SHA-224 like workerd (after key-length validation, matching its error order).
- **RSA size and key generation.** RSA DER decoding handles keys up to 16384 bits across sign, verify, encrypt, decrypt and export; key generation replaces `rsa` 0.9's prime search with `crypto-primes` BPSW'21 over `crypto-bigint`, runs single-threaded on the isolate thread so the CPU watchdog charges it, and adds 8192-bit and boundary probes to the workerd-diff corpus and strict tests.

### Deploy and secrets (#403)

- **`cello deploy --secrets-file PATH`** reads a JSON object of string values or a Wrangler-compatible dotenv file (comments, quotes, `export`, `KEY: value`, `$VAR`/`${VAR}` expansion from earlier entries and the process environment, with process environment overriding same-named file entries). Each entry becomes a `secret_text` binding readable as `env.NAME`, overrides a config `vars` entry, stops on a collision with another binding, drops JSON `null` entries like Wrangler, and inherits secrets unmentioned by the file from the currently active deployment (a config binding owns its name). Missing/malformed files, invalid names and `CELLO_NODE` fail with errors naming only path, key or line — values are never printed in errors, `--dry-run`, `--json` or progress. `--dry-run` includes inherited secrets only when a bucket is supplied (`--bucket` or `CELLO_BUCKET`).
- **`cello secret list|put|delete`** resolves the active deployment as serving does, lists names only, reads `put` values from stdin (never argv), and creates and activates a new immutable version adding, updating or deleting a secret. Active inheritance, served env changes, asset-only/no-deployment errors, output redaction, plaintext bucket storage, purge and rollback semantics are documented in `docs/guides/deploy.mdx` and `docs/reference/cli.md`.
- **Pointer CAS, immutable versions and project config.** Deploy and secret writes capture the fleet pointer version and store token when reading the active deployment and CAS against that snapshot, restoring queue attachments after a confirmed CAS loss; the project config is read once for inheritance and build; the immutable version id hashes the whole manifest including crons; conflicting manifest rewrites are refused; config vars named `__proto__` are omitted with a warning while explicit `__proto__` secrets are refused.

### Module registry, Worker Loader and Node compatibility (#397)

- **New module registry parity.** Under `new_module_registry` (default for compatibility dates on or after 2026-11-17 or no date; disabled at runtime under `python_workers` while the reported flag stays set), stack frames, `import.meta` (`url`, `main`, `filename`, `dirname`, `resolve`) and relative/query/fragment module resolution use percent-encoded `file:///bundle/...` URLs; the legacy registry keeps bare module names and empty `import.meta`. Node/cloudflare/sys specifiers normalize queries like workerd, queried bare builtins stay bundle URLs, compiled Wasm module handles survive past the 32-module process LRU, and fresh Wasm wrappers are rehydrated per evaluation.
- **Worker Loader explicit module kinds and validation.** Loader workers gain `cjs`, `text`, `data` and `json` kinds with workerd semantics and URL identities under both registries, including synthetic CommonJS wrappers, `require` resolution/cycles, TLA-in-require errors and legacy lock re-entry; Python modules in JavaScript bundles are refused. Module names must end in `.js`/`.py` (explicit kinds exempt); reserved `cloudflare:`/`workerd:`/`data:` names are refused under the new registry; dynamic `cello:internals` is rejected; the Loader's module dictionaries are null-prototype so a module named `__proto__` records and imports correctly.
- **Node compatibility matrix gating.** `node:*` availability, bare `node` specifier mapping, `import.meta.resolve` mapping, `process.getBuiltinModule`, `node:fs`/`node:os` flags, `node:async_hooks` under `nodejs_als` alone, and the `process`/`Buffer`/`global`/`setImmediate`/`clearImmediate` globals follow workerd's `nodeJsCompat`/`nodeJsCompatV2` switches; internal modules keep working without user-facing globals, and the legacy missing-module error matches workerd. Contradictory compatibility flag pairs are refused at config load, and docs in `docs/reference/cloudflare-compat.md` cover the matrix.

### WebSockets (#401/#402)

- **Closing handshake state and errors.** `close()` tracks outgoing and incoming close state, keeps CLOSING until the peer's Close frame or a transport drop, reports the peer's code/reason, validates close arguments before the accept/Released checks, and throws workerd's `TypeError` for `send()` after close; an unaccepted upgrade socket still throws the accept-refusal error. `web_socket_auto_reply_to_close` (from 2026-04-07) and `web_socket_manual_reply_to_close` are honored on the wire for inbound, outbound and fetch-upgrade sockets, including `accept({ allowHalfOpen })`; pre-accept peer Close reconciles with the host pump so the reciprocal Close is sent once.
- **Hibernation and same-isolate pairs.** Pair traffic between regular-accepted and `state.acceptWebSocket()` ends reaches `webSocketMessage`/`webSocketClose`/`webSocketError` in pipe order with tags, attachments, auto-response matching and CLOSING handler state; handler exceptions do not close the socket, and the close event completes before transports are released. Local-only hibernatable endpoints retire on isolate eviction, manual close replies survive request retirement (isolated Worker handlers and fetch-upgrade dials), failed constructor dials leave the registry empty, bare TCP disconnects and resets dispatch `close(1006, ...)` without an error event (or release a pending manual reply), and auto-response timestamps advance per exchange.

### Runtime lifecycle and tests

- **`StartRuntime` deadline and CPU watchdog.** `StartRuntime` is exempt from the short store-operation deadline but keeps a finite five-minute liveness bound (`RUNTIME_START_DEADLINE_MS`) that fails waiters and prevents duplicate starts; `FireAlarm` and other pending waits stay deadline-bounded. Module compile and top-level evaluation arm the CPU watchdog, with startup budget floored at Cloudflare's one second and a distinct startup CPU error on overrun.
- **De-flaked conformance tests.** CPU-limit, response-stream-budget, cron disarm/rearm and retire-leftover conformance waits now observe product-observable events instead of racing fixed wall windows; the shared `LogPump` is non-blocking, bounded and EOF-safe; cron rearm asserts it did not redeploy; and new regressions cover the runtime start deadline and stuck-start timeout.

## v0.4.2

0.4.2 closes the Durable Object compatibility gaps in #398 and #400: redirect-following fetch on DO-stub, brokered and global paths follows redirects like workerd, and WebSocket `close()`/`getTags()` match workerd on unaccepted pair sockets, released 101 handoffs, argument conversion and error messages. No storage format change and no required migration.

**Breaking changes.** None in configuration or API. Check these behavior changes before upgrading:

- **Durable Object stub, brokered, service-binding and global fetch now follow redirects like workerd (#398).** A shared follower handles 301/302/303 method rewrites without a body and 307/308 replay, follows up to 20 hops and then throws workerd's `TypeError` naming the visited URLs, resolves relative `Location` headers, rejects malformed or unsupported `Location` targets with `TypeError: Invalid Location header; unable to follow redirect.`, and refuses a one-time-use stream body on any redirect that would need to retransmit it (except a 303 rewritten to GET) with workerd's message. On a cross-origin hop only `Authorization` is stripped; the other request headers travel unchanged, and no `Referer` is added. `request.cf` is carried to follow-up hops. The host issues one `CELLO_FETCH_TIMEOUT_S` deadline on the first hop and follow-up hops reuse it, so the deadline bounds the whole redirect chain rather than each hop and a mocked `Date.now` can neither fail a plain fetch nor extend the chain.
- **Every redirect hop gets the first-request egress check.** Each hop runs the same pre-send URL/address check and port-pinned resolver as the initial request. A redirect to a bare IP that matches a `hostname:port` allowlist entry by resolved address and port now passes as it would directly, instead of requiring an IP or CIDR entry. `docs/guides/security.mdx` describes the rule.
- **`globalThis.fetch` has workerd's function shape.** It is a non-constructable `fetch` with length 0 and name `"fetch"`, and redirect hops dispatch through the private fetch implementation so a user `globalThis.fetch` wrapper runs once and cannot re-inject `Authorization` cross-origin.
- **The native redirect-follow path is removed.** Unreachable Rust follow-mode clients, redirect policies and the `TooManyRedirects` mapping are deleted; the host now sends one manual hop at a time and the shared follower owns the chain.
- **WebSocket `close()` on an unaccepted pair socket throws the accept-refusal `TypeError` (#400).** Closing a pair socket that neither `accept()` nor `state.acceptWebSocket()` claimed throws `You must call one of accept() or state.acceptWebSocket() on this WebSocket before sending messages.` and leaves `readyState` OPEN with the backlog intact; accepting the socket immediately afterwards still works. `state.acceptWebSocket()` accepts only the socket it was handed, leaving the pair's other end unaccepted for `close()` and `send()`.
- **WebSocket `close()` argument conversion and validation order match workerd (#400).** Supplied close code and reason are converted as workerd's JSG binding does before validation: the optional int code truncates toward zero, maps `NaN` and infinities to `0`, and refuses values outside int32; the reason converts to a USVString. An invalid supplied code throws `InvalidAccessError` `Invalid WebSocket close code: <int>.` first, then an over-long reason throws `SyntaxError`, and a reason supplied without a code throws `InvalidAccessError` `If you specify a WebSocket close reason, you must also specify a code.` Both conversions and validations precede the accept and Released checks.
- **A socket handed off in a 101 response is Released (#400).** After a 101 handoff, an otherwise valid `close()` returns silently and leaves `readyState` OPEN while invalid arguments still throw, matching workerd's adapter.
- **`DurableObjectState.getTags()` matches workerd's error types and messages.** A non-WebSocket argument throws `TypeError` `Failed to execute 'getTags' on 'DurableObjectState': parameter 1 is not of type 'WebSocket'.`; a regular accepted socket throws `Error` `only hibernatable websockets can have tags.`; an unaccepted socket throws `Error` `you must call 'acceptWebSocket()' before attempting to access the tags of a WebSocket.`
- **Workerd-diff coverage grows to 380 cases with no skips.** The new probes cover DO-stub, brokered, loader-global, service-binding and direct-fetch redirect following (including cf, streams, wrappers, invalid Locations and fetch shape), unaccepted pair close and getTags, and 101 handoff close.

## v0.4.1

0.4.1 closes the workerd compatibility window through workerd 1.20261211.1 (#380–#396): modern Web Crypto behind a flag, Temporal, Node 24 process identity, bundled Wasm source URLs, WebSocket handler/URL/send parity, fetch redirect and error parity, User Timing, `pipeTo()` cancellation, SQL cursor close, RPC call disposal and Durable Object transaction ordering. No storage format change and no required migration.

**Breaking changes.** None in configuration or API. Check these behavior changes before upgrading:

- **An unselected outbound WebSocket `protocol`/`extensions` now reads `null`** on default (legacy) open outbound sockets instead of `""`. With `websocket_standard_url_and_extensions` (opt-in, no implied date) an open socket keeps `""` and the constructor uses WHATWG URL parsing; `websocket_legacy_url_and_extensions` opts out, and setting both refuses startup.
- **Fetch error behavior and messages changed to match workerd.** An unsupported redirect mode rejects at `Request` construction with a message naming `fetch_redirect_error`; malformed HTTP response heads report `Server returned invalid HTTP response: ...`, failed connections report `Network connection failed: <cause>`, and a connection lost before the head reports `Network connection lost.` Under `fetch_invalid_response_type_error` (no implied date; `fetch_invalid_response_legacy_error` opts out; setting both refuses startup) malformed responses and failed connections reject with `TypeError` instead of `Error`. `redirect: "error"` requires `fetch_redirect_error` (implied from compatibility date 2026-12-22; `no_fetch_redirect_error` opts out) and rejects 301/302/303/307/308 without following them (not 304) on every Fetcher path: global `fetch()`, Durable Object stubs, Worker Loader entrypoints, facets, service bindings and `globalOutbound`; service-binding target requests always have `redirect: "manual"`.
- **Unsupported compatibility flags are refused at deploy and Worker Loader `load()`** instead of silently accepted: explicit `import_defer`, `connect_handler_starttls`, `connect_handler_immediate_tls` and `udp_ingress` fail with an error naming the flag, and `wasm_esm_integration_builtins` fails only when a deployed or loaded module actually imports a `wasm:*` builtin namespace (`wasm:js-string`, `wasm:js/string-constants`). Date-implied enablement (including `udp_ingress` from compatibility date 2026-12-16 or an omitted date) still boots. Stored manifests from earlier releases with those explicit flags or no compatibility date load with the unsupported features inert and a warning instead of failing fleet boot.
- **`Temporal` and `Date.prototype.toTemporalInstant` are present by default from compatibility date 2026-12-01** under `temporal`; `no_temporal` and older dates remove both. `Temporal.Now` uses the same I/O-frozen clock as `Date.now()` inside a turn and does not depend on monkeypatched `Instant`/`ZonedDateTime` helpers.
- **`process.version` reports Node 24 (`v24.22.2`, with `process.versions.node` `24.22.2`) from compatibility date 2026-11-24** under `nodejs_process_version_24`; earlier dates and `no_nodejs_process_version_24` keep Node 22 (`v22.23.4`).
- **`pipeTo()`/`pipeThrough()` propagate destination errors and cancels backward from compatibility date 2026-11-17** under `pipe_to_backward_propagation` (`no_pipe_to_backward_propagation` opts out; setting both refuses startup). A destination error or cancel rejects the pipe with the destination's error once the source cancel settles (or with the cancel's error if it fails), and a destination whose `close()` is already in flight rejects with workerd's closed-destination `TypeError`.
- **`WebSocket.send(Blob)` sends binary frames** ordered with string and buffer sends instead of the string `"[object Blob]"`.
- **An unawaited nested `storage.transaction()` no longer joins the outer transaction.** It is deferred to the next driver turn and runs after the outer transaction commits, matching workerd; awaited nesting still nests as a savepoint. `SqlStorageCursor.close()` and `Symbol.dispose` now end a cursor without stepping.
- **A removed `.cron` class no longer re-arms its alarm every 60 s (#381).** Once retirement confirms the serving deployment no longer exports `.cron`, the cell's armed alarm is dropped instead of being retried by failed-start backoff.
- **The workerd-diff pin moves from workerd 1.20261121.1 to 1.20261211.1**, with all 369 corpus cases agreeing and no skips.

### Durable Objects, SQL and RPC

- **A nested `storage.transaction()` started without `await` runs after the outer transaction commits (#380).** Nested starts are deferred to the next driver turn, so an unawaited inner callback neither joins the outer transaction nor delays its commit; awaited nesting still nests as a savepoint.
- **`SqlStorageCursor` has `close()` and `Symbol.dispose` (#384).** Closing ends the native statement without stepping, is idempotent, preserves counters and `columnNames`, and throws from another Durable Object. `rowsWritten` is counted per statement from a step-scoped SQLite update hook, matching workerd across early close, interleaved statements and trigger counts.
- **JS RPC call promises have `Symbol.dispose` (#395).** Under `rpc_dispose_cancels_call` (implied from compatibility date 2027-01-12; `no_rpc_dispose_cancels_call` opts out), disposing a pending call cancels it and rejects with `AbortError`; without the flag disposal only releases the completed result. Cancellation travels across service RPC to abort the callee's request, and disposing a local loopback entrypoint call aborts its context and cancels pending events. Cross-DO cursor errors carry workerd's `(I/O type: State)` suffix.
- **`Fetcher.scheduled()` is gated by `service_binding_extra_handlers`.** With the experimental flag unset (the default) a service binding exposes `scheduled()` through the RPC wildcard with RPC disposal semantics (`Symbol.dispose` always present, canceling with an `AbortError` when `rpc_dispose_cancels_call` is on); with it set the proper `scheduled()` handler is installed and is disposable under `rpc_dispose_cancels_call`. `docs/reference/cloudflare-compat.md` describes both, including the remaining suspended-same-isolate continuation limitation.

### WebSockets

- **`onopen`, `onmessage`, `onclose` and `onerror` exist on `WebSocket.prototype` (#382).** They are enumerable accessors with HTML handler semantics; dispatch runs an own `on<type>` handler first with the global object as receiver, skips listeners removed mid-dispatch in O(n), honours mid-dispatch clear/swap, and `util.inspect()` lists the handler properties.
- **WebSocket standard URL and extensions flag (#394).** `websocket_standard_url_and_extensions` parses the constructor URL with the WHATWG parser, maps `http:`/`https:` to `ws:`/`wss:`, compares protocols case-insensitively, rejects fragments, and keeps `protocol`/`extensions` as `""`. Without it (the default), legacy validation follows workerd's `scheme://authority` parser, URL objects are stringified, and numeric constructor arguments are rejected as invalid URLs.
- **`WebSocket.send(Blob)` sends binary bytes (#390),** ordered with string and buffer sends.
- **`send()` while `CONNECTING` throws workerd's default `TypeError` (#396).** `close()` during `CONNECTING` models workerd's Released state (`readyState` OPEN, dropped sends counted in `bufferedAmount`, error/close settlement).
- **Dial, accept and close parity with workerd.** A failed dial reports `Network connection lost` and closes with `1006` "Failed to establish websocket connection" (a non-101 handshake reports a `TypeError` naming the status); `accept()` on a `new WebSocket()` dial refuses while connecting or after close; a second `close()` while released is a no-op leaving `readyState` OPEN; invalid close codes report `Invalid WebSocket close code: <int>.` with JSG integer conversion, and an over-long close reason reports the 123-byte UTF-8 message.

### Fetch

- **`redirect: "error"` is enforced on every Fetcher path (#383),** including global `fetch()`, Durable Object stubs, Worker Loader entrypoints and `globalOutbound`, facets and service bindings; the redirect mode is threaded through the service broker and service-binding target requests stay `redirect: "manual"`.
- **Fetch errors match workerd (#393).** Malformed HTTP response heads, connect failures (DNS/TLS) and lost connections use workerd's `Server returned invalid HTTP response`, `Network connection failed` and `Network connection lost.` messages, with a public-egress resolver wrapper stripped from DNS causes so HTTPS DNS failures no longer add a false TLS prefix. `fetch_invalid_response_type_error` makes malformed responses and failed connections reject as `TypeError`; the marker stays scoped to fetch and is stripped from telemetry spans.

### Streams and performance

- **User Timing matches workerd (#385).** `performance.mark`, `measure`, `PerformanceMark` and `PerformanceObserver` accept any `detail` value, store a structured clone, throw `DataCloneError` without recording on uncloneable values, read a missing/`undefined` detail as `null` and omit it from `toJSON()`. Marks reject negative `startTime` and invalid options with workerd TypeErrors and DOMStrings; `measure()` validates options (including `{end, duration}`), rejects `PerformanceTiming` names, and reports missing marks as workerd's `SyntaxError` `DOMException` in end-before-start order.
- **`PerformanceObserver.supportedEntryTypes` is alphabetical and fresh on every read (#386).** It returns a new `["mark", "measure"]` array from a native read-only, enumerable, configurable accessor on `PerformanceObserver` itself, with no Proxy wrapper.
- **`pipeTo()`/`pipeThrough()` propagate destination failure backward (#387)** under `pipe_to_backward_propagation` (from 2026-11-17), including a destination whose `close()` was already in flight (rejecting with workerd's closed-destination `TypeError` under the flag, resolving `done` after cancelling the source on older dates) and write failures on a still-writable destination settling immediately.

### Globals, WebAssembly and compatibility flags

- **`Temporal` and `Date.prototype.toTemporalInstant` are exposed from compatibility date 2026-12-01 (#388).** Cello's V8 already includes Temporal; `finalize.js` now deletes the global only when `temporal` is off. `Temporal.Now`'s clock-reading methods derive from the I/O-frozen timestamp while preserving native names, lengths and descriptors, and capture the native helpers at harness init so monkeypatching them does not break `Temporal.Now`.
- **Node.js 24 process identity (#389).** From compatibility date 2026-11-24 under `nodejs_process_version_24`, `process.version` and `process.versions.node` report workerd's Node 24 values.
- **Bundled Wasm stack frames use module source URLs (#392).** From compatibility date 2026-12-01 under `wasm_source_url_support`, frames read `<source URL>:wasm-function[...]`; `new_module_registry` (from 2026-11-17; `legacy_module_registry` opts out) names them with workerd's percent-encoded `file:///bundle/<module>` URL, while the legacy registry uses the bare module name and older dates keep `wasm://wasm/<hash>`. Identical Wasm bytes under different module names now keep distinct source URLs (V8's bytes-only native-module cache is disabled while Cello's own cache keys by bytes and source URL), and Worker Loader Workers follow their own compatibility date, flags and registry setting. Contradictory enable/disable flag pairs are refused at config load.
- **Unsupported compatibility flags fail loudly.** Explicit `import_defer`, `connect_handler_starttls`, `connect_handler_immediate_tls` and `udp_ingress` are refused at deploy and Worker Loader `load()`, `wasm_esm_integration_builtins` fails only on modules importing `wasm:*` builtins, and legacy stored manifests warn and serve with the features inert. `Cloudflare.compatibilityFlags` reports only honored flags.

### Web Crypto and `node:crypto`

- **`webcrypto_modern_algorithms` exposes the modern Web Crypto set (#391).** The flag (explicit only; `experimental` does not enable it) exposes SHA3-256/384/512, cSHAKE256, TurboSHAKE256 (default domain separation), ChaCha20-Poly1305, ML-KEM-768/1024, ML-DSA-44/65/87, MLKEM768-X25519, AKP JWKs, `raw-public`/`raw-seed`/`raw-secret` formats, `getPublicKey()` and the static `SubtleCrypto.supports()`. XOF output precharges its ArrayBuffer budget before allocating and fills it in chunks, refusing oversized requests promptly. ML-DSA signing is randomized; HMAC key lengths are validated on raw/JWK imports and KEM shared-key imports; padded base64url ML-KEM private JWK seeds are rejected; EC/OKP JWK points, curve dispatch and `namedCurve` validation match workerd's `DataError`/`SyntaxError`/`NotSupportedError` behavior; `supports()` has length 0, ignores non-number third arguments and includes the RSA-RAW tables; key-material crates enable zeroization.
- **`node:crypto` and `deriveBits` parity (#396).** `randomUUIDv7()` exists with Node's options validation; invalid EC/OKP JWK points throw `DataError`/`SyntaxError` `DOMException`s and unknown EC curves throw `NotSupportedError` before parse; `deriveBits()` truncates fractional lengths with WebIDL unsigned-long conversion and range-checks the result; HKDF/PBKDF2 with length 0 return an empty buffer.

### Other API gaps (#396)

- **`node:util.MIMEType.parse()`** returns a parsed `MIMEType` or `null` for invalid input, with `length` 1.
- **`node:url` exports the global `URLPattern`** on both the named and default exports.
- **`Blob.slice()` uses WebIDL `[Clamp]` conversion** for fractional offsets and ties-to-even rounding, clamping to `[0, size]`.
- **Durable Object `get()` validates its options dictionary** and rejects `locationHint: "offpeak"` unless `offpeak_location_hint` (or `experimental`) is set.
- **`webcrypto_ed25519_spec_verify`** (from compatibility date 2027-01-12; `no_webcrypto_ed25519_spec_verify` opts out) selects workerd's spec-compliant Ed25519 verification path; without it the legacy path keeps accepting small-order points and rejects wrong-length signatures with `OperationError`.
- **Docs:** `docs/reference/cloudflare-compat.md`, `docs/reference/wasm.md` and `docs/services/durable-objects.mdx` document the new flags, Wasm source URLs, Temporal clock, transaction ordering and scheduled/RPC disposal behavior.

## v0.4.0

0.4.0 ports the security and stability fixes that meln1k/cellDST (an independent celld fork) landed between v0.6.3-patch.2 and v0.7.4 wherever Cello was affected, and pins the rest with tests. It also fixes cron schedules that never armed or never disarmed, a lost-wake flake in woken continuations (#356), and first-readiness stalls under a cgroup memory limit (#364). No storage format change, no required migration.

**Breaking changes.** None in configuration or API. Check these behavior changes before upgrading:

- **An idle stateless Worker keeps one warm isolate.** The 30 s reap no longer retires a pool's last live isolate, so a node holds one isolate per deployed script while idle instead of none. The isolate is still freed while the node sheds under `CELLO_MAX_RSS_MB` or cgroup pressure, and when its deployment is superseded.
- **A first claim of a new Durable Object lists its LTX prefix once more** before it writes the ownership record. Cold creates through `newUniqueId()` keep skipping it; other cold creates pay one more LIST (Class A) request. `CELLO_SKIP_ORPHAN_LTX_CHECK` still opts out.
- **WebSocket frames a peer sends before `accept()` are now held and delivered after it**, with bounds that close the socket with `1009` (see the WebSocket entry).
- **A request body whose upload was refused stays locked**, as on workerd: `getReader()` on it throws `TypeError` instead of returning a cancelled stream.

### Durable Objects and Workers

- **Background work of a live Durable Object can run `storage.transaction()`.** Work whose starting event had ended was refused with "the cell event ended before it could acquire an input gate"; workerd, which runs an instance's events in one context, commits it. It now takes the input gate when a live event of the same cell drives it: resumed by a later event of that cell (a request, a WebSocket message), or inside another event's `blockConcurrencyWhile()`. Work driven by another cell's event is still refused, and the input-gate host ops now check the executing cell (cellDST #59).
- **Resetting or aborting a parent Durable Object stops its facets.** A failed `blockConcurrencyWhile()` or `ctx.abort()` left the old facet run holding its database, so the replacement answered "facet storage open failed: database is locked". The parent now aborts its facets, each facet's failure is contained so the reset always completes, and a new facet run waits up to 5 s for the old one to close (cellDST #17).
- **WebSocket messages and the close a peer sends between the 101 and `accept()` are delivered after `accept()`**, in wire order, instead of being lost (the socket closed and the close event never fired). Held frames are bounded per socket (just under the 32 MiB message cap plus one message) and per cell (64 MiB across never-accepted sockets, plus one message); the socket that crosses a bound closes with `1009`. A guest `close()` or the cell's release drops what a never-accepted socket holds, and a cell keeps at most 256 closed sockets it never accepted. `docs/reference/limits.md` gives the exact accounting (cellDST #151).
- **A `fetch()` whose upload is refused before dispatch** (denied egress, exhausted subrequest budget) rejects at once and cancels its body's producer, instead of hanging when the producer's `cancel()` never settles.
- **A woken continuation's work no longer hangs when the event that created it retires in the same turn.** The cell driver took its hand-off mailbox only at the bottom of a pass, so a hand-off that landed during that window was accepted and then dropped (#356).

- **A late outbound WebSocket handshake closes its peer with `1012` instead of attaching to the replacement.** An outbound dial that finished after its Durable Object (or the root of the facet that dialed) was reset handed the replacement a socket it never asked for, and the peer saw an abnormal `1006`. A dial now carries the runtime activation that made it; when that activation or the operation awaiting the dial is gone, nothing is registered and the peer is closed with `1012` "initiating runtime stopped" (#370).

- **A second `cancel()` on a closed or errored `ReadableStream` no longer runs the source's `cancel()` again.** It resolves on a closed stream and rejects with the stored error on an errored one, as on workerd, and every cancel marks the stream disturbed, so a cancelled stream is refused as a request body (also for byte streams and `IdentityTransformStream`) (#371).

### Cron Triggers

- **A cron schedule whose arm failed is retried on every pointer-watcher round.** A deployment that added `triggers.crons` while the node could not yet activate the reserved `.cron` cell (capacity held, or no authority within the boot wait) never ran `scheduled()` until the next deploy. Boot, every adoption and every watcher round -- including a round that finds the deployment unchanged -- now retry the arm (30 s poll). A permanently unarmable cell logs `cron schedule not armed` once per poll.
- **A deployment that removes its crons disarms the schedule.** The old `.cron` cell's alarm and wake entry stayed due, and the waker re-activated a class that no longer existed on every scan. The node now disarms the cell before the new deployment takes over, and retires the wake entry of a `.cron` cell whose class the serving deployment no longer exports.

### Durability and capacity

- **A runtime that fails to start closes the database its restore opened** (also the second half of a failed swap restart), after proving its committed writes to the bucket, instead of leaking the replica (cellDST d9ee4bf).
- **A failed alarm handler's re-arm keeps a newer, not-yet-covered alarm from eviction**, so a cell is never evicted with an alarm nothing in the bucket would wake (cellDST f9ff94e).
- **A clean reload's prune waits out restores in flight** and refuses new ones, so no live database is left behind the clean-reload marker (cellDST 1bdbe50).
- **A first claim re-checks for LTX before it writes the ownership record**, so it cannot land over a lost record (cellDST ce9f84c; see Breaking changes for the cost).
- **A node under memory pressure keeps shedding after a cut that only looked flat** because a starting cell's memory landed under it (cellDST 400baf0).
- **First readiness no longer stalls under a cgroup memory limit.** `/proc/self/statm` RSS inflated by kernel-retained `MADV_FREE` / THP pages overrode the cgroup working set in the readiness headroom check, holding `/.well-known/cello/health` at `503` (one observed run opened after ~41 s; others outlasted Noite's 120 s startup budget; the fleet-gate deadline only logs and cannot open readiness). The process measurement is now bounded by the cgroup working set (#364).
- **Internal bucket objects carry a `Content-Type`**: `application/json` for `.json` keys, `application/octet-stream` otherwise, so strict S3 transfer verification accepts them.
- **Shell diagnostics are written as one stderr line.** A tracing event could land inside a diagnostic (`cello runtime start failed for …`), splitting it across two lines for anyone grepping the log.

### `cello dev`

- **Paginated R2/KV listings seek to their cursor** instead of rescanning the whole prefix for every page.

### Tests and docs (no production change)

- Ports cellDST's facet-isolation attacks (#62, #65): storage/SQL, child facets, SQL and `kv.list()` cursors, hibernatable WebSockets, input gate and stale storage handles are all refused on Cello; `docs/concepts/security-boundary.md` states what a Durable Object op is confined to.
- Pins that a Durable Object alarm due after the node lease lapsed neither fires nor is dropped, that the alarm wake waits behind a balancing handoff, workerd's overlapping-transaction transcripts, non-ASCII header bytes on the WebSocket-upgrade ingress, and that background timers and I/O survive their event (cellDST #43, #36).
- Docs: Noite's `cello-engine/v1` vendoring is described as shipped; release notes and the install line use `https://cello.ryuzcorp.com/`; the lost-`own.json` repair writes the released record `2^20` epochs above the newest LTX epoch (and above an earlier repair's record).

## v0.3.9

0.3.9 adds an operator-only D1 size read (`cello d1 size`), an opt-in strict stop contract (`--require-drain-proof`) that lets a migration consumer trust exit `0`, and engine conformance lanes for Docker 28.0.4 and Podman 4.9.3/5.7.0 that check the committed manifest against live traffic. No storage format change and no required migration.

**Breaking changes.** None. The drain-proof flag is opt-in (the default stop and its exit codes are unchanged) and `d1 size` is a new operator-only command.

- **Operator-only `d1-size/v1`.** `cello d1 size DATABASE` measures the bytes a D1 quota counts -- the file's live pages without Cello's control tables, times the page size, the same definition `meta.size_after` uses -- from the owning cell's live SQLite in one turn. It rides the signed `/runtime/<scope>` route; there is no Worker binding operation for it. The engine's metadata read is capped at 5 seconds and never serializes application rows. Every failure (unreachable fleet, timeout, failed or partial recovery, an unreadable metadata read, a zero-page or corrupt header, or an implausible page size) is an error, never a zero. The only zero is explicit: a database with neither an ownership record nor LTX under its cell prefix was never materialized, and is answered without waking (and creating) it. `--json` prints `{"version":1,"bytes":N,"materialized":true|false}`. Ordinary `size_after` metadata is unchanged.
- **Engine conformance covers Docker and Podman 4.9/5.7, and checks the manifest against live traffic.** The `real_engine_*` tests now capture every request the node sends the daemon and match it against the committed `cello-engine/v1` entry for the engine variant; an entry that stops describing a real request fails the lane. GitHub-hosted lanes run them on Docker 28.0.4 (ubuntu-24.04), Podman 4.9.3 (ubuntu-24.04), and Podman 5.7.0 (ubuntu-26.04), each asserting its daemon version. No production change.
- **`--require-drain-proof` gives a migration consumer a trustworthy stop.** A graceful stop exits `0` even when its deadline cut the drain, and a local-only node never wrote portable state, so exit `0` could not mean "the bucket holds every acknowledged write". With the flag, the node exits `0` only after the required mode's drain completes, its bucket node-log record is sealed (or was never published, which proves the session acknowledged nothing outside the bucket), the local durability shutdown joined, and no detached staged-invoke task is still live; otherwise it exits `4` with a stderr summary naming the failed fact. Only a Preserve stop qualifies by default: a handoff releases cells to successors, so it exits `4` unless `--drain-proof-handoff` explicitly accepts the per-node certificate. The portable state at exit `0` is the bucket (`cells/` plus a `sealed` `nodes/<node>.json` record, or no record when nothing was acknowledged past the bucket); a sealed record that also declared retained bundle rows unrecoverable is refused (`node_log=loss-declared`), because those rows have no per-cell copy. Local replicas and the clean-reload certificate are not claimed. A `SIGKILL`, crash, or self-fence (`3`) is never proof. Pinned by the local-only and bucket-backed real-process cases in `tests/drain_outcome_conformance.rs` and the seal-proof unit tests.

## v0.3.8
v0.3.7 was tagged but never published: the publish gate's CI-run lookup failed on its commit (fixed in this release), so no v0.3.7 release, images, or manifest exist. 0.3.8 ships everything below.
0.3.8 adds a versioned engine-request manifest (`cello-engine/v1`) so container-engine consumers can pin the exact requests a Cello release sends the engine. No storage format change, no behavior change, no required migration.

**Breaking changes.** None.

- **Versioned engine-request manifest (`cello-engine/v1`).** `cello engine-manifest [--engine docker|podman] [--apparmor]` prints every request the node sends the container engine — path/query templates with named slots, timeout classes, `security-exact` vs `structural` bodies — plus sha256 over the raw fence rulesets, shell, AppArmor profile, and kill-scan template, generated from the same consts and constructors the node uses. The committed copy is `docs/reference/engine-manifest.json`; the `manifest-drift` CI job fails any content move without a `MANIFEST_VERSION` bump, and every GitHub Release attaches `cello-engine-manifest-<version>.json` generated by that release's own binary. Noite plans to vendor the manifest per pinned Cello version and review its diff at pin time (spec, not yet implemented). No runtime behavior change.
- **Manifest bump check exempts the release stamp.** `check-manifest-bump.sh` normalizes the `cello_version` stamp before comparing (jq, else a narrow sed on the exact key line), so release re-stamps pass without a `MANIFEST_VERSION` bump while any other content move still fails; covered by `scripts/tests/check-manifest-bump.test.sh`. No production change.
- **Landing page shows the release version again.** The hero eyebrow and the JSON-LD `softwareVersion` still said 0.3.5 after 0.3.6 shipped; both now read 0.3.8, and `scripts/check-docs.mjs` fails when either drifts from `crates/cello/Cargo.toml`. No production change.
- **Publish gate no longer relies on the runs API status filter.** The `Verify the tag` step queries workflow runs without `status=success` and enforces success via the run `conclusion` instead; no production change.

## v0.3.6
0.3.6 makes fenced containers work on Podman hosts: engine-aware bridge creation, DNS through the fence, and exec kill under a Cello-owned AppArmor profile. Verified end to end in the `podman` CI lane on Podman 4.9.3 (ubuntu-24.04). No storage format change or required migration. Docker hosts also install the new bridge-family table, which drops frames switched between ports of the cello bridges (the L2 traffic the inet forward chain never sees when the host disables bridge-nf-call-iptables); their nftables ruleset is otherwise byte-identical.

**Breaking changes.** Check these before upgrading Podman hosts:

- **Fence install fails closed when the AppArmor profile cannot load.** On Podman hosts with AppArmor, container starts now refuse instead of running with silently unkilled execs, and an upgraded node against a pre-upgrade deployment refuses container starts until you redeploy (the fence error carries the redeploy directive). If the `cello-default` profile fails to load, fix AppArmor before restarting fenced containers.
- **Podman fence admits DNS (UDP+TCP port 53) from the `cello` bridges.** Fenced containers can now resolve through the host's DNS; every other host port stays rejected.
- **Same-bridge isolation now applies on Docker too.** The new bridge-family table drops frames switched between ports of a cello bridge on every engine — the L2 traffic the inet forward chain cannot see. Cross-bridge container traffic was already rejected by the forward chain; this closes the remaining same-bridge path.

- **Container networks drop the Docker-only ICC option on Podman.** `cello` detects the engine from `GET /version` and creates Podman bridges with the bridge name alone, never `com.docker.network.bridge.enable_icc` (which Podman warns on and maps onto netavark `isolate` version-dependently instead of isolating the bridge). Container isolation is the nftables fence plus, for same-bridge traffic the inet chain cannot see, a bridge-family table dropping frames switched between ports of the cello bridges — installed by the same privileged fence container, so it holds whatever uid or netns `cello` itself runs in. The new `podman` CI lane verifies end to end: a container reaches the public Internet by address but not its neighbour. Docker keeps its bridge option; the bridge table additionally covers hosts where the inet forward chain cannot see that L2 traffic either.

- **Podman containers resolve DNS through the fence.** Netavark serves container DNS from the bridge gateway, which the nftables input chain rejected, so fenced containers on Podman failed every lookup (`EAI_AGAIN`) while Docker's `127.0.0.11` resolver never crosses the fence. The Podman fence now admits UDP+TCP port 53 from the `cello` bridges; every other host port stays rejected. Tenants keep the engine's resolver (and the operator's upstream DNS policy and container-name resolution) instead of a pinned public resolver: queries follow the host's DNS as on Docker. Docker's ruleset is byte-identical. Pinned by the `real_engine_dns_and_https_fetch_from_fenced_container` black-box test in the `podman` CI lane: a fenced container resolves a public name, completes an HTTPS fetch, and finds a non-DNS host port closed.

- **Podman exec kill works under a Cello-owned AppArmor profile.** The stock `containers-default` profile (stacked as `containers-default-…//&crun`) denies both the `kill`'s `/proc` scan and cross-exec signals, so kills silently matched nothing and hung. On Podman hosts with AppArmor the fence container now also loads a `cello-default` profile (modelled on Docker's `docker-default`: same allows and denies including the same-profile signal/ptrace rules, the confined-daemon signal rule omitted, plus peers for the runtime stacks `cello-default//&crun` and `//&runc` the execs actually carry), and Podman containers run under it; a load failure fails the fence install so starts refuse instead of running unkilled. Detection is host-side — the fence verifies enforcement itself and reports back — so nodes running in a container without `/etc/apparmor.d` still select the profile; the kill scan itself matches the whole NUL-delimited `CELLO_EXEC_ID` entry, so a tenant `MY_CELLO_EXEC_ID` can no longer redirect a kill. Upgrading needs a redeploy for container workloads on Podman with AppArmor: the fence image gains the parser, and an upgraded node against a pre-upgrade deployment refuses container starts (fail-closed, with a redeploy directive in the fence error) until then. Docker is unchanged (its fence keeps the old privileges), and a kill that signals nothing is now an error (`container_exec_kill_failed`) instead of a silent no-op. Pinned by the `real_engine_kill/abort_settles_a_process_tree` black-box tests in the `podman` CI lane.

- **Docs move to cello.ryuzcorp.com.** The site's canonical URL and links follow the new GitHub Pages custom domain. No production change.
- **Docs overhaul.** Rewritten scannable docs, a new standalone landing page with updated branding and SEO metadata, and the Ryuz Corp links. No production change.

## v0.3.5

0.3.5 fixes four Workers and Wrangler compatibility issues and adds a branded Durable Objects landing. There is no storage format change or required migration.

- **D1 JSON keeps SELECT column order (#340).** `cello d1 execute --json` and `cello d1 execute --batch --json` now print row keys in SELECT order instead of alphabetically. The output shapes and runtime D1 binding are unchanged.
- **Local config name is optional (#341).** `cello d1 execute --local` and `cello dev` no longer require a top-level config name; remote and deploy flows still require it.
- **Asset-only projects ignore unused vars/dotenv (#342).** They accept string-valued `vars` and dotenv entries without creating Worker bindings. Non-string `vars` values are still refused.
- **Rewriting a request URL preserves its body (#339).** `new Request(url, request)` and `fetch(url, request)` now use the initializer's one-shot body instead of dropping it. If you also need to read the original body, pass `request.clone()` as the initializer.
- **New Durable Objects landing (#343).** The site explains named objects, SQLite persistence, and self-hosting from one node to a fleet, with updated Cello branding.

## v0.3.4

0.3.4 fixes a critical live-L0-retention data-loss bug (#337), persists pre-accept WebSocket attachments (#335), unblocks dead-owner recovery when a follower lease is absent past witness grace (upstream `denoland/celld#245`/`#273`), and cuts S3 request count and wake/write latency across dormant wakes, hot concurrent writes, cold creates, and idle memory management. No breaking changes; rolling-upgrade compatible with 0.3.3.

- **Critical: live L0 compaction retention never loses uncovered rows (#337).** `sync_cell` and `bundle_loop` now start capture above `percell_coverage` (including `compacted_txid`), advance `compacted_txid` monotonically (`fetch_max`), publish `durable_txid` after `compacted_txid` before `retain_l0_through`, and fail closed if any local L0 above coverage is missing.
- **Pre-accept `WebSocket.serializeAttachment()` persists across deploys (#335, upstream `celld#329`).** Calling `serializeAttachment()` on a server WebSocket before `acceptWebSocket()` now encodes strictly upfront and flushes the attachment right after accept. Pinned by `ws_pre_accept_attachment_conformance`.
- **Dead-owner recovery no longer wedges on an absent follower lease (upstream `celld#245`/`#273`).** `recover_serial` treats a missing follower lease (`Ok(None)`) as inconclusive during the dead leader's 3×-TTL witness grace and counts the member gone past grace, declaring bounded loss and sealing cleanly while transient read errors remain inconclusive.
- **Same-epoch dormant resume cuts post-eviction wake latency and S3 cost in half (`CELLO_RESUME_DORMANT_LOCAL`, default `1`).** Idle-evicted cells this node still owns keep `.db.sqlite-litestream` beside `db.evicted` only on a clean close with an empty WAL and `staged == percell_coverage`, carrying the upload journal, lazy-handoff state, and `compacted_txid` in memory. Subsequent wakes reopen the same epoch with zero `GET`/`PUT own.json` (24-cell churn wake p50 drops from 416 ms to 209 ms and wake requests from 48 A / 48 B to 24 A / 24 B on 1 and 3 nodes). Re-evictions prove durability either via a handoff snapshot PUT (advancing the compaction base past the trimmed prefix) or, on the L0-chain path, by verifying exact-TXID remote coverage (`epoch_replicated_through`); facet use or any local miss falls back cleanly to `ReadOwner` + bucket restore.
- **Two-tier idle eviction (`CELLO_IDLE_ISOLATE_S`, opt-in).** Drops an idle cell's JavaScript isolate into `Phase::Parked` with zero bucket I/O while keeping its local database and LTX handle warm for direct `StartRuntime` wakes, before `CELLO_IDLE_EVICT_S` retires storage to `Dormant`. Shutdown drains and fences flush `Parked` storage cleanly.
- **Hot-write ownership read coalescing.** Durability waiters wake highest ticket first and bucket-proof completions deliver highest position first, cutting hot concurrent `GET own.json` calls from 48–60 down to 24–25 (1:1 with LTX PUTs) at 81 w/s.
- **Cold-create orphan-LTX `LIST` bypass.** Fresh `newUniqueId()` cells skip the defensive `LIST cells/*/ltx/` check via a bounded one-shot registry (65,536 entries); named IDs can opt in via `CELLO_SKIP_ORPHAN_LTX_CHECK=1` (cold p50 518 → 417 ms, steady churn Class A 146 → 122).

## v0.3.3

0.3.3 closes every open issue (#320–#324, #329, #330). Client disconnects now behave as in workerd: awaited work settles and the handler runs to its end, so a D1 write is no longer reported failed while it commits (#325). Deployment handlers get workerd's per-invocation CPU limit, so a synchronous infinite loop no longer wedges an isolate (#332). Overlapping transactions serialize instead of deadlocking (#327), an alarm never runs two copies at once (#328), outbound fetches stream their request bodies (#331), and plain bucket writes retry OVH's `OperationAborted` (#326). The workerd-diff gate has 311 cases, all agreeing.

**Breaking changes.** Check these before upgrading:

- **`request.signal` follows the `enable_request_signal` compatibility flag (#325).** A client disconnect fires `request.signal` only with `enable_request_signal`, or a compatibility date of 2026-11-17 or later, as in workerd; `disable_request_signal` opts out. 0.3.2 fired it on every disconnect. Workers with an older date that stop streams on the signal (for example SSE helpers given `signal: request.signal`) must add the flag; otherwise a disconnected stream stays parked until the HTTP stream idle deadline (`CELLO_HTTP_STREAM_IDLE_S`, 60 s by default).
- **Disconnected requests run to completion (#325).** Handlers keep running after the client leaves, bounded by the handler budget (`CELLO_HANDLER_BUDGET_S`, 300 s) for unanswered handlers and the stream idle deadline for parked streams.
- **Deployment handlers have a CPU limit (#332).** Each invocation may use 30 s of CPU by default (wrangler `limits.cpu_ms`, 1 to 300000); past it the event fails with `Worker exceeded CPU limit of N ms` (HTTP 500), the isolate recovers and Durable Object state is kept. Time spent awaiting I/O or timers is not charged. `cello deploy` now accepts the `limits` key.

- **Awaited work survives a client disconnect (#325, #322).** Timers, Durable Object and service stub calls, D1 batches and outgoing `fetch` calls settle normally after the client disconnects; code after them runs and the response is discarded. A timer shared with another request fires at its deadline instead of at the disconnect (#322). Writes to a disconnected response stream neither error nor end the handler, as in workerd; Cello parks on the first write after the disconnect where workerd resolves one more write first. A first `ctx.waitUntil()` registered after the disconnect runs. Explicit caller aborts tear down Durable Object, service and brokered-egress callees, and shutdown keeps 0.3.2's sequence while draining connections through it, so a node with a child Durable Object call in flight still exits about a second after SIGTERM with a clean drain. Pinned by `d1_disconnect_conformance` (unmodified, was failing), the new `fetch_disconnect_conformance`, `stream_disconnect_conformance`, `timer_shared_conformance`, `late_waituntil_conformance`, `svc_abort_conformance` and `shutdown_children_conformance` suites.
- **Adopted outbound calls end with their event (#325, #329).** A background event that times out tears down the outbound fetches it adopted, so `woken_outbound_conformance` no longer times out in CI (#329).
- **Deployment CPU limit (#332, #330).** A synchronous loop that never yields is terminated at the CPU limit instead of wedging the isolate and every cell on it. An alarm killed this way retries, as a throw would. Pinned by `cpu_limit_conformance` (`spin_fails_fast_with_the_cpu_error`, `isolate_recovers_and_other_cells_keep_serving`, `alarm_spin_is_terminated_and_retried`, `long_async_waits_are_not_charged_cpu`).
- **Overlapping transactions serialize (#327, #321).** Two `storage.transaction()` calls started in one event no longer deadlock until the 30 s `blockConcurrencyWhile` reset; they run in call order, as in workerd. Gate case `do/transaction-overlap`.
- **One alarm at a time (#328, #323).** An operation-deadline expiry no longer retires a running alarm and fires a second copy beside it; only the handler's own outcome settles the alarm, and a hung handler is bounded by the handler budget. Pinned by `alarm_single_flight_conformance` and the hung-alarm budget test.
- **Outbound fetch streams request bodies (#331, #320).** A `ReadableStream` request body streams instead of being buffered, a fetched `Response.body` can be passed through (no more `the body stream is not owned`), Durable Object stub fetches stream the same way, and a body that ends short of its advertised `Content-Length` fails the fetch. Gate cases `fetch-upload-modes`, `fetch-upload-framing`, `fetch-upload-errors`, `fetch-upload-abort`, `fetch-upload-drip`, `fetch-do-upload-modes` and `fetch-upload-length-mismatch`; `fetch_streaming_upload_conformance`.
- **Plain bucket writes retry `OperationAborted` (#326, #324).** `Bucket::put` retries OVH-style 409 `OperationAborted` same-key races with the conditional-write backoff (4 retries), so wake-entry publishes survive them. No other error retries.

## v0.3.2

0.3.2 closes the last open stream-ordering difference from 0.3.1 (#290: on plain streams, `abort()`, a later `write()` and `writer.closed` now settle in workerd's order) and fixes twelve more issues: three cron/wake time-boundary crashes and wrong matches (#292, #293, #294), non-ASCII request headers dropped on ingress (#295), no per-node serving report (#296), the missing esbuild in the release image (#297), the single-node write fan-out collapse (#298, which does not reproduce on Cello and is now pinned by tests), woken continuations that never settled (#299, #303), the arm64 abort on 16 KiB page kernels (#300), unbounded dev L0 growth (#301), and the failed first facet open after a 0.5.1 bucket upgrade (#302). The `scripts/workerd-diff` gate now runs 303 cases and every one agrees.

**Breaking changes.** None. Every behavior change below moves Cello toward workerd (or fixes an outright failure); there are no configuration or bucket-format changes, and old node leases without the new serving field still read.

- **Plain-stream aborts settle in workerd's order (#290).** On a plain `TransformStream`, `abort()` now settles after `writer.closed` rejects, with and without a write parked in `transform` -- Cello used to resolve the abort first. On an idle plain `WritableStream`, `abort()` followed by a same-turn `write()` now settles the abort first, then rejects the write and `writer.closed`; a write issued after an abort that raced a failing `close()` also settles in workerd's order, and every such write rejects with the stream's stored error, never a throwing sink's cleanup error. Pinned by the `transform-abort-order`, `writable-abort-write-order`, `writable-abort-throw-order` and `writable-abort-close-race` workerd-diff cases; the order cases fail on v0.3.1.
- **Cron and wake time boundaries hold at the edges (#292, #293, #294).** `next_after` answers `None` past the last representable minute instead of wrapping to a time before `after_ms`; wake entry keys with 5+-digit years (for example year 10000) round-trip instead of being rejected, while malformed keys stay rejected; and a `0 0 L-2W` schedule matches once in August 2026 instead of twice. Pinned by nine `cron_wake_bounds` unit tests, all failing before.
- **Non-ASCII request headers are delivered end to end (#295).** An incoming header value that is not ASCII is decoded as UTF-8 with replacement instead of dropping the header, so a valid non-ASCII `Cookie` stays visible and an undecodable byte becomes U+FFFD, as in workerd; the way back out encodes the Worker's string as UTF-8, so valid values round-trip byte-for-byte. Pinned by four black-box conformance tests (single-node echo/reflect/proxy plus a two-node tunneled leg) and by the `header-non-ascii-bytes` workerd-diff case, which sends the same raw bytes to both runtimes.
- **`cello versions` reports what each node actually serves (#296).** Every node lease now carries the deployment identity the node adopted, and `versions` lists each node beside the pointer marks -- `current`, `stale`, or `unknown` for leases that predate serving reports -- so an orchestrator can tell a correct deploy from a stale fleet. Old leases decode with `serving: None`; old readers ignore the new key.
- **The release image ships esbuild (#297).** The official `ghcr.io` image now carries the repo-pinned esbuild 0.28.2 at `/usr/local/bin/esbuild` (checksummed per arch, asserted at build time), so `cello dev` and `deploy` of Worker code work inside the image with no host install. The release-smoke gate probes it.
- **Single-node write throughput does not collapse as writes spread over objects (#298).** The upstream collapse (1828 to about 250 req/s once writes spread over 8 objects) does not reproduce on Cello: an end-to-end single-node benchmark with bucket durability against S3 at 5, 10 and 100 ms of added latency kept throughput flat or rising from 1 to 32 objects. No production change: `fanout_cell_spread_does_not_serialize_rounds` pins that per-cell proof rounds overlap across cells, and the `ltx_repl` and `durability` probes document the per-cell PUT cost.
- **Woken continuations run under the live ambient event (#299, #303).** A continuation woken after its origin event finished -- a facet call started from a finished fetch's promise continuation, or a woken continuation's own-cell `storage.put` -- now runs under the live same-cell ambient instead of failing with `already ended` / `not bound to the executing cell`, as workerd runs it. Budgets, egress accounting and cancellation follow the adopting event; cross-cell, stateless, unknown-tombstone and closed-mailbox hands are still refused loudly. Pinned by the extended `woken_outbound` conformance legs (fetch, storage, facet, cancellation, forgery) and a WebSocket leg in the shape of upstream denoland/celld#287: a read loop started by a fetch that returned 101 makes a facet call per message, which hung on v0.3.1.
- **The arm64 binary starts on 16 KiB and 64 KiB page kernels (#300).** The image builds jemalloc with `--with-lg-page=16` on arm64 (64 KiB max, covering 4 KiB, 16 KiB and 64 KiB kernels, such as the Raspberry Pi 5 default), asserted from the build's effective configuration; the amd64 build is unchanged. Costs some extra allocator overhead on 4 KiB systems, noted under Requirements.
- **Compaction trims live-epoch dev L0s (#301).** On `cello dev`, a successful fold now deletes the live-epoch L0 segments its L1 supersedes, so dev stores stop growing a segment per write; a failed delete stays journaled for the next fold, and eviction behavior is unchanged. Bucket backends keep the old posture.
- **First facet opens are serialized (#302).** Two concurrent first-opens of the same facet file no longer race the legacy-image replay (one loser failed with `SQLITE_BUSY`) and the winner no longer fails disabling lookaside after a peer's concurrent DDL: opens take a per-file lock and disable lookaside before the first statement. Each lock is dropped once its last opener releases it, so the lock map does not grow with every facet file a node has opened. Pinned by the `concurrent_first_open_serializes`, `distinct_first_opens_leave_no_locks` and `concurrent_first_opens_leave_no_lock` regression tests.

## v0.3.1

0.3.1 finishes what 0.3.0 left open. It drops the 0.2.9 plain-key R2 cursors, as the 0.3.0 notes announced, and fixes the two stream edge races tracked in #283, including a hang when `abort()` met a parked write with no reader. The `local_store` batching test no longer flakes under host load (#240); that change is test-only. The `scripts/workerd-diff` gate now runs 298 cases and every one agrees. One order-only difference is left on plain streams (#290: `abort()` resolves before `writer.closed` rejects).

**Breaking changes.** Check this one before upgrading:

- **R2 `list()` no longer reads 0.2.9 plain-key cursors (#286).** A client that still holds one gets the empty page, so its listing has to restart from the first page.

- **Plain-key R2 cursors are gone (#286).** A string that is
  not a `cello-r2-cursor-v1.` token -- including a plain key the bucket
  holds, which 0.2.9 answered pages with and 0.3.0 still read across a
  rolling upgrade -- now answers the empty page
  `{ objects: [], truncated: false, delimitedPrefixes: [] }`, as workerd
  answers for a cursor it did not issue. Clients still holding 0.2.9
  cursors must restart their listings from the first page. Pinned by the
  `plain_key_cursor_answers_the_empty_page` unit test and the R2 gate
  cases.
- **Same-turn write+cancel and writes during an abort settle like
  workerd's (#283).** A `write()` followed by a readable `cancel()` in
  the same turn on a plain `TransformStream` now resolves the write and
  the pending `ready` while `closed` rejects with the cancel reason, as
  workerd does; Cello used to reject all three. A `write()` issued
  between `abort()` and its settlement on an `IdentityTransformStream`
  or `FixedLengthStream` now follows the abort -- settling after it with
  the closed-stream `TypeError`, with `closed` rejecting last -- instead
  of rejecting at once with the abort reason. An `abort()` with a parked
  write and no reader also unparks the write with the abort reason
  instead of hanging. Pinned by the `transform-same-turn-cancel` and
  `identity-fixed-write-during-abort` workerd-diff cases.

## v0.3.0

0.3.0 is a minor version bump because of the breaking changes listed below. Cello now answers like workerd 1.20261121.1 across the rest of the sweep: nested `blockConcurrencyWhile` ordering and failure propagation, the round-2 stream pipe/cancel/abort races, Workflow instance shapes and errors, binding option validation, and the Low-severity tail (`reportError`'s message, the `process` identity, the `Buffer` shape, the iterator helpers V8 still gates behind flags, and `storage.put()` of a `URL` or `URLSearchParams`). This release closes every open workerd-1.20261121.1 differential issue found since 0.2.9 except the two edge races tracked in #283 (a same-turn write+cancel on a plain `TransformStream`, and a write landing between `abort()` and its settlement on identity/fixed streams). Durability gets two fixes for loop parks that starved cells of uploads (#200, #243), compression output now matches workerd byte for byte through the zlib-rs backend, and R2 cursors become opaque versioned tokens. The `scripts/workerd-diff` gate now runs 297 cases and every one agrees.

Configuration changes: Durable Object SQL boolean binds are stored as TEXT from compatibility date 2026-11-24 (with the `sql_boolean_text` / `no_sql_boolean_text` flags), and R2 cursors are opaque `cello-r2-cursor-v1.` tokens, with 0.2.9 plain-key cursors accepted only through 0.3.0. There are no bucket-format changes. The moving container tag is now `0.3`; the `0.2` tag stays at 0.2.9, so deployments following the `0.2` tag must opt in to upgrade.

**Breaking changes.** Check each one before upgrading:

- **Durable Object SQL booleans are stored as TEXT from compatibility date 2026-11-24 (#154).** A deployment at that date or later writes `true`/`false` binds as TEXT, as workerd does; an older date, or none, keeps INTEGER. The flags `sql_boolean_text` and `no_sql_boolean_text` force either type. Bumping the date over an existing column mixes the two types, so pin `no_sql_boolean_text` or rewrite the column first, as the entry below describes.
- **R2 cursors are opaque tokens (#158, #164, #187).** Every cursor Cello answers is a versioned `cello-r2-cursor-v1.` token, and a string outside that format that names no object answers the empty page. Plain-key cursors from 0.2.9 and earlier are still read as cursors through 0.3.0; the plain-key path is removed in 0.3.1.
- **A throw, the nesting limit or the 30 s limit in `blockConcurrencyWhile` breaks the event with a 500 instead of a catchable rejection (#267).** A `catch` around the block no longer runs; the stub call rejects with the value the block threw, the object resets, and a stub that observed the abort stays broken while a fresh stub works.
- **`storage.rollback()` is removed; stub `name`/`id` are read-only; `ctx.props` is `{}` (#251).** A stub is a `DurableObject` over `Fetcher` whose `fetch`/`connect` have arity 0, and `ctx.storage` reports only `kv` and `sql`.
- **`pipeTo` settles differently on races (#272).** Cancelling the readable while a pipe feeds the writable now fulfills the pipe once the destination's writes drain, and `controller.error()` on an otherwise idle pipe fulfills the same way, as workerd does.
- **Workflow `status()` answers `{status, error, output}` in every state, error texts lose the `WORKFLOW_ERROR` prefix, and `sendEvent` to a terminal instance is accepted and dropped (#275).** `deleteBatch()` reports a malformed id as a per-item `10400` error instead of refusing the whole batch.
- **Binding options are type-checked (#187).** An options argument of the wrong type now throws workerd's `parameter N is not of type 'XOptions'` message, so a typo no longer reads as "no options"; unknown response types and no-overload `storage.put` argument lists are refused with workerd's messages.
- **`storage.put(entries)` takes a plain object and `storage.list()` / `kv.list()` convert `ListOptions` as workerd's JSG does (#239).** A `Map`, `Set` or `Date` writes nothing, an array falls to the single-pair form, `limit` is an `int` with the int32 range check, and `start` with `startAfter` is refused.
- **R2 `list()` validates `limit` and answers the empty page for an invalid cursor (#164).** A `limit` outside 1..1000 (other than the `-1` default-page sentinel) fails with `(10022)`, and a made-up cursor string answers `{ objects: [], truncated: false, delimitedPrefixes: [] }` instead of restarting the listing.
- **`storage.put()` refuses a `URL` or `URLSearchParams` with `DataCloneError` (#233).**
- **`DurableObjectState` publishes only workerd's members (#256).** The block path helpers, the readiness wait and the hibernatable socket lookup are private now and can no longer be called by guest code.
- **`state.abort()` reasons read as workerd's (#284).** A stub caller sees the whole reason stringified (`Error: msg` for an `Error`) or `Application called abort() to reset Durable Object.` when none is given, and other events suspended on the aborted object are failed with that value instead of hanging.

- **An event suspended across another event's block failure is refused
  instead of hanging (#284).** A dispatched event that arms a sleep and is
  still suspended when a second event's `blockConcurrencyWhile` body throws
  or calls `state.abort()` hung forever: the reset resolved its held wait,
  but the termination discarded the continuation before any checkpoint
  could run it, and no op of its own ever completes afterward. The host now
  fails every other begun drive of the aborted cell with the abort's value
  -- what the block threw, or the reason passed to `state.abort()` -- the
  way workerd answers them. `state.abort()`'s reason now reads as
  workerd's does: the whole reason stringified (`Error: msg` for an
  `Error`), or `Application called abort() to reset Durable Object.` when
  none is given, where Cello answered the bare message and `undefined`.
  The differential gate gained four cases (`do/nested-hold-crossfail` and
  `do/nested-hold-crossabort` with a string, no and an `Error` reason, each
  with a sequential leg proving the gate is not stuck shut) that fail on
  v0.2.9, and every case agrees.
- **Several timers held past their deadlines release innermost scope first,
  the way workerd releases them (#282).** Cello fired every held timer in
  global deadline order; on workerd each scope drains before the one around
  it, deadline order only within a scope, with scopeless handler timers
  last. A section now releases only after the timers it held have fired,
  and the root section is recorded synchronously at block entry and stays
  open in the map, so a completion that lands in the microtasks before the
  gate ticket arrives still sees it open. A held timer whose callback
  throws no longer wedges the section: the throw stays an unhandled
  rejection while the release bookkeeping runs regardless. Resetting after
  a failure force-resolves the open sections' `settled` (carrying the
  failure) and `release` promises, so waits held on them are released and
  fail fast instead of pending forever, and a block refused at acquisition
  forgets its synchronously opened root. The differential gate gained two
  cases (`do/nested-hold-order`, with scope, depth-2 and interval shapes,
  and `do/nested-hold-throwstuck`) that fail on v0.2.9, and every case
  agrees.
- **Sibling nested `blockConcurrencyWhile` sections run one at a time, in
  schedule order, the way workerd runs them (#278).** Two nested sections
  the same body starts used to run concurrently; on workerd the second
  waits until the first has fully settled, body and descendants alike.
  Cello now parents every nested section under the section whose body
  scheduled it -- a section scheduled from inside a sibling's body is that
  sibling's child, not a sibling -- and each child starts only after the
  sibling ahead of it has fully settled. A body that failed resets the
  object, so the sibling behind it never runs and carries that failure
  instead; a sibling awaiting another breaks the event through the running
  sibling's limit rather than wedging, exactly as workerd's 30-second limit
  does. The #268 hold follows the same tree: a section's own timers and
  subrequests wait only for the sections nested inside it, so the first
  sibling's timer fires while the second still waits. The differential gate
  gained eight cases (`do/nested-siblings`,
  `do/nested-siblings-await`, `do/nested-siblings-await-second`,
  `do/nested-siblings-child`, `do/nested-siblings-inner-timer`,
  `do/nested-siblings-inner-fetch`, `do/nested-siblings-storage`,
  `do/nested-siblings-fail`) that fail on v0.2.9 and every case
  agrees.
- **Transform pipe-cancel and internal-stream writes match Workerd in the
  round-2 shapes (#272, #276, #280).** A `pipeTo` whose source is done and
  whose destination `close()` fails rejects with the close error instead of
  hanging on the closed promise, and never cancels the source with it. An
  invalid chunk written to a closed, closing, or aborted compression,
  identity, or fixed stream reports the state error instead of the chunk
  `TypeError`. A readable cancel landing on parked plain-transform writes
  still rejects them with the readable-side `TypeError`, but `writer.ready`
  stays fulfilled while `closed` keeps the cancel reason. Once `close()` was
  called on an internal (compression/identity/fixed) stream, every later
  write reports the closed stream -- dispatched or still queued -- while
  plain streams keep `This ReadableStream is closed.` in both positions. A
  `FixedLengthStream` overflow resolves the write that trips it and errors
  the readable; a further write keeps the overflow error, the `close` and
  any write after it report the closed stream, and `closed` rejects with
  the overflow error. `IdentityTransformStream` takes a string chunk
  (UTF-8) and treats `undefined` as an empty chunk, and `abort()` on an
  identity or fixed stream ends the writable in the closed shape: the abort
  resolves, `ready` fulfills, `closed` rejects with the abort reason, and
  later writes and closes report the closed stream. The differential gate
  gained seven cases (`pipe-close-error-no-cancel`,
  `byte-transform-invalid-on-dead`, `transform-parked-cancel-ready`,
  `internal-stream-write-while-closing`, `fixed-length-overflow-write-close`,
  `identity-string-chunks`, `identity-fixed-abort-shape`), all failing
  on v0.2.9 and agreeing after.
- **An invalid chunk rejects only its own write on internal byte streams, as
  Workerd does (#280).** The accept-time validation from #276 now also covers
  `IdentityTransformStream` and `FixedLengthStream`: a non-`BufferSource`
  chunk rejects only that write instead of erroring the readable, a later
  valid write still runs, and the invalid write does not count toward a
  `FixedLengthStream`'s expected length. The differential gate gained
  `identity-invalid-chunk` and `fixed-length-invalid-chunk`, each in both
  read/write orderings, all failing on v0.2.9.
- **An invalid chunk rejects only its own write on compression streams, as
  Workerd does (#276).** Writing a chunk that is neither a `BufferSource`, a
  string nor `undefined` used to park the write until a read pulled it through
  the transform, which errored the readable and closed the writable with the
  chunk error. The chunk is now validated when the write is accepted, so only
  that write rejects with the `TypeError` while the stream stays usable: a
  valid write after it still runs and the close resolves. The differential
  gate gained `compression-invalid-chunk` and `decompression-invalid-chunk`,
  each in both read/write orderings, all failing on v0.2.9.
- **An open nested `blockConcurrencyWhile` section holds the enclosing
  body's timers and subrequests the way workerd holds them (#268).** While
  a nested section is open, a timer the enclosing body scheduled -- before
  or after the section opened, at the handler level, or past the body's
  return through the drain -- fires only after the section drains, and a
  subrequest or stub call the body started completes only then too. Microtasks
  and storage complete freely, and the section owner's own timers run, so a
  nested body awaiting its own timer never waits for itself. Each nested
  section is parented under the section whose body scheduled it, so the hold
  waits only for the sections nested inside the scheduler's own section --
  never the section itself, and never a sibling or nephew -- and the frame
  record rides the body's continuations so a schedule after an `await` still
  (`do/nested-hold-timers`, `do/nested-hold-fetch` and
  `do/nested-hold-prearmed-after-fail`) that fail on v0.2.9 and
  every case agrees.
- **A throw, the 64-level limit or the 30 s limit in
  `blockConcurrencyWhile` breaks the event the way workerd breaks it
  (#267).** A body that throws or rejects -- top-level or nested -- used to
  hand the caller a catchable rejection while the event carried on; on
  workerd every one of those, the nesting limit and the 30 s limit break the
  event (500 `Internal Server Error`), reset the object and hand the stub
  caller the value the block threw, exactly as an uncaught handler
  exception crosses. Cello now terminates the executing cell instead of
  letting a `catch` around the block run, so the stub call rejects with the
  block's error carrying its name and message. A stub that observed an
  aborted object stays broken for later calls, while a fresh stub to the
  reset object works, as on workerd. The event's answer now waits for the
  critical sections it opened, so a block that fails after the handler
  returned still fails the event. The deferred start of a nested block also
  gives its reserved depth back when the turn is cancelled instead of
  leaving it elevated. The differential gate gained three cases
  (`do/block-fail-top`, `do/block-fail-nested`, `do/block-fail-limit`) that
  fail on v0.2.9 and every case agrees, and the block-limit
  conformance test now asserts the 500 and the reset behind its
  `CELLO_TEST_BLOCK_LIMIT_MS` seam. A block failure over an open
  transaction rolls the savepoint back host-side, so the uncommitted writes
  stay invisible and the next transaction starts clean. RPC stub callers
  observe the abort the way fetch callers do: the first call rejects with
  the value the block threw, class intact and with no `remote` marker, the
  same stub stays broken while a fresh stub works, including a caller in
  another cell. Repeats on a broken stub replay the same class and message
  with no marker, for Error and non-Error throws alike. The gate gained
  `do/block-fail-rpc` and `do/block-fail-open-tx` plus a TypeError repeat
  pair, all failing on v0.2.9 and agreeing after.
- **`close()` racing `writer.abort()` settles as Workerd does, and an empty
  `DecompressionStream` close rejects, on compression streams (#270).** With
  no readable cancel involved, an `abort()` that lands while a `close()` is
  queued or its flush is already in flight now wins -- even when that flush
  fails, where Cello used to reject the abort with the flush error: the
  close and `writer.closed` reject with the abort reason, the abort
  fulfills, and the readable errors with it too, where Cello used to
  resolve the close (and, once the flush was running, the pending read with
  the flushed bytes). A pending read keeps the flush failure while the
  abort wins. The writable ends in the closed shape, so a `close()` or
  `write()` that follows
  an `abort()` reports the closed stream instead of the abort reason, and a
  second `close()` after a raced one does too. Closing a
  `DecompressionStream` whose member never completed -- empty or truncated
  -- rejects `close()` and `closed` with `Called close() on a decompression
  stream with incomplete data` however the close lines up with a readable
  `cancel()`, where Cello used to resolve a close that followed the cancel;
  a complete member still closes cleanly. A readable cancel ends the native
  compressor once nothing it accepted is still outstanding -- right away
  when the cancel finds the writable idle, otherwise when the last accepted
  write settles -- so a cancel on its own frees the slot with no close, no
  abort, and no wait for the collector; the outcome is stashed and a close
  that follows replays the member's true end. The differential gate gained
  six cases -- the close/abort orderings over gzip, deflate and
  deflate-raw, the empty-decompression close variants, three cancel-only
  slot-release loops (plain cancel, `Response`-body cancel, failed
  `pipeTo`), and the abort racing a failing flush -- that fail before this
  change, and every case agrees.
- **`pipeTo` onto a closed destination and `cancel()` on a locked
  `ReadableStream` report Workerd's messages (#269).** A destination a
  previous pipe already closed is refused up front with `This destination
  writable stream is closed.` instead of failing the first write, and
  cancelling a locked stream reports `This ReadableStream is currently
  locked to a reader.`, as `pipeTo` and `pipeThrough` already do. The
  differential gate gained two cases -- taken or closed destinations, and
  `pipeThrough` onto taken sides -- pinning that every shape settles with
  Workerd's outcome instead of hanging, and every case agrees.
- **Workflow instance errors answer workerd's text, and `get` with a
  malformed id reports `not_found` (#275).** `get()` with a malformed id
  was refused as invalid; workerd answers `instance.not_found` for a
  malformed id exactly as for a missing one, so Cello does the same.
  Every other covered error now matches workerd 1.20261121.1 verbatim --
  `WorkflowError: (instance.already_exists)`, `(instance.cannot_resume)`
  and `(instance.cannot_terminate)` with their sentences, the `batchCreate`
  limit texts, and the `(body)` `batchDeleteInstances` texts -- with no
  `WORKFLOW_ERROR` prefix where workerd has none, and the gate compares
  the messages, not just the verdicts. Cello stays strict where workerd
  is merely lax: a malformed `sendEvent`, a non-object `createBatch`
  item, and unknown `restart()` options are still refused, as documented
  under Workflows. The `binding` gate case gained the non-array and
  over-limit `deleteBatch` refusals.
- **`status()` answers Workerd's shape in every Workflow state, and
  `sendEvent` to a terminal instance is accepted and dropped (#275).**
  `status()` carried an extra `rollback: null` member and omitted `error`
  and `output` when absent; workerd 1.20261121.1 answers exactly
  `{status, error, output}` in every state, with `error` present but
  `undefined` until the instance fails (then `{name, message}`) and
  `output` `null` until `run()` returns. `sendEvent()` to a `complete`,
  `errored` or `terminated` instance was refused; workerd acknowledges the
  event and drops it, leaving the status untouched, so Cello commits no
  ledger write and arms no wake for it. `deleteBatch()` refused the whole
  batch on a malformed id; workerd reports it as a per-item `10400`
  `workflows.api.error.instance.not_found` error, echoed back like any
  other absent id with duplicates preserved, so Cello does the same. The
  differential gate gained `workflow-status/shape-terminal`, `shape-live`,
  `send-terminal`, `lifecycle-a`, `lifecycle-b` and `binding`,
  and every case agrees.
- **A plain `TransformStream` readable cancel racing a `pipeTo` matches
  Workerd (#272).** Cancelling the readable while a pipe is feeding the
  writable used to reject the feeder pipe with the cancel reason. Now the
  pipe fulfills once the destination's writes have drained -- the source
  is still cancelled with the reason -- as Workerd does, and a
  `controller.error()` on an otherwise idle pipe fulfills the same way
  instead of rejecting with the destination's error. A write the cancel
  lands on still rejects, but with Workerd's `TypeError` naming the
  readable side (`The readable side of this TransformStream is no longer
  readable.`) rather than the cancel reason, while `writer.closed` and
  later operations keep reporting that reason. A write whose transform
  was already running still completes, as does one queued behind it. The
  differential gate gained four cases -- the idle pipe, the running
  transform, the completing destination error, and a flush-time cancel
  that already agreed -- and the first three fail on v0.2.9.
- **`writer.close()` across a same-turn readable cancel resolves on a
  compression stream, as Workerd does (#262).** With no `await` between a
  write, `close()` and `reader.cancel()`, both `close()` and `writer.closed`
  rejected with an internal `zlib stream already closed` because the cancel
  released the compressor after the close had already started its flush;
  with `close()` and the cancel and no write they rejected with
  `Cannot enqueue a closed/errored stream`, because the cancel returned
  before recording itself and the flush enqueued into the cancelled
  readable. Both now resolve: a queued or in-flight close ends the
  compressor with its own flush, that flush skips the enqueue and does not
  close the readable a second time, and the cancel's release waits for the
  close to settle. `desiredSize` is 0 and a later write reports the closed
  stream, as on Workerd, for `gzip` and `deflate` in both orderings. Every
  round releases its native stream, pinned by a 300-round probe that keeps
  each wrapper held and still stays under the 128-stream cap. The
  differential gate gained four cases -- the three orderings that failed
  on v0.2.9 plus a cancel-then-close control that already agreed --
  and every case agrees.
- **A module's Workflows are in `ctx.exports` as their workflow bindings
  (#266).** A `WorkflowEntrypoint` class export is its Workflow's binding,
  keyed by the class name, as workerd keys it: `ctx.exports.Slow` is a
  `[object WrappedBinding]` (a `WorkflowImpl` over `WrappedBinding`, with
  `create`, `createBatch`, `deleteBatch` and `get`, no own property, and the
  workflow name in a private slot), a distinct object over the same instance
  store `env.SLOW` reaches, in a Durable Object as in a stateless entrypoint.
  The reserved `__Workflow.<script>` cell alias stays out of the export map.
  `env.<binding>` now reflects workerd's binding shape too. A config that
  names one class for two workflows, or that names `default`, is refused at
  deploy, as workerd refuses it. The differential gate gained
  `workflow-exports` and `workflow-exports-do`,
  and every case agrees.
- **Compression streams deliver output per push and keep an accepted write
  across a cancel, as Workerd does (#257).** A `CompressionStream` now
  enqueues whatever the encoder emitted for each write instead of holding
  output until 32 KiB or `close()`: gzip delivers its 10-byte header on the
  first write, `deflate` its 2-byte zlib header, and `deflate-raw`/`brotli`
  nothing before close, so chunk boundaries match Workerd's. The
  concatenation is unchanged byte for byte, and a 16 MiB body compresses in
  the same time as before (median 246–248 ms before and 246–247 ms after
  over 256 × 64 KiB writes, 42–43 ms either way over 16384 × 1 KiB writes;
  two runs each, after a warm-up). A readable `cancel()` no
  longer refuses a write the writable had already accepted: with no `await`
  between the write, the `cancel()` and an `abort()`, the transform still
  runs, so a valid member resolves with `writer.closed` reporting the abort
  reason and an invalid one fails with `Decompression failed.` — Workerd's
  shape in both cases, where Cello used to fail every such write with the
  cancel error.
- **`blockConcurrencyWhile` refuses and schedules the way workerd does
  (#261).** A non-function argument is now refused as WebIDL refuses it:
  the member answers a rejected promise carrying
  `Failed to execute 'blockConcurrencyWhile' on 'DurableObjectState': parameter 1 is not of type 'function'.`
  instead of throwing at the call, so the caller keeps running and a real
  block after a refusal still starts. A nested block's callback runs on a
  later turn, as workerd's does: after the calling body's microtasks and
  after the enclosing block's promise has settled and run its reactions,
  never inside the call that made it. The promise the member answers
  settles when the block's body settles, as workerd's does, and the
  section stays open past it: nested blocks still drain, and the outer
  hold still covers each of them, before the gate releases. Everything else
  about the block is unchanged -- one section per event, the depth limit,
  the drain, the failure reset and the 30-second limit. That limit now has
  a conformance test, which shortens it through a `CELLO_TEST_WAIT=1` seam
  instead of waiting 30 s. The differential gate gained three cases
  (`do/block-refusals`, `do/nested-block-order`, `do/nested-block-drain`)
  that fail on v0.2.9 and every case agrees.
- **A Durable Object's `ctx.exports` lists every module export (#259).** It
  answered only `default`, because the class registries it was built from
  hold just entrypoints; a class that inherits no entrypoint base (workerd's
  `missingSuperclass` case) never reached it. Every export now appears as an
  own, enumerable, writable handle whose `typeof` is `"function"`, matching
  workerd's loopback handles: a Durable Object class is a callable loopback
  namespace (`get`, `getByName`, `idFromName`, `idFromString`, `newUniqueId`,
  `jurisdiction`, and calling it specializes the class for a facet), a class
  with no namespace is a loopback class handle, and a plain handler is a
  loopback service stub whose `fetch` reaches that entrypoint. Each kind keeps
  workerd's two prototype levels -- one holding only an own non-enumerable
  `constructor` and the tag, over the level carrying the members, which for a
  namespace is `DurableObjectNamespace.prototype` itself (the same function
  objects `env.NS` answers with) and for a service stub is a `Fetcher`-tagged
  `ServiceStub.prototype` holding `fetch` and `connect` -- so the tags
  (`[object LoopbackDurableObjectNamespace]`, `[object LoopbackDurableObjectClass]`,
  `[object LoopbackServiceStub]`, `[object DurableObjectClass]`), the
  `constructor` names and the specialized result all read as workerd's. The
  refusals are workerd's too: a detached namespace method throws the full
  `Illegal invocation: ...` error, and a handle called with no argument or a
  non-object one reports `Failed to execute '(called as function)' on
  '<interface>': parameter 1 is not of type 'Options'.`, with the `props`
  field's own message. A handle carries no own `name`, `length` or
  `prototype`. `jurisdiction()` answers a fresh `[object
  DurableObjectNamespace]` object on every call -- never the handle, never
  the binding -- over the same instance store, on the handle and the binding
  paths alike. `new` on a handle specializes exactly as calling it does
  (bad arguments are refused through the construct path), while a specialized
  class refuses `new`, as workerd's does. `idFromString` on another class's
  id carries workerd's sentence, trailing period included, on both paths.
  `ctx.exports` also no longer exposes the runtime's own classes or the
  script-scoped workflow alias (`__Workflow.<script>`), which the workflow
  cell registered in the same class registry. The differential gate gained
  `do/exports-surface` and `do-workflow/exports-surface`,
  and every case agrees.
- **A compression stream settles a cancel racing an abort the way Workerd
  does (#252).** A `DecompressionStream`/`CompressionStream` with a write in
  flight, a pending `read()` and a synchronous `reader.cancel()` followed by
  `writer.abort()` now answers what Workerd answers: `abort()` resolves,
  `writer.closed` rejects with the **abort** reason, and the pending read
  rejects with an `Error` carrying the cancel reason. The readable cancel no
  longer errors the writable side: the write in flight still completes, a
  later write reports the closed stream, and the writable ends in Workerd's
  closed shape (`desiredSize` 0, still locked) instead of the errored one.
  A read on these internal streams settles after the isolate's microtask
  drain, so a same-turn cancel wins over the chunk the write just produced.
  The `compression-cancel-then-abort` gate case now pins the reasons and the
  pending-read outcome, not just their presence.
- **`DurableObjectState` publishes only workerd's members (#256).** The block
  path (`#blockConcurrencyWhile`, `#runConcurrencyBlock`,
  `#resetAfterConcurrencyFailure`), the readiness wait (`#ready`) and the
  hibernatable socket lookup (`#socket`) are private methods now, reached from
  the runtime through a static block, so guest code can no longer call them
  and `Object.getOwnPropertyNames(Object.getPrototypeOf(ctx))` answers
  workerd's list. The state's prototype members are enumerable as workerd's
  are. `blockConcurrencyWhile` keeps its semantics: nesting, the 30-second
  limit, drain of nested blocks before release, the failure reset, and the
  hibernatable WebSocket dispatch are unchanged. The differential gate gained
  a case that fails on v0.2.9 and every case agrees.
- **A Durable Object's storage, state, SQL, id, namespace and stub surfaces
  keep their internals private and match workerd (#251).**
  `ctx.storage` reports `kv` and `sql` as its only own, enumerable
  properties, `ctx.storage.sql` reports none, and every Cello-internal field
  is a non-enumerable property, so `Object.keys()`, `JSON.stringify()` and a
  spread see what they see on workerd. An id's `name`/`jurisdiction` and a
  stub's `name`/`id` are own, enumerable and read-only, and a stub is a
  `DurableObject` over `Fetcher` whose `fetch`/`connect` have arity 0: a
  detached `fetch` throws workerd's `Illegal invocation` message instead of
  reaching the cell, and `connect()` converts its argument as workerd's
  `AnySocketAddress` union and its options as `SocketOptions` do, down to
  each refusal message, before it refuses for want of a transport. The three
  session-bookmark methods exist:
  `getCurrentBookmark()` answers a per-object bookmark whose sequence only a
  call to itself advances and `deleteAll()` resets, and
  `getBookmarkForTime()`/`onNextSessionRestoreBookmark()` refuse with
  workerd's local "does not implement point-in-time recovery" error once
  their argument converts. `SqlStorage` shows `exec()`, `databaseSize` and
  the nested `Cursor`/`Statement` constructors, which refuse `new`; an
  `exec()` cursor is an instance of `sql.Cursor`, carries no own property,
  and no longer answers a `columns` member; its `next()` returns both
  `done` and `value` even when it is done, and both `one()` refusals end with
  workerd's period. Cello's own `sql.prepare()`,
  `sql.ingest()` and SQL fault hooks exist only with `CELLO_TEST_WAIT=1`,
  like every other test seam, so a shipping node has none.
  `ctx.setHibernatableWebSocketEventTimeout()` exists with workerd's
  conversion and `ctx.getHibernatableWebSocketEventTimeout()` reports the
  value; Cello does not cut a hibernatable event short on it. `ctx.props` is
  `{}` for a class declared without props, as workerd's is, and the unused
  `storage.rollback()` method is gone. The differential gate gained three
  cases and every case agrees.
- **A boolean SQL bind is stored as workerd's TEXT `'true'`/`'false'` from
  compatibility date 2026-11-24 (#154) — Breaking for new compatibility
  dates.** Workerd stores a `true`/`false` bind as TEXT; Cello stored INTEGER
  `1`/`0`. A deployment at date 2026-11-24 or later now writes the same type
  workerd does, so `typeof(flag)` is `'text'`, `flag = 'true'` matches, and a
  boolean `WHERE flag = ?` finds its rows. An older date, or none, keeps
  INTEGER, so existing deployments and their rows are unchanged until they
  move their date. `sql_boolean_text` and `no_sql_boolean_text` force either
  type, and setting both refuses startup. A deployment that bumps its date
  over an existing column mixes the two types: the string `'false'` is truthy
  while an old `0` is not, and integer and text predicates each see only their
  own rows. Pin `no_sql_boolean_text`, or rewrite the column with
  `UPDATE t SET flag = CASE flag WHEN 1 THEN 'true' WHEN 0 THEN 'false' ELSE
  flag END` before bumping, then once more after the new version owns the
  cell, because the old version keeps writing INTEGER until the takeover. The
  [Durable Objects](../services/durable-objects.md#boolean-binds) page has the
  details, and `tests/do_sql_boolean_compat.rs` runs the whole migration
  against a real cell.
- **A Durable Object handler failure keeps its shape across nodes (#226).** A
  `stub.fetch()` whose handler throws on another node now rejects with the
  value the handler threw, exactly as a local owner does: an `Error` subclass
  keeps its class, a `DOMException` stays one, a thrown object crosses by
  value, and every object carries workerd's `remote` marker with a
  first-line-only stack. The owner answers the existing
  `x-cells-handler-failure` header with body version `2`, a JSON object
  carrying the kind, name, message and storage-clone bytes of a thrown
  object, bounded to 64 KiB. A new caller still reads an older owner's text
  body (version `1`), and an older caller still sees an error from a new
  owner, so a mixed fleet keeps forwarding. A thrown object whose clone does
  not fit the bound degrades to an `Error` carrying its message.
The last workerd 1.20261121.1 divergences from the Low-severity tail of the
sweep are closed: `reportError`'s message, the `process` identity, the
`Buffer` shape, the iterator helpers V8 still gates behind flags, and
`storage.put()` of a `URL` or `URLSearchParams`. The differential gate gained
five cases and every one agrees. No configuration, bucket-format
or API-shape break.

- **`reportError` describes its value the way workerd does** (#228). The
  `error` event's message is `"Uncaught "` plus V8's own no-side-effects
  describer (`Object::NoSideEffectsToString`, reached through a host op that
  calls `Value::ToDetailString`), so building it runs no guest code at all: no
  `toString`, no getter, and not a single Proxy trap. `Object.create(null)`
  reports `Uncaught [object Object]` instead of throwing `TypeError: Cannot
  convert object to primitive value` out of a non-throwing API; `{a: 1}`
  reports `Uncaught #<Object>`, `[1, 2]` `Uncaught [object Array]`, a `Map`
  `Uncaught #<Map>`, a `Date` `Uncaught [object Date]`, a `URL`
  `Uncaught [object URL]`, and a function its source text. An own or inherited
  `toString` is read as a *data* property and never called, an accessor
  `toString` is treated as absent, an `Error` with an overridden `toString`
  still reports `Error: m`, a string `Symbol.toStringTag` decides the
  `[object <tag>]` text and is capped at 1000 characters plus `<...>`, and a
  `Proxy` — including a revoked one, or a proxy of a function, array or
  `Date` — is described by V8 with its traps never entered. The event's `error`
  member is the reported value itself whatever its type (it was the value only
  for an `Error`), as on workerd.
- **`process.version`, `process.versions` and `process.cwd()` match workerd**
  (#210). The reported Node line is `v22.23.4`, `versions` carries workerd's
  28 keys in its order (only `node` has a value; the rest are `""`), and
  `cwd()` is `/bundle`, the read-only projection of the deployed modules, so
  a relative `node:fs` path now lands on the worker's own files. A library
  that gates a feature on `process.versions.undici` sees the same answer it
  sees on workerd. `node:path`'s `resolve` keeps resolving a relative path
  against `/`, which is what workerd does despite its `cwd()`.
- **`Buffer` has workerd's shape** (#211). `Buffer.poolSize` is `0`, read-only
  and non-configurable, so `Buffer.from` and `allocUnsafe` never allocate out
  of a pool; `Buffer.length` is `3`; `Buffer.prototype.inspect` exists with
  Node's 50-byte hex dump and `... N more byte(s)` suffix (a non-Buffer
  receiver produces Node's own odd output instead of throwing); and
  `offset`/`parent` are enumerable, non-configurable accessors, which
  serialization libraries read.
- **The iterator helpers workerd ships exist** (#212). V8 15.2, the engine
  this build links, still gates the shipping implementations of
  `Iterator.prototype.includes`, `Iterator.prototype.join` and joint
  iteration (`Iterator.zip`/`Iterator.zipKeyed`) behind
  `--js-iterator-includes`, `--js-iterator-join` and
  `--js-joint-iteration`, so Cello sets them at startup, as workerd's V8 has
  them on. `Iterator.from`/`map`/`take`/`drop` already shipped without a flag.
  `ReadableStreamBYOBRequest.atLeast` and the `TextEncoderStream`/
  `TextDecoderStream` prototype tags already agreed and are now pinned by the
  gate.
- **`storage.put()` refuses a `URL` and a `URLSearchParams`** (#233). Both
  carry their state in private slots, so the plain storage codec stored `{}`
  where workerd throws `DataCloneError` naming the interface. The brand-only
  host predicate that drives the serializer now covers both, so a forged
  prototype still stores as plain data and a genuine instance never does; both
  the single-key serializer and the batch/queue/attachment encoder throw the
  `DOMException` class captured at bootstrap, so a Worker that replaces
  `globalThis.DOMException` neither gets a call inside either path nor changes
  the class its caller sees.
- **A bucket-posture node no longer parks its durability loop with a write
  waiting (#200).** The bundle loop waited before it looked at the dirty set,
  so an iteration that only re-evaluated its posture — the durability
  registration landing, the fleet's `BUCKET_BUNDLES_FORMAT` gate opening, a
  lease epoch arming — consumed the one wake that change delivered and then
  parked with a cell already dirty. `sync_loop` suppresses per-cell uploads
  while bundling is armed, so that ticket had no retry path at all: zero
  PUTs, then `ltx durability timed out for <cell> epoch <n>` after the whole
  `CELLO_LTX_DURABILITY_TIMEOUT_SECS` budget on a healthy store. A write in
  that window failed and its cell reset; every later write woke the loop
  again, which is why it looked sporadic. The loop now spends a wake on the
  round it enables — it parks only after an iteration that could not round,
  while a round that cannot progress still re-parks instead of spinning. A
  loaded `--lib` run reached the old park at about one in three attempts; 24
  loaded runs after the fix reached it zero times.
- **A bundle round that cannot capture a cell flushes the rest, then hands it
  back to the per-cell path (#243).** A capture that refuses (`db.sync()`,
  `pos()` or a staged-row read) left that cell uncredited while bundling stayed
  armed, and `sync_loop` uploads nothing per cell while bundling is armed, so
  its durability ticket waited out the whole
  `CELLO_LTX_DURABILITY_TIMEOUT_SECS` budget with zero PUTs until another write
  arrived. The round now flushes and credits what it did capture first, and only
  then drops bundling so the scan's worker retries the failed cell per cell with
  backoff — dropping it earlier would clear the epoch and `put_bundle` refuses a
  bucket flush without one, discarding the healthy cells' rows. The failed
  cell's rows never enter the bundle (its capture stages them aside), so no row
  is uploaded twice. A closed replica is not a failure: that cell has no credit
  path at all.

Three binding divergences the 0.2.9 sweep filed are fixed, and the
differential gate gained three cases, every one agreeing with
workerd 1.20261121.1.

- **`D1Result.meta` carries `timings`** (#158). Every result answers
  `timings: { sql_duration_ms }`, the same measurement as `duration`, so a
  Worker instrumenting statement time no longer reads `undefined`.
  `changes` is now the number of rows the statement changed -- the delta of
  SQLite's `total_changes` -- instead of the connection's
  `sqlite3_changes()`, which repeated the last writing statement's count for
  a statement that changed nothing; a `CREATE TABLE` now reports `changes:
  0`, as workerd does. `rows_read`/`rows_written` stay Cello's own counters.
  Workerd reads them from libSQL's btree layer, so it also charges a write
  for the rows it reads and a DDL statement for the pages it touches (a
  `CREATE TABLE` reports `1` and `2`), which stock SQLite cannot reproduce;
  where the count follows from the result -- a `SELECT`'s rows read, a
  write's rows written -- the two agree. The deviation is documented in
  [Cloudflare compatibility](reference/cloudflare-compat.md#bindings).
- **R2 `list()` validates `limit` and its cursor** (#164). `limit` follows
  R2's `MaxKeys` rule: 1 to 1000 bounds the page, `-1` is R2's "use the
  default page" sentinel and answers 1000 keys, and `0`, any other negative,
  `NaN`, a value above 1000, or a value that converts to one of those
  (including `null`) fails with `list: MaxKeys params must be positive
  integer <= 1000. (10022)`, while a finite value outside the 32-bit range
  fails with `Value out of range. Must be between -2147483648 and
  2147483647 (inclusive).`. Every field is converted as R2 converts it: a
  `prefix`, `cursor`, `startAfter` or `delimiter` that is not a string, or an
  `include` that is not an array, fails with `Incorrect type for the
  '<field>' field on 'ListOptions'`.
- **An invalid R2 cursor answers the empty page** (#164). Every cursor Cello
  answers is now an opaque, versioned base64url token
  (`cello-r2-cursor-v1.…`), and a string outside that format that names no
  object answers `{ objects: [], truncated: false, delimitedPrefixes: [] }`
  instead of restarting the listing from the first page: a restart loops a
  paginating client forever, and R2 answers the empty page. A complete page
  carries `cursor: undefined` as its own member, as workerd's `R2Objects`
  does. `cello r2 list --page` and `--cursor` refuse such a cursor with an
  error rather than printing an empty page. **Rolling upgrades:** 0.2.9 and
  earlier answered a page with the plain key it consumed, so a plain key is
  still read as a cursor through 0.3.0 -- and only while the bucket holds an
  object at that key, so a legitimate 0.2.9 cursor keeps paging while a
  made-up string gets the empty page. The plain-key path is removed in
  0.3.1. The token is unsigned, so a client can mint one, and it is honoured
  as a listing position inside the binding's own bucket and prefix and
  nothing more (no other bucket, no escape from the prefix's directory, no
  wider page bound).
- **Binding option arguments are type-checked** (#187). R2 `get`, `put`,
  `list` and `createMultipartUpload`; KV `put` and `list`; and Durable Object
  storage `get`, `put`, `delete`, `list`, `setAlarm` and `deleteAlarm`
  convert their options dictionary as workerd's JSG does: an absent or `null`
  argument means no options, an object (including an array or a `Date`, which
  carry none of the fields) is the dictionary its properties spell, and any
  other argument throws `Failed to execute '<method>' on '<interface>':
  parameter N is not of type 'XOptions'.` A typo in an options object no
  longer reads as "no options". The entries form of `storage.put` refuses an
  argument list that matches no overload with workerd's own `put() may only be
  called with …` message, KV `get`/`getWithMetadata` refuse a response type
  outside the four names with workerd's `Unknown response type.` message
  instead of falling back to text, and `storage.list(null)` lists where it
  used to fail deserializing the options. `head` and `delete` take no options
  on R2, so a stray argument is still ignored there, as in workerd.
- **A released writer no longer wedges the stream** (#232). `releaseLock()`
  run while the writable's `start` gate is still open cleared the queue but
  left backpressure set, so the next writer's `ready` never resolved. It is
  recomputed after the queue is dropped, so `ready` resolves exactly as on
  workerd; the released writer's queued write still rejects with the
  released `TypeError`. `desiredSize` on a writer that is not released now
  reports the queue formula while the stream is erroring -- `-1` with a
  queued write past the high-water mark -- instead of `null`; only the
  fully errored stream answers `null`.
- **Compression stream edges match workerd** (#230). A string chunk is
  UTF-8 encoded (and `undefined` is an empty chunk) instead of failing the
  byte-stream type check, whose message now names the stream class. A gzip
  member is framed in Rust: the header's optional CRC-16 (FHCRC) is
  verified, the trailer's CRC-32 and ISIZE are checked on the push that
  completes each field, a member whose trailer never arrived reports
  "Called close() on a decompression stream with incomplete data" on
  `close()`, and bytes past the member report "Trailing bytes after end of
  compressed data". An `abort()` racing a compression push no longer
  replaces the push failure with the abort reason: the parked write still
  runs, the failure is the error `closed` reports, and `abort()` resolves.
  `releaseLock()` on a compression writable that has already closed is a
  no-op, as on workerd's internal streams: the stream stays locked and
  `desiredSize` stays 0. The differential gate gained nine cases.
- **The remaining stream leftovers match workerd** (#245).
  `CompressionStream` now writes workerd's bytes: zlib level 7 (its output is
  bit-identical to the encoder workerd embeds), a gzip header with mtime 0,
  XFL 0 and the OS byte 3, and a `deflate` stream whose zlib header is
  `78 9c` even though the body is level 7. flate2 runs on the `zlib-rs`
  backend instead of `miniz_oxide`, whose deflate stream differs, and the
  encoder settings and framing are pinned by a Rust test. A gzip member's
  `FNAME` field behaves as workerd's: a terminated name is a valid member,
  a name whose NUL only appears inside the body fails that push with
  "Decompression failed.", and a name that never terminates waits and
  reports the incomplete-data error on `close()`. A locked stream names its
  interface and holder (`This WritableStream is currently locked to a
  writer.`, `This ReadableStream is currently locked to a reader.`), in
  `pipeTo`/`pipeThrough` too — including workerd's period-less writable
  text in `pipeTo`. `releaseLock()` keeps the dispatched write's size in the
  queue total, so a fresh writer's `desiredSize` and `ready` still see that
  reservation, and `ready` follows backpressure alone: it stays pending
  behind a queued close while the stream is over its high-water mark and
  resolves when the close lands. Bytes past a `deflate` or `deflate-raw`
  stream now report "Trailing bytes after end of compressed data" rather
  than a generic failure. The differential gate gained five cases.
- **The last binding leftovers match workerd (#239).** `storage.put(entries)`
  takes a plain object, as workerd's one-overload signature does: its own
  enumerable string keys are the pairs and an `undefined` value is dropped, so
  a `Map`, a `Set` or a `Date` writes nothing, a class instance writes its
  fields, and an array is not a dictionary -- it falls to the single-pair form,
  where the key is coerced (`put([["a", 1]])` stores nothing and throws
  `put() called with undefined value.`, `put([["r", 1]], options)` stores
  `"r,1"`). A primitive key coerces (`put(5, "five")` stores `"5"`), a symbol
  key throws V8's conversion error, and `put()` with no argument names the
  `string or object` parameter. An array in the batch options slot is a
  dictionary like any other object (`put({a: 1}, [])` writes `a`, as workerd
  reads the array positionally into `PutOptions`). `storage.list()` (and the synchronous
  `kv.list()`) convert their `ListOptions` the way workerd's JSG does: the
  string fields read any value, `reverse` is a boolean coercion, `limit` is an
  `int` with the int32 range check and `List limit must be positive.`, `start`
  with `startAfter` is refused, and an `undefined` field is absent, instead of
  reporting serde's own text. `exec()` trims its input the way
  `String.prototype.trim` does -- NBSP and the byte-order mark included -- so
  neither reaches SQLite or the line an error names; it reports one count per
  input line that carries a statement rather than one per statement, an empty
  or comment-only input is refused before anything runs, and a fresh D1 database
  reports `last_row_id` 0 for its first DDL and keeps reading after a write
  where it reported 0; `size_after` counts only the application's pages, so a
  fresh database is 4096 bytes as in workerd instead of 49152. Binding
  methods report `length` 0 like the native functions they emulate. The
  differential gate gained five cases. One deliberate deviation
  remains: workerd's `exec()` sends each input line as its own query, so a
  statement may not span lines there; Cello still runs the input as one
  statement stream, and counts the lines. An array passed where `ListOptions`
  is expected lists in reverse order on workerd, which reads as uninitialised
  state rather than a rule, and is not reproduced.

## v0.2.9

Cello now answers like workerd 1.20261121.1 across the Fetch API, streams,
Web Crypto, Durable Objects, WebSockets, the KV/R2/D1/Cache bindings and the
global surface. Three differential sweeps filed 68 divergences; this release
fixes every High and Medium one and the cheap Low ones, and the
`scripts/workerd-diff` gate now runs 201 cases that all agree. Web API objects
keep their state in private slots, so `Object.keys`, `JSON.stringify` and
`Object.prototype.toString` see what workerd shows and no host internals.
There are no configuration or bucket-format changes; the development store
gains two nullable columns (backward compatible, see below).

**Breaking changes.** Check each one before upgrading:

- **No run-time code generation (#194).** `eval()`, `new Function()` and
  compiling wasm from bytes throw, exactly as on workerd.
- **WebSocket `binaryType` defaults to `"blob"` (#192)** for a compatibility
  date on or after 2026-03-17.
- **Removed globals and methods** that workerd does not define:
  `DigestStream` (the global alias), `FileReader`, `Temporal`,
  `DurableObjectRoutingError` (#204), KV's `deleteBulk()` and the `Error`
  statics on `DOMException` (#207).
- **A `CryptoKey` can't be cloned** (`DataCloneError`), and non-extractable
  keys can't be exported through `KeyObject` (#197–#199).
- **Stricter Fetch validation.** An incoming request has redirect mode
  `manual` and immutable headers (#161, #169). `Response` validates its
  status, status text and null-body statuses (#163, #165, #167). `new Request`
  refuses a relative URL and a GET/HEAD body (#175, #176).

Every change follows, grouped by the work that produced it.

The missing-API workerd differences are fixed: every `MessageEvent`, the
`Cache`/`CacheStorage` method surface, brotli compression, `FixedLengthStream`
length failures, the `performance` entry/observer API, the global scope's
interface constructors, timer handles, and two error paths now match workerd
(#195, #196, #201-#204, #205, #208, #209, #214, #219, #220). Four globals are
removed because workerd does not define them: `DigestStream` (still at
`crypto.DigestStream`), `FileReader`, `Temporal`, and the internal
`DurableObjectRoutingError`. The differential gate gained nine cases. The
removals are listed again in the breaking-changes section below.

- **`new MessageEvent(...)` works for every init** (#195). Workerd's
  `MessageEvent` is constructible with `data`, `origin`, `lastEventId`,
  `source` and `ports`; Cello threw `TypeError` from the constructor for
  every init and had no `ports`/`source` members. The members are own,
  enumerable, non-writable properties in workerd's order, `ports` is a fresh
  array of `MessagePort`s, `data` defaults to `null`, and the constructor's
  validation messages match (`constructor parameter 1 is not of type
  'string'`, `Incorrect type for the 'ports' field on 'Initializer'`, …).
- **`Cache` and `CacheStorage` expose workerd's whole method surface** (#196).
  `Cache.add`, `Cache.addAll`, `Cache.matchAll`, `Cache.keys`,
  `CacheStorage.delete`, `CacheStorage.match`, `CacheStorage.has` and
  `CacheStorage.keys` were missing. workerd 1.20261121.1 defines them and
  throws `Error: Failed to execute '<method>' on '<interface>': the method is
  not implemented.` synchronously; Cello now does exactly that, and every
  method's `length` is 0 as JSG's are.
- **`CompressionStream`/`DecompressionStream` support `brotli`** (#201). The
  encoder uses quality 5 with a 19-bit window, which reproduces workerd's
  bytes exactly for the probed inputs, and the decoder validates the stream at
  close. An unknown format is rejected at construction with workerd's
  `TypeError: The compression format must be either 'deflate', 'deflate-raw',
  'gzip' or 'brotli'.`; a missing argument gets its
  `constructor parameter 1 is not of type 'string'.` message; a present
  argument is stringified first, so an object with a `toString` or a number
  gets the format message, as on workerd. `flate2` is
  bumped to 1.1.11 (patch) because 1.1.9 reports a truncated gzip stream as a
  checksum error, and only the newer release distinguishes it from corrupt
  input.
- **`FixedLengthStream` reports a length failure on the readable** (#202). An
  overflow write and an underflow close now resolve; the readable errors with
  workerd's `TypeError: Attempt to write too many bytes through a
  FixedLengthStream.` / `TypeError: FixedLengthStream did not see all expected
  bytes before close().` and a later close or write keeps rejecting with the
  stored error.
- **`performance` has workerd's entries, observers and timers** (#203). The
  object is a `Performance` instance with `getEntries`, `getEntriesByName`,
  `getEntriesByType`, `clearMarks`, `clearMeasures`, `clearResourceTimings`,
  `setResourceTimingBufferSize`, `markResourceTiming`, `toJSON`, `timerify`,
  `eventLoopUtilization`, `eventCounts` and `nodeTiming`, and the entry
  classes (`PerformanceEntry`, `PerformanceMark`, `PerformanceMeasure`,
  `PerformanceResourceTiming`, `PerformanceObserverEntryList`) and
  `PerformanceObserver` exist. `mark()` returns a `PerformanceMark`, a
  measure's `start`/`end` resolve mark names, and `JSON.stringify` produces
  workerd's fields. The clock is unchanged: `timeOrigin` is `0` and both
  clocks advance only at an I/O boundary. Mark and measure names are coerced
  with `String()`, only a missing name throws, and `detail: null` is refused
  as workerd does (only `undefined` means absent). `PerformanceObserver`
  exists but never delivers a callback inside a request, matching workerd.
- **The global scope has workerd's interface constructors and values** (#204,
  #205, #209). `reportError`, `origin` (`"null"`),
  `globalThis[Symbol.toStringTag]` (`"ServiceWorkerGlobalScope"`), the
  `Crypto`, `Navigator`, `Performance*`, `FetchEvent`, `ScheduledEvent`,
  `TailEvent`, `TraceEvent`, `PromiseRejectionEvent`, `WorkerGlobalScope`,
  `ServiceWorkerGlobalScope` and `Body` constructors, and
  `URL.createObjectURL`/`revokeObjectURL` (both throwing workerd's
  not-implemented `Error`) are present. `reportError` dispatches the `error`
  event synchronously with workerd's `Uncaught <value>` message. `crypto` is a
  `Crypto` instance and
  `navigator` a `Navigator` instance with `platform` `""` and `sendBeacon`.
  `console` has `context`, no `createTask`, and the `console` tag.
- **Timers behave like workerd's** (#208, #219). `setTimeout`/`setInterval`
  are named functions with workerd's arity, return a `Timeout` object with
  `refresh`/`ref`/`unref`/`hasRef`/`close` and a numeric primitive;
  `close()` returns the handle, and `clearTimeout`/`clearInterval` accept the
  handle or its numeric value. A non-function callback throws
  `TypeError: The "callback" argument must be of type function. Received …`
  synchronously instead of failing later as an unhandled rejection.
- **Error text matches workerd where the type already did** (#214). `atob`,
  `btoa`, an invalid `TextDecoder` label, a fatal decode, a decompression
  stream closed with incomplete data, and the default `AbortError` message
  now use workerd's wording.
- **`structuredClone` refuses a compiled wasm module** (#220). It throws
  `Error: Unable to deserialize cloned data.` as workerd does, instead of
  transferring the module.
- **Web API objects no longer expose host internals, and they report
  workerd's interface shape** (#170, #171, #206, #207). Every reflected
  object -- `Request`, `Response`, `Headers`, `FormData`,
  `AbortController`/`AbortSignal`, `Blob`/`File`, `URL`/`URLSearchParams`,
  `TextEncoder`/`TextDecoder`, every stream and its reader, writer and
  controller, `TransformStream` subclasses, the events, `DOMException`,
  `MessagePort`/`MessageChannel`, `WebSocket`, `CryptoKey`/`SubtleCrypto`,
  the KV/R2/D1 bindings and `Cache` -- keeps its state in a private slot.
  `Object.keys(obj)` is empty, `JSON.stringify(new Response("x"))` is `{}`,
  `JSON.stringify(new FixedLengthStream(3))` is `"{}"`, and spread copies
  nothing; `Object.getOwnPropertyNames()` lists no `_bodyBytes`,
  `__celloHost`, `_entries`, `_expectedLength` or similar field, and no
  `_cancel`, `_finishClose`, `_pump`, `__celloHeaderList` or other host
  helper is on a prototype. Attributes are enumerable prototype accessors as
  workerd's reflection has them, so assigning to a read-only attribute no
  longer changes what the object reports; each interface carries its
  `Symbol.toStringTag` (so `Object.prototype.toString.call(response)` is
  `"[object Response]"`), and `Request`/`Response` share workerd's global
  `Body` prototype level. `DOMException` is now shaped like workerd's: own
  enumerable `code`/`name`/`message`/`stack`, no `Error` statics, tag
  `DOMException`. `Headers.getAll()`, `Request.cf`/`integrity`/`keepalive`/
  `cache`/`fetcher`, `Response.cf`, `WebSocket.readyState`/
  `bufferedAmount`/`url`/`protocol`/`extensions`, and
  `ReadableStreamBYOBRequest.atLeast` now exist as workerd defines them;
  `Headers.getAll()` keeps its Cello signature but reports workerd's
  Set-Cookie-only rule for every other name.
  `R2Bucket` is a real interface whose construction is token-gated, so a
  forged `new R2Bucket(...)` throws instead of minting an object the host
  paths would accept, and `D1Database.query()` refuses with workerd's
  `d1_binding_jsrpc` message. **Breaking:** KV's Cello-only `deleteBulk()` is
  gone (workerd has no such method) and `DOMException.captureStackTrace`, and
  the other `Error` statics, are no longer reachable. The `shape-*` gate
  cases pin the reflected shape of every class above against workerd
  1.20261121.1; the remaining, reflection-only differences (interface
  `prototype` writability, V8's method `length`s and D1 sessions) are listed
  in the compatibility page.
- **A released writer and a failed compression write answer as workerd does**
  (#193, #223) after the stream state moved into private slots: a released
  `WritableStreamDefaultWriter` throws from `desiredSize` in every state and
  installs a fresh rejected `ready`, and a failed compression write closes the
  writable side instead of erroring it (`closesOnError` is a field of the
  private writable state, so the opt-in cannot be lost).
- **The differential gate now pins the reflected shape of every interface**
  (#170, #171, #206, #207). Nine `shape-*` cases compare own properties,
  prototype members and their enumerability, the interface tags, constructor
  names and lengths, `JSON.stringify` output and `Object.prototype.toString`
  between workerd 1.20261121.1 and Cello, for the Fetch types, events, the
  stream family, Web Crypto, the KV/R2/D1 bindings and `WebSocket`. Every case
  agrees -- 201 cases, including the stream-edge cases from #193/#223.
- **A host value can no longer cross RPC as inert data** (#170). The RPC
  projection marks a private-state host -- a signal, `Request`, `Response`,
  `Headers`, `Blob`, `CryptoKey` or a stream -- as a host value, so it takes
  the lift path instead of a structured clone that would have flattened it to
  `{}`. The queue, attachment, workflow and batched-storage paths refuse those
  values with workerd's `DataCloneError` text, and so does `storage.put()` on
  both the single-key and batch paths: the refusal sits in the host
  serializer's own delegate, driven by a module-private, brand-only predicate,
  so it stores nothing and runs no guest code. The predicate reads only
  intrinsics captured at bootstrap, so a Worker that patches
  `WeakMap.prototype.has`/`Reflect.apply` under a pollution prelude still gets
  the refusal (or the success) instead of running its own code from inside the
  serializer. A stream still crosses a caller boundary as a `DataCloneError`,
  exactly as before, and a client that disconnects mid-stream still aborts the
  producer's `request.signal` through the private response state.

Two more `WritableStream` divergences from workerd are fixed, and the
tee-skew conformance test no longer assumes which of a tee's copies the skew
budget ends. A third change is breaking: a Worker can no longer generate code
at run time (#194), described below. The differential gate gained six cases
from those fixes and fourteen Request/body cases from the changes below,
plus 25 binding cases, six Web Crypto cases, 23 Durable Object and
WebSocket cases, 66 Fetch API cases and nine missing-API cases (all below);
with the shape and stream-edge cases above, the gate runs 201. No configuration or
bucket-format changes; the development store gains two nullable
columns, which is backward compatible (see below). The `eval`,
`Function` and wasm runtime-compilation changes are listed after the stream
fixes because they break bundles that relied on them.

- **A released `WritableStreamDefaultWriter` matches workerd** (#193). A
  released writer's `desiredSize` kept reporting the stream's size, and
  `null` once the stream had errored; workerd throws
  `TypeError: This WritableStream writer has been released.` in every
  state, and so does cello now. `releaseLock()` also left `writer.ready`
  carrying the stream's error, where workerd installs a freshly rejected
  ready: a read after the release is always the released error, while a
  handler attached before the release keeps the old settlement (still
  resolved, or still the stream's error). `writer.closed` keeps its own
  settlement once it has one, and still rejects with the released error
  while pending. `write()`, `close()` and `abort()` keep rejecting with the
  released error. The gate gained the `writer-released` case; both compared
  against workerd 1.20261121.1.
- **A compression stream's writable side closes after a failed write**
  (#223). `DecompressionStream` and `CompressionStream` are internal
  streams in workerd, and a failed push closes their writable side instead
  of erroring it: a later `close()` or `write()` rejects with `TypeError:
  This WritableStream has been closed.` instead of the stored
  `Decompression failed.`, `desiredSize` is `0` and `abort()` resolves,
  while `writer.closed` rejects with the failure and `writer.ready`
  resolves. A plain `TransformStream` whose transform throws still errors
  both sides, as before. The gate gained the
  `decompression-close-after-error` case.
- **A `WritableStream` refuses each state with workerd's own message**
  (#132). A second `writer.close()` on a closed stream reported the shared
  `TypeError: Stream already closed/errored` from the same early path as an
  errored stream; workerd answers `TypeError: This WritableStream has been
  closed.`. A `close()` while a close is already in flight now rejects with
  `TypeError: Cannot close a writer that is already being closed` instead of
  `Stream already closing`, and `writer.write()` no longer shares one
  `Cannot write to a closing/closed stream` for two states: it reports
  `TypeError: This WritableStream has been closed.` on a closed stream and
  workerd's `TypeError: This ReadableStream is closed.` while a close is in
  flight. `close()` and `write()` on an errored or erroring stream keep
  rejecting with the stored error, which #129 fixed and workerd agrees with.
  The gate gained the `writable-close-states` and `writable-write-states`
  cases; both compared against workerd 1.20261121.1.
- **`writer.abort()` on an errored stream resolves, and every call gets its
  own promise** (#133). The chunk header recorded an "abort() on an errored
  stream rejects with the stored error" deviation as workerd's behaviour, but
  workerd resolves it — the error already reached `writer.closed` and every
  other consumer, so aborting changes nothing. Repeated `abort()` also
  returned the request's own promise, while workerd hands each call a fresh
  promise (all of them settling alike, and the sink's `abort` still running
  at most once). Aborting while the stream is still erroring keeps rejecting
  with the stored error and still skips the sink abort, as measured. The
  header now states the measured behaviour instead of the old claim, and the
  gate gained the `writable-abort-states` case.
- **The tee-skew conformance test pins what survives, not which copy loses**
  (#134). The test uploaded 40 MiB through a request-body tee whose forwarded
  copy fed a subrequest, left the local copy unread, and asserted the local
  copy was the one the 32 MiB skew budget ends. The budget fails a copy whose
  consumer has taken no byte yet and cannot tell the forwarded copy from the
  local one before its first byte, so under load the forwarded `fetch()`
  sometimes rejected with the skew error; the fixture then returned before
  reading the rest of the request body and the half-duplex test client failed
  its upload with `Broken pipe` (5 of 10 runs under CPU load). The fixture now
  reports each copy's outcome and always reads the local copy to the end, the
  client reads the response while it uploads, and the test asserts the
  scheduling-independent contract: the handler answers, at least one copy
  reports the skew cap, and every copy that reports success carries the whole
  40 MiB.
- **A `fetch()` body read in `ctx.waitUntil()` is bounded by the background
  budget** (#141). Since #139 removed the total fetch deadline, a read that
  only `waitUntil` work drove was bounded only by
  `CELLO_HTTP_STREAM_IDLE_S`, which every received chunk refreshes: a
  1-byte drip kept the read running past `CELLO_BACKGROUND_BUDGET_S` and
  pinned the event, its isolate and the upstream socket until the idle
  deadline. The driver's abort pass did not end it, because it adopts the
  operations that own the `IoContext`. A read issued from post-response
  `waitUntil` work now carries the event's absolute background deadline on
  its HTTP stream source; at that deadline the HTTP stream registry cancels
  the upstream request and the read rejects with an `Error` naming the knob.
  A response body the client is still reading keeps its client-bound
  behaviour, and the `CELLO_BACKGROUND_BUDGET_S` wording now states what is
  enforced.

**Breaking:** a Worker can no longer generate code at run time (#194).
`eval()`, `new Function()` and `Function(...)` throw `EvalError: Code
generation from strings disallowed for this context`, and compiling wasm from
JavaScript bytes — `new WebAssembly.Module(bytes)`, `WebAssembly.compile()`
and `WebAssembly.instantiate(bytes)` — throws `CompileError: Wasm code
generation disallowed by embedder`, exactly as on workerd. A bundle that
evaluated strings on Cello must ship the code it generated. A `.wasm` import
still gives a compiled `WebAssembly.Module`, and
`WebAssembly.instantiate()` of an already-compiled module still works;
`WebAssembly.validate()` is unchanged.

Three Request/body divergences from workerd, all found by the differential
harness:

- **`new Request(usedRequest)` throws** (#140). The `Request` constructor
  rebuilt a used body -- a buffered body a consumer had taken, or a stream a
  reader had disturbed -- into a fresh, usable Request, so a Worker that
  accidentally rebuilt an already-read request silently re-sent the payload.
  It now throws workerd's `TypeError: Cannot reconstruct a Request with a
  used body.`; a body that is locked by a reader that has read nothing is
  refused too, with workerd's `TypeError: The ReadableStream has been locked
  to a reader.` `clone()` still copies an unused body and tees a live stream.
  The gate gained the `request-copy-used` and `request-copy-locked` cases.
- **A bodyless `Request` has `body === null`** (#142). A POST built without a
  body used to get an empty body stream: `request.body` was readable where
  workerd's is `null`, and `text()` marked it used so a second read threw.
  Construction, `clone()`, the cross-isolate revive marker and both ingress
  paths now keep "no body supplied" distinct from an empty body. The ingress
  rule is the HTTP framing rule, for every method: an unframed request is
  `null`, while `Content-Length: 0` frames a present empty body whose single
  read marks it used, as workerd reports (#174). A bodyless Request forwarded
  to a cell or a service binding crosses as an absent body, not an empty one.
  The gate gained `request-bodyless-post`, `incoming-bodyless`,
  `incoming-empty`, `incoming-get-framed` and `incoming-get-bodyless`.
- **Body bytes come from internal slots on the response pump** (#130). The
  pump read `buffer`/`byteOffset`/`byteLength` off a guest-supplied view, so
  a chunk with its own `byteLength` sent eight bytes where workerd sends
  three, and a tight backing buffer made the reply empty. It now reads the
  captured `%TypedArray.prototype`/`DataView` getters and maps a forged
  prototype to workerd's `TypeError: This ReadableStream did not return
  bytes.` The same slot reads back the constructors' body path, `Blob` parts,
  the KV value encoder and value-stream drain, and a queued `WebSocket.send`
  (which now snapshots the bytes, as workerd does). The gate gained
  `chunk-shadow-response`, `chunk-shadow-response-tight`,
  `chunk-shadow-response-dataview`, `blob-part-shadow`, `kv-string-chunk`,
  `kv-view-shadow` and `websocket-send-copy`.

The KV, R2, D1 and Cache bindings now answer the way workerd's local
implementation does on the paths a differential sweep compared. R2 reports an
object's content ETag — the MD5 of its bytes, or `md5(md5s)-N` for a multipart
upload — and a unique per-write `version`, so identical content answers one
ETag. R2 and KV refuse `.`/`..` object and key names. Range, metadata-size,
list-limit, expiration and D1 statement failures carry R2's error codes, KV's
`KV <OP> failed: <status> <text>` shape, and D1's SQLite detail instead of
Cello-specific text. Every fixed divergence has a case in the
`scripts/workerd-diff` gate, which now also runs the KV, R2, D1 and Cache
bindings (workerd gets `--experimental` for its binding config).

KV:

- `.` and `..` are refused as key names, on reads and writes, with
  workerd's `TypeError` (#147).
- `expiration` must be at least 60 seconds ahead, like `expirationTtl`
  (#146).
- A `list()` limit above 1000 is refused (#155).
- Input validation uses workerd's error class and message: a local check
  throws `TypeError`, and a request-level refusal reads
  `KV <OP> failed: <status> <text>` (#156).
- A bulk `getWithMetadata()` answers `null` for an absent key instead of an
  object whose value is null, so a caller can tell "absent" from "stored".

R2:

- `R2Object.etag` and `httpEtag` are the object's content ETag, not the
  development store's sequence number (#144). A single-request write is the
  hex MD5 of its bytes; a multipart object is `md5(md5s)-N`. `version`
  remains a unique id, one per write.
- A range that starts past the end of the object fails with
  `get: The requested range is not satisfiable (10039)` instead of the
  store's internal path (#145).
- `.` and `..` key segments are refused with `InvalidObjectName (10020)`
  before any write, on every method (#148).
- `customMetadata` is capped at 8 KiB of names plus values, which fails a
  put with `MetadataTooLarge (10012)` (#162).
- `list()` refuses a `limit` outside 1..1000 with `(10022)` (#164; the
  invalid-cursor behavior is unchanged).
- `onlyIf.etagMatches`/`etagDoesNotMatch` refuse the quoted `httpEtag`
  spelling with workerd's `TypeError` (#189).

D1:

- `batch([])`, `exec("")`, a comment-only `exec`, and a `prepare()` that
  holds no statement fail with `No SQL statements detected.` (#152).
- `exec()` reports SQLite's syntax error, including the token offset and the
  result code, instead of Cello's "incomplete statement" diagnosis (#153).
- `meta` carries `total_attempts`, always 1 (#157).

Cache:

- `ignoreSearch` and `ignoreVary` are refused with the error workerd
  throws rather than silently ignored (#166).
- A cached response keeps its `statusText`, including an empty one (#168).

Development store migration: the dev-store SQLite file gains two nullable
columns, `etag_md5` and `version`, created or upgraded in one immediate
transaction, so the `cello dev` supervisor and node cannot race the same
`ALTER TABLE`. The change is additive and backward compatible. A row the
older store wrote keeps its sequence number as its ETag — so a conditional
write that names it still matches — and takes that number as its `version`;
it earns a content MD5 only when this version rewrites it. A row the older
store rewrites *after* the upgrade is recognised by its `etag` and `version`
disagreeing and answered by the sequence that write recorded, so no repair
scan runs on open and no stale MD5 survives. No object data is rewritten,
and `cello dev` opens an existing store in place.

Web Crypto now enforces the usages a `CryptoKey` was created with, validates
its arguments with workerd's error types and text, and accepts the AES-GCM
IV and tag lengths workerd accepts. The security-relevant change is the
first: a key imported for `verify` can no longer sign, and a usage string an
algorithm does not define is refused at import instead of stored on the key.

- **A `CryptoKey`'s usages are enforced on every operation** (#197).
  `importKey`, `generateKey` and `deriveKey` now reject a usage the
  algorithm does not define with a `SyntaxError`, reject a secret or private
  key with no usage, and store the usages in the algorithm's own order. Every
  operation (`sign`, `verify`, `encrypt`, `decrypt`, `wrapKey`, `unwrapKey`,
  `deriveBits`, `deriveKey`) checks the key's algorithm name and its declared
  usage before doing any work, raising `InvalidAccessError` when either does
  not match. `sign()` on a verify-only key, `encrypt()` with an Ed25519 key
  and `unwrapKey()` with a wrap-only KEK now fail as they do on Cloudflare.
  `deriveKey` requires `deriveKey` on the base key without also requiring
  `deriveBits`. `NODE-ED25519` and `Ed25519` name one algorithm for the
  key-match check, so a key generated under one spelling signs under the
  other. A key's type, algorithm, extractability, usages and material now
  live in internal slots: `key.__celloMaterial` is gone, guest
  `new CryptoKey()` throws `TypeError: Illegal constructor`, a forged
  `Object.create(CryptoKey.prototype)` is not a `CryptoKey`, and the
  properties are frozen copies, so mutating `key.algorithm.hash` cannot
  change what `sign()` hashes with. `structuredClone()` refuses a
  `CryptoKey` with workerd's `DataCloneError: Could not serialize object of
  type "CryptoKey". This type does not support serialization.` The clone
  registry is module-private rather than a symbol on each prototype, so no
  guest code can call a serializer and a prototype-only forgery is cloned as
  plain data. `CryptoKey.call()` throws `Illegal constructor`, like workerd.
  `node:crypto`'s `KeyObject.export()` refuses a non-extractable key with
  workerd's `TypeError: Unable to export non-extractable key` (Node itself
  exports it with a DEP0204 warning).
- **Web Crypto argument validation matches workerd** (#198). An absent or
  `null` algorithm, a non-`CryptoKey` key, a non-`BufferSource` data,
  signature or IV, an absent `iv`/`counter`, a non-integer
  `getRandomValues` view and an unknown digest, import format or generation
  algorithm now raise the same `TypeError`, `NotSupportedError`,
  `TypeMismatchError` or `QuotaExceededError` with the same message text.
  The internal `Cannot read properties of undefined` paths in `sign`,
  `verify`, `encrypt`, `decrypt`, `wrapKey`, `unwrapKey`, `deriveBits` and
  `exportKey` are gone. That includes the `importKey` key-data conversion
  (`BufferSource or JsonWebKey`), the unknown import algorithm name, and a
  number supplied where an algorithm is expected. RSA-PSS signing and
  verification now take the caller's `saltLength`; a signature whose salt
  differs no longer verifies, and a missing salt raises workerd's
  `DataError`/`TypeError`.
- **AES-GCM accepts any non-empty IV length and the full tag-length set**
  (#199). The host implemented the AEAD with a fixed-type nonce, so only
  12- and 16-byte IVs worked; J0 is now derived per NIST SP 800-38D for any
  length, and 32- and 64-bit authentication tags are accepted alongside
  96-128 bits. A payload written on Cloudflare with a short IV now decrypts
  here. The 96-bit-IV path runs through the audited `aes-gcm` AEAD, with the
  tag truncated to the caller's length and compared in constant time.
- **The non-extractable export error and several `getRandomValues` and AES
  messages use workerd's wording** (#214). This is text only, apart from
  `exportKey` now checking extractability before an unknown format.

The differential gate gained six Web Crypto cases (`crypto-usages`,
`crypto-operations`, `crypto-validation`, `crypto-aes-gcm`, `crypto-values`,
`crypto-key-isolation`):
the usage tables measured against workerd 1.20261121.1, the operation
checks, the validation probes, the IV and tag ranges, the key-isolation
attacks, and the digest, HMAC, AES-GCM, ECDSA, Ed25519, `getRandomValues`,
`timingSafeEqual` and `DigestStream` values the earlier sweep already
measured as agreeing.

Durable Objects and WebSockets now match workerd 1.20261121.1 on the
divergences the differential harness found. **One change is breaking:** a
WebSocket's `binaryType` now defaults to `"blob"` for a compatibility date on
or after 2026-03-17, so a binary message arrives as a `Blob` and
`new Uint8Array(event.data)` reads nothing. A Worker that wants an
`ArrayBuffer` sets `socket.binaryType = "arraybuffer"`; a deployment with an
older compatibility date keeps the old `ArrayBuffer` default. The rest is
behaviour a Worker already wrote against and silently did not get: `setAlarm()`
without an `alarm()` handler or with a non-Date throws, `send()` before
`accept()` throws, a Durable Object stub rejection is the handler's own error
without `rejected:` or host stack frames, and Queue settle methods are no
longer own enumerable properties.

Durable Object and WebSocket fixes:

- **`binaryType` follows the standard default** (#192). A freshly accepted
  socket, whether a `WebSocketPair` end or one from a `fetch()` upgrade,
  reports `"blob"`, and a binary message is a `Blob` until the Worker sets
  `"arraybuffer"`; setting it switches the very next message. This is
  workerd's `websocket_standard_binary_type`, implied from compatibility date
  2026-03-17; `websocket_standard_binary_type` opts in early and
  `no_websocket_standard_binary_type` opts out, and a Worker that sets both
  flags is refused at startup. A deployment with no `compatibility_date`
  gets the standard default, as workerd's newest-date default does.
  Hibernation is unchanged: `webSocketMessage(ws, message)` always receives
  an `ArrayBuffer`, whatever the socket's `binaryType`.
- **`setAlarm()` validates like workerd** (#149). A class with no `alarm()`
  handler, a non-Date/number argument, a non-finite instant, and a time at or
  before the Unix epoch each throw workerd's `TypeError`; a call in the
  constructor is still allowed because the handler may be added later.
- **`send()` before `accept()` throws** (#150). An inbound socket that neither
  `accept()` nor `state.acceptWebSocket()` claimed no longer accepts a frame
  and drops it silently.
- **A stub rejection is the value the handler threw** (#151). Both
  `stub.fetch()` and stub RPC reject with the handler's own value: an
  `Error` subclass keeps its class, a `DOMException` stays a `DOMException`,
  a thrown object stays an object, and a primitive becomes an `Error` with
  its text. The class is decided against the runtime's own `DOMException`,
  captured before tenant code runs, so a Worker that replaces
  `globalThis.DOMException` and throws an instance gives its caller a plain
  `Error`. The error carries workerd's own `remote` marker, and its `stack`
  is the first line (plus the caller's frames over RPC), so no
  `rejected: Error: …` text or Cello host frame reaches the guest.
- **`put(key, undefined)` is refused and clone failures are
  `DataCloneError`** (#181). A single put no longer writes nothing for
  `undefined` and leaves an older value behind; a function, symbol, or proxy
  value fails with workerd's `DataCloneError`, and a batch put still accepts
  `undefined` values.
- **`acceptWebSocket()`, `setWebSocketAutoResponse()`, and
  `WebSocketPair` match workerd** (#183). Accepting an already accepted
  socket is an error; clearing the auto-response takes no argument, not
  `null`; and a pair is `{0, 1}` with no own `length`.
- **Queue settle methods are prototype members** (#185). `Object.keys`,
  spread, `JSON.stringify`, and `structuredClone` of a batch or message see
  only `queue`/`messages`/`metadata` and
  `id`/`timestamp`/`body`/`attempts`.
- **A SQL cursor has no own enumerable fields** (#191). `Object.keys(cursor)`
  is empty and its internals no longer leak. Its `rowsRead`/`rowsWritten`
  still count Cello's DML rows rather than libsql's b-tree rows, so a DDL
  statement reports 0/0 where workerd reports 1/2; see
  [Durable Objects](../services/durable-objects.md).

The differential gate gained 23 cases across the `do`, `ws`, `ws-legacy`,
`ws-hib`, and `queues` fixtures, including a raw-frame WebSocket probe.

One behaviour is deliberately **not** changed: a boolean bound into Durable
Object SQL is still stored as INTEGER `1`/`0`, not workerd's TEXT
`'true'`/`'false'`. Existing rows already hold integers, and mixing the two
types would make `if (row.flag)` truthy for a new `'false'` while an old `0`
stayed falsy, with no migration able to rewrite a stored value's type. See
[Durable Objects](../services/durable-objects.md). 0.3.0 gates the type on
the compatibility date and documents the migration; see [Boolean
binds](../services/durable-objects.md#boolean-binds).
The Fetch API object model now answers what workerd 1.20261121.1 answers. A
differential sweep filed 23 divergences (#159-#190); this release fixes the
High and Medium ones and the cheap Low ones. A string body carries its default
`content-type`, an incoming request's redirect mode is `manual` and its headers
are immutable, `Response` validates its status, status text and body, a
followed redirect reports where it landed, and `new Request` validates its URL,
method, body, cache mode, signal and integrity. The new
`fetch_api_conformance` suite pins each one, and `scripts/workerd-diff` gained
the sweep's agreeing Fetch probes (a second origin serves their `fetch()`
calls).

- **A string body carries `content-type: text/plain;charset=UTF-8`** (#159).
  `new Response("hello")` and `new Request(url, { body: "hello" })` left the
  header unset, so a returned string body reached the wire untyped and a
  proxied string body lost its type on the subrequest. A non-BodyInit body
  (a number, an object stringified) gets it too, an explicit `content-type`
  always wins, and byte, Blob, FormData, URLSearchParams and stream bodies
  keep their own rules.
- **Cache modes validate like workerd's** (#160). `cache: "no-store"` and
  `"no-cache"` are accepted and reported by `request.cache`; every other mode,
  including `"default"` and `"reload"`, is `TypeError: Unsupported cache mode:
  <value>`. Before this, every mode -- including the ubiquitous
  `fetch(url, { cache: "no-store" })` -- threw a blanket "not implemented"
  `Error`.
- **An incoming request's redirect mode is `manual`** (#161). A proxy that
  forwarded an incoming request with `fetch(request)` followed redirects and
  returned the target's 200; it now returns the 3xx, as on Cloudflare.
- **`Response` validates its status, status text and body** (#163, #165,
  #167). A status outside 200-599 (or not a number, or `0`) is a `RangeError`
  with workerd's message, a fractional status truncates (`201.5` is `201`), a
  `101` is allowed only alongside a `WebSocket` (and a `WebSocket` only with a
  `101`), a null-body status (`101`, `204`, `205`, `304`) refuses a non-empty
  or streaming body, and a C0 control in `statusText` is `TypeError: Invalid
  statusText`. A zero-length buffered body on a null-body status (an empty
  string, byte array, `Blob`, typed `Blob` or `URLSearchParams`) is accepted
  and then reported as no body at all, as workerd does: `body` is `null`, the
  read is empty, and no `content-type` is inferred. An explicit one is kept.
- **An incoming request's headers are immutable** (#169). `set`, `append` and
  `delete` on `request.headers` throw `TypeError: Can't modify immutable
  headers.` instead of silently doing nothing, and `Request.prototype.headers`
  is a readonly accessor. A copy made with `new Request(request)` keeps a
  mutable list.
- **The default abort reason reads `The operation was aborted`** (#172), as
  workerd's does.
- **A followed redirect reports its final URL** (#173). `response.url` is the
  URL that answered and `response.redirected` is true; before this the
  response claimed the original URL and `redirected: false`, so a proxy that
  resolved links against `response.url` produced wrong URLs. `clone()` copies
  both fields.
- **`new Request` validates its URL and body** (#175, #176). A relative or
  unparsable input is `TypeError: Invalid URL: <input>`, and the stored `url`
  is the serialized absolute URL; a GET or HEAD with a body is `TypeError:
  Request with a GET or HEAD method cannot have a body.` An incoming GET is
  not refused: the host builds its request through an internal path, as
  workerd's runtime does.
- **`integrity` and `keepalive` have their spec defaults** (#177): `""` and
  `false`. A non-empty `integrity` is refused (#178) with workerd's "not
  implemented" `TypeError`, and a non-`AbortSignal` `signal` is refused with
  the type error it names. `null` is an absent signal. The same validation
  covers `fetch(url, init)`.
- **`File.lastModified` keeps `Infinity`** (#179); only `NaN` becomes 0.
- **`fetch()` keeps `content-length` on a decompressed response** (#180), as
  workerd does, alongside the retained `content-encoding`.
- **Error messages match workerd's** (#184): `Invalid URL string.` for a URL
  that does not parse, workerd's read-only message for assigning
  `url.searchParams`, `Unable to parse URL: <input>` from `Response.redirect`,
  the element-typed `TypeError` from `AbortSignal.any`, and the invalid-redirect
  message for `redirect: "error"`, which is now refused at construction
  (previously accepted and failed later).
- **`Response.blob()` re-serializes the MIME type** (#186). `blob().type` is
  the parsed and re-serialized `content-type` (`text/plain;charset=UTF-8`, not
  the raw lower-cased header), so a MIME equality check on a blob's type
  matches workerd's.
- **Header validation follows workerd** (#182): the messages are workerd's,
  and workerd's *acceptance* of an empty header name and a non-ASCII one is
  reproduced deliberately -- both deviate from the spec's token production,
  and a name workerd accepts must not throw here. The outgoing HTTP layer
  still refuses to put such a name on the wire.
- **A `Blob` appended to `FormData` without a filename is named after the
  entry key** (#188), which is workerd's behaviour; the WHATWG spec says
  `"blob"`, so this deliberately follows workerd.
- **`TRACE` is a known method again** (#190). `new Request(url, { method:
  "trace" })` normalizes to `"TRACE"` instead of throwing. `CONNECT` and
  `TRACK` are still refused. (The filed issue expected workerd to refuse
  `"TRACE"`; workerd 1.20261121.1 accepts it, and the gate pins that.)
- **A fetched `204`/`205`/`304` has no body** (#165). The host registers no
  body stream for a null-body status and the harness hands the Worker `null`,
  so the response reports `body === null` and `text()` is `""`, as workerd's
  does. Before this, the new null-body guard refused the empty stream the host
  always registered and `fetch()` of a void response threw -- every runner RPC
  that answers 204 with it.
- **An unrepresentable response header no longer destroys the response**
  (#182). A name the HTTP layer cannot represent (empty, non-ASCII, a
  separator) is dropped and the response still goes out, and a byte a field
  value may not carry is dropped from the value, instead of the whole
  response becoming `500 invalid Worker headers`. Workerd writes such a byte
  raw, which is not a legal field value and hyper refuses, so that one case
  deviates deliberately in cello's favour.
- **The host frames subrequest bodies** (#180). A Worker-supplied
  `content-length` or `transfer-encoding` describes the body it already has --
  a forwarded response's header list -- so it is dropped when sending, while
  the fetched `Response` keeps both. Before this, forwarding a decompressed
  gzip body replayed the compressed length and left the origin waiting.
- **`request.headers = …` reports workerd's message** (#169):
  `TypeError: Cannot assign to read only property 'headers' of object
  '#<Request>'`.

**Breaking:** four globals workerd does not define are removed (#204):
`DigestStream` (a global alias; `crypto.DigestStream` remains), `FileReader`
(construction only ever threw), `Temporal` (workerd's V8 build leaves it off,
including V8's `Date.prototype.toTemporalInstant` entry point), and
`DurableObjectRoutingError` (an internal class that was never documented).
A bundle that named one of them relied on Cello-only surface and gets
`undefined` now, as on Cloudflare.

## v0.2.8

A Worker's outbound `fetch()` no longer cuts a live response body at
`CELLO_FETCH_TIMEOUT_S`. That budget now covers the connection, the upload and
the response head. A new idle deadline, `CELLO_HTTP_STREAM_IDLE_S`, ends a body
that goes silent. Before this, a control plane that proxied its own SSE through
a Worker was cut off at 120 s. A Queue batch that a full consumer isolate
refuses no longer spends a delivery attempt. Four more divergences from
workerd, found by the differential harness, are fixed: `TransformStream`
close after cancel, lazy iterable bodies, single-use bodies (including
through `fetch()`), and `cache.put()` with string chunks. The only
configuration change is the new `CELLO_HTTP_STREAM_IDLE_S` knob. Both stream
timeouts are refused at startup above 86400 s. There are no data or
bucket-format changes.

The `TransformStream` and body divergences:

- **`writer.close()` after a readable cancel rejects with the cancel
  reason** (#129). Cancelling a `TransformStream`'s readable errors its
  writable with the cancel reason, and `writer.closed` already reported it,
  but `close()` took the errored early path and rejected with
  `TypeError: Stream already closed/errored`, so a producer's teardown could
  not tell a consumer abort from a real close failure. It now rejects with
  the stream's stored error, which is workerd's behaviour (the WHATWG text
  says a fresh `TypeError`). An `IdentityTransformStream` or
  `FixedLengthStream` cancel reaches the same path with workerd's converted
  `Error`. The differential gate gained the `transform-close-after-cancel`
  case.
- **An iterable body is a lazy stream of its own chunks** (#126).
  `new Response(["alpha", "beta"])` (or the same on a `Request`, a `Set`, or
  any other sync or async iterable) stringified to `"alpha,beta"` because the
  constructor fell through to the string-coercion path whenever a chunk was
  not bytes; a byte iterable was concatenated eagerly, which pulled the whole
  producer inside the constructor and hung on an infinite one. Every iterable
  that reaches the body path -- an array, an async iterable, or a sync
  iterable with no custom `toString` -- is now workerd's body stream: the
  iterable becomes the body whatever its chunk types, a chunk is validated at
  consumption, the constructor pulls nothing, each read pulls one value, and
  no `Content-Length` is set.
  `new Response(["alpha", "beta"]).text()` therefore rejects with
  `TypeError: This ReadableStream did not return bytes.`, an infinite
  generator constructs and reads a bounded prefix, and a non-iterable object
  with its own `toString` still stringifies. Cancelling the body pulls the
  producer's cleanup and adopts its outcome, so a rejecting `finally` or
  `return()` rejects `cancel()` with that reason, as workerd's does.
- **A body can be consumed once** (#127). A buffered body re-served its bytes
  on every `text()`, `json()`, `formData()`, `blob()`, `arrayBuffer()`, or
  `bytes()` call, so a Worker that read a body twice (or through two
  consumers) silently worked, while workerd throws
  `TypeError: Body has already been used. It can only be used once. Use tee()
  first if you need to read it twice.` Both `Response` and `Request` now
  reject a second read with workerd's error, whether the first read was a
  buffered consumer or a reader on the body stream. `fetch(request)` consumes
  the request's body too, even when the fetch never sends it — an aborted
  signal still leaves `bodyUsed` true and a second `fetch` refused with
  `TypeError: Cannot reconstruct a Request with a used body.` — while a
  request with no body, an `init` carrying its own body and a fetch whose
  `init` is refused (an invalid method or redirect) leave the input alone,
  and an unsupported `redirect` value reports workerd's message. A Request
  handed to another isolate (a Durable Object call) carries body presence in
  its marker, so a revived bodyless GET stays bodyless. A `null` body carries
  nothing and stays readable, as in workerd.
- **`cache.put()` takes a string chunk as its UTF-8 bytes** (#128). The capped
  drain summed `chunk.byteLength`, which is `NaN` for a string, then copied
  into an empty target and threw `RangeError: offset is out of bounds` without
  storing anything. A `put()` now consumes the body the way the host does: a
  string chunk is encoded as UTF-8, any other chunk goes through the same
  window-safe byte check every Body consumer uses, and each chunk is copied as
  it is read, so a producer that reuses one buffer across pulls cannot corrupt
  the stored entry.

- **`fetch()` no longer puts a live response body on a total deadline**
  (#136). `CELLO_FETCH_TIMEOUT_S` was applied as reqwest's total request
  timeout, which covers the response body, so a Worker streaming an
  upstream body — an SSE feed, a proxied download — had its body truncated
  at exactly the budget while chunks were still arriving (a control plane
  proxying its own SSE through a Worker `fetch` died at 120 s). The budget
  now bounds the connect, a streamed request body and the wait for the
  response head; the response body keeps streaming, and a body that makes
  no progress still ends at the HTTP stream idle deadline. That deadline is
  now the documented `CELLO_HTTP_STREAM_IDLE_S` knob (default 60 s, every
  received chunk refreshes it), so a black-holed upstream can never pin a
  connection. No data-format or behaviour change for short fetches.
- **The HTTP stream idle deadline is settable** (#136).
  `CELLO_HTTP_STREAM_IDLE_S` defaults to 60 and is validated at startup; a
  non-positive or malformed value stops the node instead of silently
  disabling the bound.

A Queue batch that a full consumer isolate refuses no longer spends a
delivery attempt. Under `CELLO_V8_EXTERNAL_LIMIT_MB` pressure the broker
counted each refusal as a delivery the consumer never ran, so a message
walked towards `max_retries` and the dead-letter queue untouched by
application code. The batch is now released with the settlement's own fence
and retried after a bounded backoff that ends in a charged attempt. The
refusal streak lives in the queue cell's existing metadata table:

- **A budget-refused Queue batch is released without spending an attempt**
  (#110). A dispatch whose batch does not fit the consumer isolate's
  `ArrayBuffer` budget — or that finds no stateless slot to run in — never
  executes a line of the handler, so it is no longer a failed delivery. The
  host reports the refusal back to the queue cell, which clears the lease in
  one transaction, leaves `attempts` untouched, and makes the rows visible
  again after a delay that doubles per consecutive refusal (one second up to
  five minutes) and starts over after a quiet spell longer than one maximum
  backoff, or a successful delivery. That backoff is what keeps a full
  isolate from being dispatched to in a loop, and it puts the refused rows
  behind whatever is already waiting. A handler that throws,
  `message.retry()`, `batch.retryAll()`, and a lease that expires unsettled
  still spend an attempt. If the release itself is lost, the lease expires
  and spends the attempt exactly as before, so no message is lost. The free
  release is bounded -- six consecutive refusals, or about a minute after the
  streak began -- so a batch that keeps being refused reaches `max_retries`
  and its dead-letter queue instead of cycling until retention deletes it. A
  batch whose bodies exceed the whole budget cannot be dispatched at all: the
  queue cell materializes the same bodies under the same cap, so the
  producer's `send` fails instead. A node that
  is out of capacity, rather than one isolate at its budget, waits from five
  seconds and on the same ladder, which now grows to five minutes instead of
  five seconds.

## v0.2.7

Five stream and body divergences from workerd are fixed, all found by the
workerd differential harness: `bodyUsed` reports a disturbed or consumed
body, `clone()` reports workerd's message, a body stream that yields a
non-byte chunk fails its consumers with a `TypeError`, a pull source runs
on workerd's schedule, and `tee()` cancels its source with workerd's reason.
A failed release attestation can now be re-run on the same tag. No
configuration, data, or bucket-format changes.

- **`request.bodyUsed` / `response.bodyUsed` observe the body stream**
  (#115). The flag was plain state that only the runtime's own consumers set,
  so a Worker that held a reader, or had read part of a live request body,
  still saw `false` -- and any guard that re-checks `bodyUsed` mid-stream
  before re-reading was bypassed. It is now the Fetch observation it should
  be: true once the body stream is disturbed (a read or a cancel through any
  reader, mounted mid-stream), or once the runtime has taken the body through
  `text()`, `arrayBuffer()`, `bytes()`, a subrequest forward, or
  `cache.put()`. Merely holding a reader is still not a disturbance, which is
  what workerd reports.
- **`clone()` of a used body reports workerd's `TypeError` message** (#116).
  Both `Response.clone()` and `Request.clone()` still refuse a consumed,
  disturbed or locked body, but the message is now workerd's
  `This ReadableStream is currently locked to a reader,` instead of
  `Body has already been consumed`, so a Worker that surfaces
  `error.message` reports what the same Worker reports on Cloudflare. Cello
  keeps refusing after a manual read plus `releaseLock()`, where workerd lets
  the clone through and hands both sides empty bytes.
- **A body stream that yields a non-byte chunk rejects with workerd's
  `TypeError`** (#117). `text()`, `json()`, `formData()`, `blob()`,
  `arrayBuffer()`, `bytes()`, or a subrequest body all funnel through one
  drain; a string (or any other non-`ArrayBuffer`/view)
  chunk there failed inside the byte arithmetic with
  `RangeError: offset is out of bounds`, which names neither the cause nor the
  fix. It now rejects with
  `TypeError: This ReadableStream did not return bytes.` before any data is
  returned, as workerd does. `ArrayBuffer` and every `ArrayBufferView` chunk
  are accepted, and the response/host path keeps streaming string chunks as
  their UTF-8 bytes, which is also what workerd does.
- **`Request.prototype.bytes()` and `Response.prototype.bytes()` exist**
  (#117). Fetch's byte accessor was missing; it returns the undecoded body as
  fresh `Uint8Array` and marks the body used, like the other consumers.

A failed `publish` run is retryable on the same tag, so a release no longer
costs a version when an attestation flakes. The pipeline now publishes the
immutable `<version>` image first, attests the image and the release files, and
only then moves `beta`/`latest` and creates the GitHub Release, so a failure
before the attestations leaves the channel tags and the Release untouched (the
`<version>` image is pullable as soon as it is published). `gh run rerun <run-id>
--failed` accepts an already-published `<version>` only when it is exactly the
index the run stitches from its own per-arch digests; a different image is
refused, a channel tag that already holds a newer version is never rolled back,
and a published `<version>` or Release is still never replaced. The publish
shell moved to `scripts/publish-release.sh`, with a stubbed-registry test for
the retry decisions.

A pull source runs on workerd's schedule, and a `tee()` cancels its source
with workerd's reason:

- **A pull source runs Workerd's pull schedule** (#113). After the first
  `read()` dequeued a buffered chunk, Cello had already called `pull()` a
  second time, so a source that prefetches, charges quota, or advances a
  cursor did that work one chunk earlier than the same code on Workerd.
  Cello no longer refills after a dequeue: `pull()` runs for a registered
  read request and from an `enqueue` that leaves the desired size positive,
  which is what Workerd's controller does (the WHATWG text also pulls after
  a dequeue; V8 does, Workerd does not). `read()` also settles one
  microtask later, mirroring Workerd's native read-result binding, so the
  pull that fulfils a pending read and its follow-up pull both run before
  the awaiting `read()` continues. The hop covers a byte stream's default
  reader and BYOB reads too, not just the default stream. The pull count and
  ordering now match Workerd, down to the per-read `pull()` counts a source
  observes.
- **`tee()` cancels its source with the last branch's reason** (#114). The
  source's `cancel` used to receive the spec's joined `[reason1, reason2]`
  array, so a source that stringified it saw `"first,second"` where Workerd
  passes the last branch's reason (`"second"`). The last cancelling branch's
  reason is now passed through unchanged, byte for byte, and the tee's
  internal error path no longer cancels with a duplicate array either.

## v0.2.6

The same code as v0.2.5, released again with complete provenance: the v0.2.5
publish run attested its image, but attesting the release tarballs failed
(the Sigstore transparency log answered 404), and a published version is
never re-run. Use v0.2.6.

## v0.2.5

An application WebSocket close now reaches a peer that is still sending, and
the release smoke gate's 32 MiB check is stable. No configuration, data, or
bucket-format changes.

- **A loud WebSocket close survives a peer that is still sending** (#120). When the
  edge closed a socket after writing its own 1009 (a message past the 32 MiB
  cap) or 1011 (a flooded pipe) while the peer's bytes sat unread in the
  receive buffer, dropping the transport made Linux answer with RST instead of
  FIN, and an RST can discard data the peer has not read yet -- including the
  close frame. A real client then saw an unclean 1006 or `ECONNRESET` instead
  of the close the edge sent; `check 4` of the release smoke gate failed this
  way in about 3 of 20 runs, and so did v0.2.3. Every path that drops a
  WebSocket transport after a close frame -- the loud 1009 and 1011, a cell's
  own close, and the echo of a peer's close -- now flushes the final frame,
  half-closes the write side (`shutdown(Write)`), and reads and discards what
  the peer still sends until EOF or a 2 s / 4 MiB bound, so the peer reads
  the close frame and then a clean EOF. The drain runs after the pump rather
  than in it; the flush, the half-close, and the drain share one 2 s deadline,
  every byte is discarded instead of buffered, at most 256 sockets drain at
  once node-wide (past that the frame is flushed and half-closed, then the
  transport drops at once), and a draining node skips the drain entirely, so
  no close dispatch or shutdown waits longer than that bound.
  The smoke client also no longer fails on the `EPIPE` that its own refused
  oversize write expects, while an `ECONNRESET` stays fatal.

## v0.2.4

A `TransformStream` now applies backpressure, a `tee()` bounds the skew
between its branches, compression streams no longer leak native memory, and
an isolate's `ArrayBuffer` memory is capped. No data or bucket-format
changes; `CELLO_V8_EXTERNAL_LIMIT_MB` is new and optional.

- **`TransformStream` applies backpressure** (#105). Its writable side used to
  resolve `write()` as soon as the transform returned, whether or not
  anything read the readable side, so a Worker streaming a
  `TransformStream` into a response buffered the whole body in the
  isolate's heap while its HTTP client did not read -- and `near_heap_limit`
  grows the heap rather than failing, so one non-reading client could run
  the process out of memory. The writable side now waits for the readable
  side to be read, as Workerd does: `await writer.write(...)` and
  `writer.ready` stay pending until a consumer pulls, end to end through
  the response-body pump. Cancelling the readable, aborting the writable,
  `controller.error()`, and `controller.terminate()` release a write parked
  on the handshake (with the stored error, or a `TypeError` for
  `terminate`), and an error or terminate issued from inside `start()` is
  applied as soon as the writable exists, so a later write rejects instead
  of parking. A producer that writes without awaiting either,
  or that writes past `writer.desiredSize` 0, still queues in memory;
  `writer.ready` is the signal to honor.
- **Compression streams release their native state** (#106). Every
  `CompressionStream` and `DecompressionStream` held its zlib state in one
  process-wide table that only a finished, cancelled, or aborted stream left.
  An abandoned stream, a stream whose input was not bytes, or a torn-down
  isolate kept its entry forever, so one tenant constructing streams in a loop
  could leak native memory for every tenant on the node. The table is now
  per isolate and goes with it. A stream left unreachable mid-flight is
  released when it is garbage-collected, and a transform error releases it
  too. An isolate holds at most 128 live compression streams; the next
  constructor call throws a `RangeError`.
- **A `tee()` bounds the skew between its branches** (#107). A Worker that
  read one branch of `response.body.tee()` -- or of a `Response.clone()` or
  `Request.clone()` of a streaming body it constructed -- to the end while
  the other branch went unread buffered the whole body in the isolate's
  heap, and `near_heap_limit` grows the heap rather than failing, so one
  tenant could run the shared process out of memory. The tee now charges
  each chunk to both branches; the difference between what they hold is
  measured just after a chunk is queued, and past 32 MiB -- the host tee's
  budget for platform bodies -- the branch that is behind fails its next
  read with `tee branch fell more than 32 MiB behind its sibling; read both
  branches concurrently`, while the branch being read keeps flowing to the
  end with the source uncancelled. The chunk size alone fails no branch,
  but a branch that has not read an oversize chunk yet holds all of it and
  fails for lag, so with chunks larger than the budget both branches must
  be read concurrently. A chunk is charged its size (2 bytes per UTF-16
  code unit for a string, its length for a buffer, its visible length for a
  view) and at least 64 bytes. That makes the budget a guard against
  accidental buffering rather than an isolate memory limit: a payload
  hidden in an object chunk is not counted, and the budget is per `tee()`,
  so a chain of N clones can hold N × 32 MiB.
- **A tee of a tee keeps its read path under the shared budget** (#111). The
  32 MiB budget one request's tees share picked its victim by buffered bytes
  alone, and the `HashMap` iteration order broke ties. In a chain that tie is
  the common case -- the inner `tee()`'s source and an unread copy hold
  exactly the same bytes until the inner pump runs -- and once the chain
  charges the same bytes at two stages the inner tee's source is often the
  largest holder outright, so the budget kept failing the copy its own tee
  was draining. The inner tee then treated that as its source ending and
  closed both of its copies: a Worker's `await copy.arrayBuffer()` (or a
  subrequest streaming a copy) got an empty or truncated body under load and
  no error at all, while the other copies carried on. The budget now ends a
  copy nobody has read from -- the one holding the most, when it gives back
  enough on its own -- and fails a copy a consumer is draining only when no
  unread copy does. A copy is spared once its consumer has taken a byte, and
  a copy an inner tee is draining is spared from the moment it is teed;
  before its first byte a copy a subrequest is streaming is
  indistinguishable from an unread copy, so a fetch streaming one can itself
  be the victim. Either way the failed copy rejects with `tee branch fell
  more than 32 MiB behind its sibling; read both branches concurrently` --
  including a read already in flight, and a send that a source termination
  races -- instead of ending the body as if it were complete, so a Worker
  never receives a truncated body without an error. The other copies keep
  flowing.
- **A failed `fetch()` reports its root cause** (#111). The error message used
  to be reqwest's wrapper (`error sending request for url (…)`); it now
  names the cause, such as `tcp connect error: Connection refused`,
  `operation timed out`, or the tee skew message when a streamed request body
  was a tee copy the budget ended. Code that matched the old wrapper text
  should match the cause instead.
- **An isolate's `ArrayBuffer` memory is capped** (#110). V8's default
  ArrayBuffer allocator is `malloc`, so `new ArrayBuffer(n)` in a Worker was
  an unbounded allocation inside the shared process: `near_heap_limit`
  extends the V8 heap limit and never fails the allocation, and backing
  stores are external memory rather than heap. One tenant looping
  `new Uint8Array(8 << 20)` grew the node by 640 MiB with a 128 MiB heap
  limit and was never refused (measured: RSS +643 MiB, isolate not
  condemned). Every isolate now has an allocator of its own that charges
  each backing store to a per-isolate budget and returns null past it, which
  V8 turns into a catchable `RangeError: Array buffer allocation failed`.
  The budget is `CELLO_V8_EXTERNAL_LIMIT_MB`, four heap limits by default
  (512 MiB), above the 64 MiB `/tmp` read, 32 MiB WebSocket message, 32 MiB
  tee skew and clone that one request legitimately holds. A refusal condemns
  the isolate the way a heap-limit hit does: it takes on no new retained
  state and serves again once it is back under 75 percent of both limits.
  Two refusals are evidence: a refused host store, and an allocation larger
  than the whole budget (which no collection can make room for). A smaller
  allocation that V8 collects and retries successfully never fails the
  guest, so it does not condemn. A collection returns freed buffers to the
  budget, so churn past the limit is never refused. Buffers the host hands
  to JavaScript -- response bodies, WebSocket messages, RPC arguments, Queue
  message bodies, `/tmp` reads, D1 blobs -- are charged to the same budget
  and refused the same way: a refused stream chunk rejects the read promise
  with the budget's `RangeError`, and a SQL row whose BLOB does not fit throws
  one `RangeError` and closes its native cursor, so the refused statement is not
  retained; when that row came from a write statement, the write had already
  been applied and the message says not to retry it. Backing stores are
  charged for the memory they retain, not the length the guest sees: a host
  `Vec` with spare capacity is charged its whole allocation. Resizable
  `ArrayBuffer`s, growable `SharedArrayBuffer`s and `WebAssembly.Memory` are
  **not** capped: V8 backs them with the platform page allocator, which no
  embedder hook can see, so Cello neither charges nor refuses them. A wasm
  memory is bounded per memory by
  `--wasm-max-mem-pages` (the whole budget in pages: every `grow` past it
  fails, including one performed by wasm code; a declared `maximum` above it
  is accepted but unreachable); the number of wasm memories, and every
  resizable or growable buffer, are bounded only by the node's memory
  pressure shedding.
  See [Limitations](reference/limits.md).

## v0.2.3

Streamed responses no longer die after 30 seconds. No configuration,
data, or bucket-format changes.

- **A streamed response body outlives the background budget** (#103).
  Since v0.1.0, `CELLO_BACKGROUND_BUDGET_S` (30 s) also ended the response
  body pump, so an SSE stream or any long download went silent about 30 s
  after its handler answered, with the socket left open. A body now streams
  for as long as the client stays connected and the body keeps producing.
  `ctx.waitUntil()` work is still ended at the budget, also while its
  entry streams.
- **A stalled stream ends after 60 seconds without progress.** That covers
  a body that produces nothing and a client that stops reading; the
  producer is cancelled through its request signal. Send a keepalive (an
  SSE comment) at least once a minute. Workerd keeps an idle body open.
- **A client disconnect no longer waits on the body's `cancel()`.** The
  host stream closes first, so a `cancel()` that never settles cannot pin
  the request.

## v0.2.2

Stream and WebSocket fixes, faster CI, and reorganized docs. No
configuration, data, or bucket-format changes.

- **A teed body no longer deadlocks** (#93). A Worker that read one
  `tee()` branch of a platform-streamed body (a `fetch()`, RPC, Durable
  Object, or R2 body) to the end before the other used to hang once 16
  chunks piled up on the unread side. The copies now buffer for each other
  up to 32 MiB of skew, shared by all of one request's tees. Past that, the
  lagging copy's next read rejects with `tee branch fell more than 32 MiB
  behind its sibling; read both branches concurrently`, and the node's
  memory stays bounded.
- **WebSocket closes report what happened** (#90). A peer close that
  arrives while a send is cut short reports `wasClean: false`. A backlog
  that tripped the 16 MiB budget wins over a racing close and ends with
  1011.
- **Faster CI** (#91, #94). Lint and the full suite run natively on amd64
  and arm64 under the same hostile env as before, in about 12 minutes
  instead of about 20. Docs-only pull requests skip the Rust jobs. A
  release tag publishes only after the `main` CI run on its commit has
  succeeded, so the publish job no longer re-runs the tests. The flaky
  `shutdown_during_parked_send_ends_pump` test is now deterministic.
- **Docs** (#92, #95–#100). The site is reorganized into Guides,
  Services, Concepts, and Reference, with a new quickstart, configuration
  and CLI references, and one page per service. Old URLs redirect.
- **Test harness** (#89). `CELLO_ESBUILD` reaches tests that run under
  the hermetic env.

## v0.2.1

WebSocket robustness. No configuration, data, or bucket-format changes.

- **Backpressure-safe WebSocket pipes** (#83, #87). The upgrade pump and
  the cell pipes no longer block on a full queue. A peer that stops reading
  is held to a 16 MiB backlog per direction, and the socket then ends
  loudly with 1011. A single message of up to 32 MiB still passes, whatever
  smaller backlog is ahead of it. Closes stay observable while a send is
  parked, and teardown is bounded. A slow but live peer or a slow handler
  is never timed out.
- **WebSocket messages are capped at 32 MiB** (#85), the Cloudflare
  Workers limit, whether sent as one frame or as fragments. A peer that
  streams continuation frames past the cap gets close code 1009 instead
  of growing the node's memory without bound, and the cell sees
  `(1009, reason, false)`. An over-cap frame is refused from its header.
  The reader holds under about 100 MiB per socket while messages are read;
  `docs/cloudflare-compat.md` states the full per-direction bounds.

## v0.2.0

Simple backward compatibility with
[denoland/celld](https://github.com/denoland/celld): swap the binary or
image on the same bucket. Stop every old node first — the peer protocol
is new (`cello-tunnel`, `x-cello-overload`, `cello-log-stream`, new
overload marker), so a mixed fleet is unsupported — then start 0.2.0.
Rename every `CELLD_*` variable to `CELLO_*`; the node refuses to start
otherwise, fail-closed.

Persisted identifiers are now written with the `cello` spelling and read
with both: `__cello-runtime`, the `__cello$*` stub envelopes (rows
written before the binding-isolation patches still decode as plain
data), `cello-r2` metadata and `cello-r2-cursor-*` cursors,
`cello-schema` / `cello-retention`, and the `cello-image:` prefix. Data
an older node wrote carries over with no migration step and no rewrite
pass. In-process dunders and the wire identifiers were renamed outright.
See [Compatibility](guides/upgrade.md).


## v0.1.0

First Cello release. The renamed product: repo, crate, binary, and CLI
are `cello`; `CELLD_*` is `CELLO_*`; `.celld/dev` is `.cello/dev`; the
health path, telemetry names, and prose say Cello. Bucket objects, cell
SQLite, stored values, and the node-to-node wire stay `celld`-spelled
(see [Compatibility with celld](guides/upgrade.md)). Includes everything
below; no behavior change beyond the rename.

Releases `v0.6.3-ryuzcorp.4` through `.13` shipped as celld, so their
entries below use the historical spellings they shipped with —
`CELLD_*`, `.celld/dev`, and the `celld` binary — not the current
`CELLO_*` names.

## v0.6.3-ryuzcorp.13

Adds `0079`–`0136`. No bucket format bump and no wire protocol change
between nodes, so `.12` and `.13` nodes can share a bucket; the only new
bucket-side artifact is the `log/<node>.loss.json` loss record, which
older nodes read past, and a downgrade restores everything `.13`
wrote. Default behavior changes: the node-session id is pinned in the
data dir (`0092`), `service.version` carries the operator's application
version instead of Cello's build (`0132`), and WebSocket close codes
1001–1014 (other than the reserved no-status codes) now close instead
of throwing (`0113`).

New CLI: `celld versions [SCRIPT]` lists deployed versions (`0123`);
`celld d1 --local` runs execute, export, and migrations against the
running `celld dev` (`0121`); `celld dev --state DIR` (or
`CELLD_DEV_STATE`) keeps local state outside the project (`0124`).

- Runtime and cancellation: `0079`, `0080`, `0081`, `0083`, `0084`,
  `0085`, `0086`, `0087`, `0118` settle shared, waiter-owned, and
  background work loudly instead of hanging; `CELLD_MAX_CELLS_PER_ISOLATE`
  caps cells per isolate (default 32) (`0135`);
  `CELLD_BACKGROUND_BUDGET_S` ends post-response background work past
  the budget (default 30 s) without failing the answered request
  (`0101`); a poisoned cell restarts on a fresh isolate (`0104`);
  `AbortSignal.timeout` frees its slot (`0106`); the budget-orphaned
  workflow drive drops on retry (`0125`); failed covered alarms disarm
  while uncovered ones re-arm at scan pace (`0127`).
- Fleet and durability: `0088`–`0096` bound seal proof, renewal
  readbacks, alarm deadlines, tail streaming, lease conflicts, loss
  declaration, ensemble resumes, and wake timing; `0103` collects
  record-less fragments; `0105` prunes live epochs after unclean
  restarts; `0126` retries transient bucket write conflicts; `0129`
  routes dead-owner takeovers with capacity.
- Storage: `0098`, `0105`, `0099`, `0122`, `0100` cover compaction
  retention, unclean-restart pruning, the single-writer dev store,
  indexed local LISTs, and the repaired facet-image import;
  `CELLD_SQL_STATEMENT_MS` bounds per-statement time (unset means
  unbounded) (`0128`); hydration counting is O(1) (`0102`).
- Workers compatibility: `0109`–`0117`, `0108`, `0107`, `0130`, `0113`;
  `0119` refuses foreign-`script_name` bindings at deploy time; `0131`
  reserves the host-injected `CELLD_NODE` name.
- Telemetry: `0132`–`0134`, `0136`.
- New env knobs and their defaults: `CELLD_BACKGROUND_BUDGET_S` (30),
  `CELLD_MAX_CELLS_PER_ISOLATE` (32), `CELLD_SQL_STATEMENT_MS` (unset),
  `CELLD_TMP_MAX_BYTES` (67108864, 64 MiB), `CELLD_OTEL_LOGS` (unset),
  `OTEL_RESOURCE_ATTRIBUTES` (unset), `CELLD_DEV_STATE`
  (`PROJECT/.celld/dev`), `CELLD_NODE` (generated and pinned to
  `node-id` in the data dir).

## v0.6.3-ryuzcorp.12

Adds `0076`–`0078`. No API, CLI, or bucket format change, so `.11` and
`.12` nodes share a bucket and a downgrade restores everything `.12`
wrote.

- An eviction skips the full-database handoff snapshot when the cell's
  restorable chain was born in this epoch, every acked row is already
  per-cell, and the chain holds at most 16 objects (`0078`, modelled on
  ClickHouse MergeTree's lazy merges). Measured on 200 agents × 6
  writes, bucket posture, release builds: Class A 1934 → 1734 (−10%),
  PUT 1400 → 1200, write p50 unchanged at 210 ms. On 50 agents: Class A
  582 → 532. Restored-from-older-epoch cells, group-commit rows not yet
  per-cell, and longer chains still snapshot as before.
- `tools/s3bench` defaults to the release binary and refuses to start
  while another run is up (`0076`).
- Test nodes boot on ephemeral ports, removing a port-reuse flake
  (`0077`).

## v0.6.3-ryuzcorp.11

Adds `0058`–`0067`, `0069`–`0072`, and `0075` (`0068`, `0073`, `0074`
parked unmerged). No API or CLI change. A `.11` node publishes bucket
format 3, which `.10` nodes read, so `.10` and `.11` nodes share a
bucket.

- Bucket-posture group commit (`0059`–`0064`, `0070`, `0071`) is in the
  binary but off by default (`0075`); `CELLD_BUCKET_BUNDLES=1` turns it
  on. It needs every live lease to read format 3 (every node on `.11`)
  and falls back to per-cell uploads at once otherwise. Measured on 200
  agents × 6 writes: Class A 1934 → 1140 with grouping on, but write-ack
  p50 210 → 445 ms; on a hot cell, p50 235 → 432 ms. Enable it only
  where request cost matters more than write latency. `.10` recovers a
  bucket `.11` wrote bundles into (whole-prefix fold, no loss
  declared), so a downgrade is safe.
- An eviction proves a journaled epoch with one HEAD instead of a
  prefix LIST (`0061`).
- The C heap is trimmed sooner after evictions (`0065`,
  `CELLD_C_TRIM_MB`, default 8). Post-drain RSS fell ~10 MiB on the
  agent-50 shape.
- `CELLD_SQLITE_CACHE_KB` caps the per-connection SQLite page cache
  (`0066`; default 2000 KiB is unchanged).
- A deployment generation projects its `/bundle` tree once instead of
  once per isolate (`0067`).
- `tools/s3bench` (`0058`, `0069`, `0072`) measures bucket request
  counts and per-write latency against a local S3 for cost claims.

## v0.6.3-ryuzcorp.10

Adds `0054`–`0057`, all bucket-request and storage savings; no format
or API change, so `.9` and `.10` nodes share a bucket.

- A bucket-posture eviction makes fewer requests (`0054`). An eviction
  that publishes a handoff snapshot then deletes, in the background,
  the per-cell L0/L1 objects the snapshot supersedes — one single-key
  `DeleteObject` per key (`0057`). The bucket credential needs
  `s3:DeleteObject` on `cells/`, which the read-write state grant
  already covers; a failed delete only leaves garbage behind and never
  fails the eviction.
- Concurrent bucket-posture writes on one cell share ownership reads
  (`0056`): fewer `cells/<cell>/own.json` GETs on hot cells at the same
  acknowledgement rule.
- A fleet-posture node with no peer it could ever recruit backs its
  `nodes/` scan off to the 30 s maintenance tick (`0055`), so a node
  that starts next to it is recruited within ~30 s instead of ~1 s (the
  new node recruits the old one itself at once).

## v0.6.3-ryuzcorp.9

Adds `0052`–`0053`.

- No behavior change with `CELLD_DEPLOY_AWS_*` unset. A platform that
  sets the trio must give the deployment credential read access to both
  `deploy/` and `deploy-blobs/`, and keep the ordinary `AWS_*` grant
  read-write over the state prefixes (`cells/`, `log/`, `nodes/`,
  `fleet/`, `wake/`, `drain/`, `kv/`, `r2/`, `probe/`, `telemetry/`).
  The runtime also GETs `wake-format.json` and LISTs `wake-v2/` and
  `wake-retired-v2/` (one read-only prefix grant over `wake-` covers
  it), and lists and deletes the `node-cells/` markers (that prefix
  stays read-write). The deploy command keeps the ordinary credential
  with write access to the deployment prefixes. A control-plane node,
  managed (`CELLD_CLOUD`) or BYO bucket alike, must not set the trio:
  it publishes `deploy/` itself, so it refuses the trio at boot.
- A serving process is non-dumpable: no core dump comes out of a node,
  and a non-root debugger or profiler cannot attach (`ptrace`
  refused); root tools are unaffected. Anything reading the node's
  `/proc/<pid>/environ`, `mem`, or `maps` as the fleet uid now gets
  `EACCES` (`0053`). The window between `execve` and `main` setting the
  flag is still dumpable, and spawned children start with an emptied
  environment (`PATH`, `HOME`, `TMPDIR` only), so no credential reaches
  them.

## v0.6.3-ryuzcorp.8

Adds `0051`: `celld deploy --read-root DIR` (repeatable) names
directories beyond the project that esbuild's inputs and
`containers[].image` Dockerfiles with their build contexts may come
from. A platform that deploys a built subdirectory of a checkout, or a
monorepo app whose packages are hoisted above its config, names the
checkout. Without the flag, `.7`'s project-only bounds are unchanged.

## v0.6.3-ryuzcorp.7

Adds `0043`–`0050`.

- `celld deploy` and `celld d1` refuse a project path that resolves
  outside the project directory — the config file's own directory
  (`0050`). That covers the config, `main`, assets, Dockerfiles and
  build contexts, `migrations_dir`, Python sources, and every file
  esbuild bundles. A monorepo that hoists `node_modules` above that
  directory no longer bundles: install the packages inside it.
  `migrations_dir` entries must be regular files, and a
  `containers[].image` that is an absolute or `..` path is refused.
- On Linux, esbuild runs under Landlock with reads confined to the
  project, so `CELLD_ESBUILD` (or `esbuild` on `PATH`) must be the
  self-contained release binary, not a wrapper script (`0050`). A
  kernel or seccomp profile without Landlock runs it unconfined with a
  warning; Docker's, containerd's, and podman's default profiles allow
  it.
- `celld r2 head` and `celld r2 get --json` print a
  `{"error":"not_found",…}` object on stdout for an absent key (`0044`);
  exit code and stderr unchanged.
- `celld --version` reports the full build version (`0046`).
- New, opt-in: `CELLD_CACHE_SCOPE=deployment` (`0045`); `celld invoke`
  runs one request against a staged version before `celld activate`
  (`0048`), with `--header-env` for secret headers (`0049`);
  `celld deploy --sourcemap` collects a `no_bundle` entry's sibling map
  (`0047`).
- `celld invoke` needs every node on this release. A stream received
  over RPC now stays open while the receiver holds it (`0043`), ending
  the spurious aborts of signal-carrying container execs.

## v0.6.3-ryuzcorp.6

Adds `0009`–`0042`.

- Upgrade every node of a fleet together. A rolling upgrade moves cells
  with no migration (`0037`), but cross-version traffic fails until
  every node runs this release: operator calls through an old node fail
  closed on new nodes, Queue DLQ and redrive forwards fail in both
  directions, and stubs sent from an old node revive as plain data on a
  new one (`0040`, `0041`). The Queue alarm replays the durable DLQ and
  redrive marks once the fleet converges.
- Storage rows holding stubs written before the upgrade read back as
  plain data (Durable Object stubs as null). Get each stub again from
  its namespace or binding and store it again to write the new envelope
  (`0040`); storing the read-back value does not restore a stub.
- Workers now fail when they reach a resource their script never
  bound, touch another cell's storage, call D1, KV, or Queue operator
  methods through stubs, or use a socket id outside its owning cell or
  request (`0022`, `0040`, `0041`, `0042`). Declare every binding a
  Worker uses, and run operator actions through the `cello` CLIs.
- The Workers Cache API takes up to 64 MiB of memory per node by
  default; `CELLD_CACHE_MAX_BYTES=0` turns it off (`0018`).
- Shared D1, KV, and Queue cells move to a runtime pool that `/state`
  reports as `__celld-runtime` (`0037`).
- Opt-in hardening stays off by default: `CELLD_EGRESS` is `open`
  (`0021`), `CELLD_FENCE_NODE_NETNS` is `off` (`0014`),
  `CELLD_MEMORY_SCOPE` is `container` (`0011`), and
  `CELLD_OPERATOR_TOKEN` is unset (`0013`).
- Set `CELLD_OPERATOR_TOKEN` only once every node runs this release:
  older nodes send no token, so a mixed fleet with the token set fails
  internal calls with 401 (`0013`). Set it in the environment of every
  `cello` CLI too; liveness and readiness probes use the public health
  endpoint.
- Queue rows whose dead-letter source was forged before the upgrade can
  still be redriven to the name they carry; planting such rows is
  closed by `0041`, redrive is operator-only, and retention ages them
  out.

## v0.6.3-ryuzcorp.5

Adds `0007`–`0008` (durable Object RPC across isolates; container exec
`exitCode` survival).

## v0.6.3-ryuzcorp.4

Patches `0001`–`0006`: per-container image selection, exec waiting on
its start, `node:crypto` scrypt, streaming-body `Response.clone()`,
service-binding RPC stubs, and container exec pty. First release
published by the fork.
