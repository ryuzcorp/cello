<p align="center">
  <img src="website/public/cello-icon.svg" alt="Cello" width="72" height="72" />
</p>

<h1 align="center">Cello</h1>

<p align="center">
  <strong>Self-hosted, distributed Cloudflare Durable Objects &amp; Workers — on your own Linux fleet.</strong>
</p>

<p align="center">
  <a href="https://cello.ryuzcorp.com">Website &amp; Docs</a> ·
  <a href="https://cello.ryuzcorp.com/quickstart">Quickstart</a> ·
  <a href="https://cello.ryuzcorp.com/services">Supported Services</a> ·
  <a href="https://cello.ryuzcorp.com/concepts/durability">Durability Contract</a> ·
  <a href="https://cello.ryuzcorp.com/concepts/testing">Benchmarks</a> ·
  <a href="https://discord.gg/WnVTMCTz74">Discord</a>
</p>

---

Run the Cloudflare Workers application you already have from your existing `wrangler.json` on any Linux amd64/arm64 fleet: **Workers, Durable Objects (SQLite & KV), Facets, WebSocket Hibernation, D1, KV, R2, Queues, Workflows, Cron Triggers, Cache API, Dynamic Workers, Static Assets, service-backed Workers AI, and outbound Email**.

Every Durable Object becomes a **cell**: a single-writer actor with its own SQLite database, served by one node at a time. Long-term state, deployments, and ownership records live in your own **Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage, or Azure Blob Storage** bucket. No Cloudflare account, no separate control plane, and no etcd/ZooKeeper/Raft cluster.

---

## Supported Cloudflare Services & APIs

Unsupported bindings and flags are refused loudly at deploy time rather than failing silently in production.

### Services

| Cloudflare Service | Support | Scope & Notes |
| --- | --- | --- |
| **Workers** | **Full** | V8 isolates, `fetch`/`scheduled`/`queue`, service bindings, RPC stubs/streams, `waitUntil`, `limits.cpu_ms`, `limits.subrequests`, `version_metadata`, `cello secret`. TLS terminates at your ingress proxy. |
| **Durable Objects (SQLite & KV)** | **Full** | Single-writer actors, `storage.sql`, KV, transactions, `blockConcurrencyWhile()`, alarms, WebSocket Hibernation (tags, attachments, auto-response), RPC. Epoch-fenced with RPO=0 durability. |
| **Durable Object Facets** | **Full** | Nested child SQLite facets with typed RPC stubs and per-facet props. |
| **D1** | **Full** | Shared SQLite databases backed by Durable Object cells, prepared statements, `batch()`, and `cello d1` migrations. |
| **KV** | **Full** | Key-value namespaces with TTLs, expiration, metadata, cursor listing, and `cello kv` CLI. |
| **R2** | **Full** | S3-style object storage bindings (`get`/`put`/`delete`/`head`/`list`, multipart uploads, range & conditional reads) under your fleet bucket. |
| **Queues** | **Full** | Durable producer/consumer queues with batching, retries, backoff, and dead-letter queues with redrive. |
| **Workflows** | **Full** | Multi-step durable execution (`step.do`, `step.sleep`, `step.sleepUntil`, `waitForEvent`). |
| **Cron Triggers** | **Full** | Cluster-coordinated `scheduled()` triggers that fire once per schedule across the fleet. |
| **Dynamic Workers (`env.LOADER`)** | **Full** | Load and run isolated Worker modules dynamically (`js`, `cjs`, `text`, `data`, `json` module kinds). |
| **Static Assets** | **Full** | Static file & SPA serving from the deployment with `ASSETS` binding fallback. |
| **Cache API** | **Full** | `caches.default` and named caches (`match`/`put`/`delete`). Per-node in memory; no automatic `fetch()` cache integration; purge by URL. |
| **Workers AI** | **Service-backed** | Workerd-shaped `ai` binding (`run` JSON/SSE/binary, `models`, `toMarkdown`) and `cloudflare:ai` proxied via `POST /ai/<action>` to a deployed cohosted service. |
| **Email** | **Service-backed** | Outbound `send_email` with local allow-list checks and `cloudflare:email` `EmailMessage` via `POST https://<service>/send`. No inbound `email` handler. |
| **OIDC credentials** | **Partial** | Self-hosted OIDC issuer and JWKS; `oidc_tokens` (`getToken()`) and `federated_credentials` (`fetch()`) for AWS, GCP, Anthropic, and OpenAI. No AWS `handle()`/WebSockets, Previews, or Version URLs. |
| **Containers** | **Experimental** | OCI containers alongside Durable Objects via Docker/Podman with TCP port publishing and nftables/AppArmor fencing. |
| **Vectorize, Hyperdrive, Browser Rendering, Python Workers** | **Not supported** | Refused at deploy time. |

### Runtime & Web APIs

| API Group | Support | Scope & Notes |
| --- | --- | --- |
| **Fetch, Streams, Encoding, `HTMLRewriter`** | **Full** | Streaming bodies, gzip/deflate, `redirect: "error"`, `pipeTo` backward propagation, `CompressionStream`, streaming `HTMLRewriter`, optional `CELLO_EGRESS=public` SSRF filter. |
| **WebSockets, RPC, TCP Sockets (`connect()`)** | **Full** | Inbound/outbound WebSockets, `WebSocketPair`, hibernation, cross-isolate RPC + `Symbol.dispose` cancellation, outbound TLS/STARTTLS TCP sockets. |
| **Web Crypto, WebAssembly, `Temporal`, Timers** | **Full** | SubtleCrypto, JWK/DER/SPKI/PKCS8, RSA up to 16384 bits, Ed25519, AES-KW, ML-KEM/ML-DSA/SHA-3 (flag), bundled Wasm, `Temporal`, `EventSource`, `MessageChannel`. |
| **Node.js compatibility (`nodejs_compat` / `v2`)** | **Partial** | Core modules (`buffer`, `crypto`, `events`, `stream`, `util`, `url`, `path`, `os`, `fs` over `/bundle`+`/tmp`, `async_hooks`, `assert`, `timers`, `process`, `diagnostics_channel`, `zlib`, `string_decoder`, etc.) gated by `workerd` flags & dates. |
| **`BroadcastChannel`** | **Not supported** | Not implemented. |

See the full API-by-API matrix in [Supported Services](https://cello.ryuzcorp.com/services) and [Cloudflare compatibility](https://cello.ryuzcorp.com/reference/cloudflare-compat).

---

## Performance, Memory & Cost (`v0.5.1`)

<p align="center">
  <img src="website/public/cello-0.5.1-benchmarks.png" alt="Cello 0.5.1 speed, memory, and monthly fleet cost benchmarks vs celld 0.6.3, workerd, and Cloudflare Durable Objects" width="100%" />
</p>

| Property | Measured Result / Guarantee |
| --- | --- |
| **Concurrent SQLite DO writes (`c=16`)** | **`5,073 req/s`** (`8.70 ms` p99, RPO=0 output-gated) — **3.3×** throughput & **2.3×** lower p99 vs `celld 0.6.3`, **5.0×** throughput & **2.9×** lower p99 vs `workerd` |
| **Single-client DO write / cold start (p99)** | **`4.16 ms`** p99 warm write (**2.2×** lower p99 vs `celld`) · **`23.0 ms`** p99 cold SQLite cell start (**−20%** p99 vs `celld`) |
| **Stateless Worker throughput** | **`55,914 req/s`** on 1 thread (**+11%** vs `workerd`), **`128,699 req/s`** on 4 threads (`0.090 ms` c=1 p99) |
| **Serving RSS & cell density** | **`62.1 MB`** idle (**−33%** vs `celld`, leaner than `workerd`); **`~0.38 MB/cell`** at 2,000 SQLite cells (~2,500 cells / 8 GB node) |
| **Monthly fleet cost** | **`~$0.02/resident cell-month`** ($48 / 8 GB node) — **86× cheaper** at 1k cells, **216× cheaper** at 10k–100k cells vs Cloudflare DO |
| **Fleet durable writes & failover** | `~25 ms` RPO=0 follower-replicated write; 10 nodes held 10,000 cells + 20,000 WebSockets with `~11 s` tail failover on 2-node loss |
| **`workerd` parity** | **`420 / 420`** differential conformance cases (0 skips) passing directly against Cloudflare's `workerd 1.20261211.1` |
| **Protocol verification** | TLA+ specification, millions of deterministic hostile-schedule seeds, and live VM `SIGKILL` chaos lab |

Head-to-head benchmarks run on Linux x86_64 (AMD Ryzen AI MAX+ 395, release binaries, identical `wrangler.json` + SQLite Durable Object over loopback). Read the full methodology and tables in [Testing & benchmarks](https://cello.ryuzcorp.com/concepts/testing).

---

## Install

### Linux binary (amd64 / arm64)

```sh
curl -fsSL https://cello.ryuzcorp.com/install.sh | sh
```

### mise (Linux amd64 / arm64)

```sh
mise use -g github:ryuzcorp/cello
```

### Docker (includes pinned `esbuild`, SLSA provenance)

```sh
docker run --rm ghcr.io/ryuzcorp/cello:latest --version
```

---

## From laptop to fleet in 3 commands

```sh
# 1. Run your existing Wrangler project locally (persistent SQLite, no Docker or bucket)
cello dev --port 9876

# 2. Deploy atomically to your bucket (or stage first with --no-activate + cello invoke)
cello deploy . --bucket s3://ledger

# 3. Start one or more Linux nodes against the same bucket — no join command
cello --bucket s3://ledger \
  --listen 0.0.0.0:8787 \
  --internal-listen 10.0.0.12:8788 \
  --advertise node-a.internal:8788
```

Walk through a counter Durable Object on `cello dev` and a two-node failover fleet in the [15-minute Quickstart](https://cello.ryuzcorp.com/quickstart).

---

## Workspace & Origin

Cello is organized as a layered 7-crate Rust workspace:

- `crates/logic` — Sans-I/O coordination & epoch-fencing state machine (TLA+ & simulation target)
- `crates/ltx` — LTX page-log encoding, decoding, and compaction
- `crates/security` — Linux Landlock confinement, operator token auth, Wasm builtin inspection
- `crates/net` — TLS root trust, header-bytes, egress filtering (`CELLO_EGRESS=public`), WebSocket client
- `crates/cache` — Per-node / deployment-scoped Workers Cache API store
- `crates/git` — Vendored WAL Git storage, pack/bundle replication, import, and smart HTTP used by Artifacts
- `crates/cello` — V8 isolate engine, SQLite cell runtime, Durable Objects / D1 / KV / R2 / Artifacts / Queues / Workflows / AI / Email / OIDC bindings, fleet RPC, and CLI

Cello builds on the Apache-2.0 foundation of [celld](https://github.com/denoland/celld) by Deno Land Inc. and adds major performance and memory-density improvements, the Workers Cache API, Cloudflare Artifacts-compatible Git repositories, service-backed Workers AI and outbound Email, deploy-time secrets, fail-closed binding and socket isolation, Landlock-confined deploys, staged activation with `cello invoke`, OTLP telemetry, per-invocation CPU and subrequest limits, S3 request-cost optimizations, and a 420-case `workerd` differential conformance suite. See [Cloudflare compatibility](https://cello.ryuzcorp.com/reference/cloudflare-compat) and the [Changelog](https://cello.ryuzcorp.com/changelog).

---

## Docs

**https://cello.ryuzcorp.com** —
[Install](https://cello.ryuzcorp.com/install) ·
[Quickstart](https://cello.ryuzcorp.com/quickstart) ·
[Run a fleet](https://cello.ryuzcorp.com/guides/run-fleet) ·
[Supported Services](https://cello.ryuzcorp.com/services) ·
[Durability](https://cello.ryuzcorp.com/concepts/durability) ·
[Testing & Benchmarks](https://cello.ryuzcorp.com/concepts/testing) ·
[Known limits](https://cello.ryuzcorp.com/reference/limits) ·
[Changelog](https://cello.ryuzcorp.com/changelog)

## License

[Apache-2.0](LICENSE); see [NOTICE](NOTICE).
