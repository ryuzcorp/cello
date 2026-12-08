<p align="center">
  <img src="public/cello-icon.svg" alt="Cello" width="72" height="72" />
</p>

<h1 align="center">Cello</h1>

<p align="center">
  <strong>Self-hosted, distributed Cloudflare Durable Objects &amp; Workers — on your own Linux fleet.</strong>
</p>

<p align="center">
  <a href="https://cello.ryuzcorp.com">Website &amp; Docs</a> ·
  <a href="https://cello.ryuzcorp.com/quickstart">Quickstart</a> ·
  <a href="https://cello.ryuzcorp.com/concepts/durability">Durability Contract</a> ·
  <a href="https://cello.ryuzcorp.com/reference/cloudflare-compat">Compatibility</a> ·
  <a href="https://discord.gg/WnVTMCTz74">Discord</a>
</p>

---

Run the Cloudflare Workers application you already have from your existing `wrangler.json` on any Linux amd64/arm64 fleet: **Workers, Durable Objects (SQLite & KV), Facets, WebSocket Hibernation, D1, KV, R2, Queues, Workflows, Cron Triggers, Cache API, Dynamic Workers, and static assets**.

Every Durable Object becomes a **cell**: a single-writer actor with its own SQLite database, served by one node at a time. Long-term state, deployments, and ownership records live in your own **Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage, or Azure Blob Storage** bucket. No Cloudflare account, no separate control plane, and no etcd/ZooKeeper/Raft cluster.

---

## Measured & Verified

| Property | Number / Guarantee |
| --- | --- |
| **Warm local reads** | `~7 ms` p99, zero bucket requests on resident cells |
| **Fleet durable writes** | `~25 ms` (replicated to follower disks with RPO=0 output gate; bucket upload races behind) |
| **Cell density & cost** | `~1,000` resident cells per 8 GB node (`~$0.05/cell/month`); inactive cells sit in object storage |
| **Scale & failover** | 10 small nodes (4 vCPU, 8 GB) held 10,000 cells + 20,000 WebSockets; 2-node loss recovered in `~11 s` tail |
| **`workerd` parity** | `311 / 311` differential conformance cases passing directly against Cloudflare's `workerd` |
| **Protocol verification** | TLA+ specification, millions of deterministic hostile-schedule seeds, and live VM `SIGKILL` chaos lab |

Read the full measurements and test harness in [How Cello is tested](https://cello.ryuzcorp.com/concepts/testing).

---

## Install

### Linux binary (amd64 / arm64)

```sh
curl -fsSL https://cello.ryuzcorp.com/install.sh | sh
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

## Based on `celld` (+136 patches)

Cello is an actively maintained, renamed continuation of [celld](https://github.com/denoland/celld) by Deno Land Inc. — carrying **136 patches** including the Workers Cache API, fail-closed binding and socket isolation, Landlock-confined deploys, staged activation with `cello invoke`, OTLP telemetry, per-invocation CPU limits, S3 request-cost reductions, and 311 `workerd` differential tests. See [what Cello adds over upstream](https://cello.ryuzcorp.com/project/what-cello-adds).

Cello reads `celld`-written buckets: stop all `celld` nodes first (mixed fleets are unsupported), rename `CELLD_*` variables to `CELLO_*`, and start Cello. See [Upgrading to 0.2.0](https://cello.ryuzcorp.com/guides/upgrade).

---

## Docs

**https://cello.ryuzcorp.com** —
[Install](https://cello.ryuzcorp.com/install) ·
[Quickstart](https://cello.ryuzcorp.com/quickstart) ·
[Run a fleet](https://cello.ryuzcorp.com/guides/run-fleet) ·
[Services](https://cello.ryuzcorp.com/services/workers) ·
[Durability](https://cello.ryuzcorp.com/concepts/durability) ·
[Known limits](https://cello.ryuzcorp.com/reference/limits) ·
[Changelog](https://cello.ryuzcorp.com/changelog)

## License

[Apache-2.0](LICENSE); see [NOTICE](NOTICE).
