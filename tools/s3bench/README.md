# s3bench: reproducible S3 request-cost harness

Measures bucket requests, stored bytes, and Durable Object write latency.
`run.sh` drives Cello alone; `compare.py` runs the same Worker on Cello,
upstream celld, and Workerd in S3-backed cluster mode.

## Layout

- `proxy.py` — threaded HTTP reverse proxy in front of the S3 endpoint.
  Logs one JSON line per request: method, path, query, status, bytes
  in/out. `DELAY_MS` adds that latency to every request. Forwards the Host
  header as the client sent it, so SigV4-signed requests still verify
  upstream (the signature covers `host`; path-style addressing routes on
  the path, not the host).
- `count.py` — classifies the log into GET/PUT/LIST/DELETE/POST/HEAD × key
  family (`cells/*/ltx`, `cells/*/own.json`, `log/*/bundle`, `nodes/`,
  `fleet/capacity-v1.json`), prints per-family counts, a TOTAL line, and a
  Class A / Class B summary using R2 pricing (Class A = PUT/POST/LIST/COPY,
  Class B = GET/HEAD, free = single-key DELETE only; bulk POST ?delete is
  Class A).
- `stored.py <bucket>` — lists stored `cells/` objects and bytes per key
  family via boto3. Reads `S3_ENDPOINT_REAL` (or `S3_ENDPOINT`), `AWS_*`,
  `AWS_REGION` from the environment.
- `run.sh` — the full loop (see below).
- `compare.py` — fixed-size workloads and JSON results across runtimes and
  node counts.
- `app/` — minimal Worker + Durable Object (SQLite storage) app with
  `/agent/<id>/write` and `/hot/write` routes.

## Prerequisites

- `cargo build --release -p cello` (or set `CELLO_BIN` to the binary),
- `esbuild` on `PATH` (needed by `cello deploy`),
- `docker` (starts a `rustfs/rustfs` container, credentials via env),
- `python3` with `boto3`.

`run.sh` environment knobs: `CELLO_BIN`, `OFF` (port offset), `HOT=1`
(hot-cell workload), `DELAY_MS` (proxy latency), `KEEP_WORK=1` (keep the
 work dir, which a successful run deletes). The driver prints `ok turns:`
 plus per-turn end-to-end latency
 (`turn latency ms: n=… mean=… p50=… p95=… p99=…`).

Compare release builds only (`cargo build --release -p cello`): a debug
binary is several times slower on the capture and SQLite paths, which
shifts batching, request counts and every latency figure. `run.sh` refuses
to start while another `cello-s3bench-*` container is up, because
concurrent runs share CPU and Docker and skew latency;
`S3BENCH_ALLOW_PARALLEL=1` overrides it for runs that only compare counts.

## Compare runtimes

Run on one Linux machine with Docker, Python 3.10+ and `boto3`, and
release binaries. Cello and celld need the native `esbuild` executable.
The benchmark was exercised with [celld v0.6.3][celld],
[Cello v0.3.3][cello], and [Workerd v1.20261202.1][workerd].

```sh
python3 tools/s3bench/compare.py --out /tmp/s3-comparison \
  --celld-bin /path/to/celld --cello-bin /path/to/cello \
  --workerd-bin /path/to/workerd
```

Supply only the binaries to compare and use a new `--out` directory. The
default runs two rounds in reversed order on one and three nodes.
Choose `--nodes 1` or `--nodes 3` to compare just
one topology. Each trial starts with a fresh bucket and local state on a
local, pinned RustFS instance; no cloud account is used. Even the one-node
Workerd trial uses cluster mode, not standalone disk storage. Cello and
celld use `bucket` durability, so every runtime waits for S3 before
acknowledging a write. Peer replication, cross-machine networking, and
failover are not measured here.

| Workload | Writes per trial | Added latency per S3 request |
| --- | --- | --- |
| `churn` | 24 objects × 4 staggered writes, then 13 seconds idle and one return write per object | 100 ms |
| `hot` | 8 concurrent writers × 12 writes to one primed object | 40 ms |

Use `--scenario` to select a workload. `results.jsonl` and the per-trial
S3 and process logs are left in the output directory. Setup, return writes,
and peer routing probes are outside the timed write window. Workload
Class A/B counts exclude shared traffic like leases; use the all-request
counts to see that traffic. Stored bytes are a point-in-time inventory,
not a provider bill.

The churn cutoff captures Cello/celld eviction and Workerd's short-idle
footprint. [Workerd shuts down the JavaScript actor at 10 seconds][lifecycle],
but its storage container can stay cached for [roughly 70–140 seconds][expiry].
Use `--workerd-retirement` for a separate, longer cutoff and a verified
same-epoch reopen; don't compare a Workerd short-idle return with Cello's
post-eviction return as if both retired their storage.

[celld]: https://github.com/denoland/celld/releases/tag/v0.6.3
[cello]: https://github.com/ryuzcorp/cello/releases/tag/v0.3.3
[workerd]: https://github.com/cloudflare/workerd/releases/tag/v1.20261202.1
[lifecycle]: https://workerd.dev/docs/#object-lifecycle
[expiry]: https://github.com/cloudflare/workerd/blob/v1.20261202.1/src/workerd/server/server/actor.rs#L386-L425

## Agent workload

200 short-lived agents, 6 writes each, then eviction (`0054` numbers).
Agents are concurrent: one thread per agent, each with its own connection,
writing every `write_every_s` seconds on its own phase, so arrivals are
uniform and cross-cell group commit can batch — like independent Noite/Outer
clients. A serial walk would keep at most one cell in flight and never batch.
`DELAY_MS` emulates store latency; R2 from a VPS answers a PUT in
~100–200 ms, so `DELAY_MS=100` gives realistic batching numbers.

```sh
./run.sh s3bench-agent-1 1 200 60 10 60 120 CELLO_DURABILITY=bucket CELLO_IDLE_EVICT_S=30 CELLO_TTL_MS=60000
```

## Hot workload

One hot cell, 16 concurrent writers, 40 ms store latency:

```sh
HOT=1 DELAY_MS=40 ./run.sh s3bench-hot-1 1 16 15 0 0 10 CELLO_DURABILITY=bucket CELLO_TTL_MS=60000
```

## Notes

- Bucket names must be lowercase. Creation accepts 200 or 409 and aborts
  on any other failure.
- `run.sh` kills its proxy and nodes and removes its container on exit
  (trap); a failed run keeps its work dir and prints the path.
- The readiness poll hits an unmatched Worker route, which touches no
  storage, so it adds no S3 traffic to the measurement.
- The workload drivers count failed writes (connection errors and non-2xx
  responses, with the first details) and exit nonzero on any failure; the
  agent driver also exits nonzero when the ok count falls short of the
  rounds it fired, so a short run fails instead of printing counts as if
  it were fine.
