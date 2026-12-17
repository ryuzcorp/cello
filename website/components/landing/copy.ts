export interface PipelineStage {
  step: string;
  metric: string;
  title: string;
  desc: string;
  code: string;
}

export interface DirectoryGroup {
  title: string;
  items: Array<{
    name: string;
    desc: string;
    href: string;
    badge?: string;
  }>;
}

export interface TailLedgerRow {
  measurement: string;
  result: string;
  condition: string;
}

export const PIPELINE_STAGES: PipelineStage[] = [
  {
    step: "01",
    metric: "Any node",
    title: "Deterministic routing",
    desc: "Any Linux node hashes idFromName() with HMAC-SHA-256 and routes the call directly to the owning node.",
    code: 'env.ROOM.getByName("room-42")',
  },
  {
    step: "02",
    metric: "Epoch fenced",
    title: "Bucket-only ownership",
    desc: "Conditional PUTs on own.json elect one writer per cell with monotonic epochs — zero etcd, ZooKeeper, or Raft.",
    code: "PUT cells/42/own.json If-Match",
  },
  {
    step: "03",
    metric: "~7 ms p99",
    title: "Private SQLite cell",
    desc: "Warm resident cells serve ctx.storage.sql locally with zero bucket calls and hibernate idle WebSockets.",
    code: "ctx.storage.sql.exec(query)",
  },
  {
    step: "04",
    metric: "~25 ms RPO=0",
    title: "Durable output gate",
    desc: "Responses wait until follower disks fsync (fleet mode) while LTX WAL uploads race to S3, R2, GCS, or Azure.",
    code: "follower fsync + LTX → s3://",
  },
];

export const DIRECTORY_GROUPS: DirectoryGroup[] = [
  {
    title: "Compute, AI & Actors",
    items: [
      {
        name: "Durable Objects (SQLite & KV)",
        desc: "Single-writer actors with SQL, KV, alarms, transactions, and blockConcurrencyWhile().",
        href: "/services/durable-objects",
        badge: "Full",
      },
      {
        name: "Workers, RPC & Web APIs",
        desc: "V8 isolates, RPC stubs/streams, Fetch, Streams, Web Crypto, HTMLRewriter, TCP sockets, Wasm.",
        href: "/services/workers",
        badge: "Full",
      },
      {
        name: "WebSocket Hibernation",
        desc: "Hold thousands of idle sockets per node; pre-accept attachments survive deploys.",
        href: "/services/durable-objects",
        badge: "Full",
      },
      {
        name: "Dynamic Workers & Facets",
        desc: "Load Worker bundles dynamically via env.LOADER and nest Durable Object Facets.",
        href: "/services/dynamic-workers",
        badge: "Full",
      },
      {
        name: "Workers AI & Outbound Email",
        desc: "Workerd-shaped ai binding (run, models, toMarkdown) and send_email via cohosted proxy services.",
        href: "/services/workers-ai",
        badge: "Service-backed",
      },
      {
        name: "Containers",
        desc: "Run OCI containers alongside Durable Objects via Docker/Podman with network fencing.",
        href: "/services/containers",
        badge: "Experimental",
      },
    ],
  },
  {
    title: "Storage, Messaging & Node",
    items: [
      {
        name: "D1 Databases",
        desc: "Shared SQLite databases with prepared statements, batches, and Wrangler-matched CLI.",
        href: "/services/d1",
        badge: "Full",
      },
      {
        name: "KV Namespaces",
        desc: "Dedicated runtime cells with expiration, metadata, and cursor listings.",
        href: "/services/kv",
        badge: "Full",
      },
      {
        name: "R2 Object Storage",
        desc: "S3-compatible object binding with multipart uploads, range reads, and opaque cursors.",
        href: "/services/r2",
        badge: "Full",
      },
      {
        name: "Queues, Workflows & Cron",
        desc: "Batch consumers, dead-letter queues with redrive, multi-step workflows, and cron.",
        href: "/services/queues",
        badge: "Full",
      },
      {
        name: "Cache API & Static Assets",
        desc: "Per-node in-memory caches.default / named caches plus static file & SPA serving.",
        href: "/services/cache",
        badge: "Full",
      },
      {
        name: "Node.js Compatibility",
        desc: "nodejs_compat / v2 core modules (crypto, buffer, stream, fs /bundle+/tmp, events, zlib, util).",
        href: "/reference/cloudflare-compat#nodejs-compatibility",
        badge: "Partial",
      },
    ],
  },
  {
    title: "Fleet, Speed & Hardening",
    items: [
      {
        name: "Zero-control-plane clustering",
        desc: "S3, Cloudflare R2, Tigris, Google Cloud Storage, and Azure Blob Storage.",
        href: "/guides/run-fleet",
      },
      {
        name: "Staged activation & secrets",
        desc: "Upload with --no-activate, run cello invoke against live bindings, manage cello secret.",
        href: "/guides/staged-versions",
      },
      {
        name: "Fail-closed isolation",
        desc: "Declared-binding enforcement, Landlock deploys, CELLO_EGRESS=public, operator tokens.",
        href: "/concepts/security-boundary",
      },
      {
        name: "0.5.1 speed & memory density",
        desc: "5,073 DO writes/s (3.3× celld), 62 MB idle RSS, ~0.38 MB/cell (~$0.02/cell-month).",
        href: "/concepts/testing",
      },
      {
        name: "OTLP telemetry & S3 cost cuts",
        desc: "OpenTelemetry traces/logs, same-epoch dormant resume, lazy L0 handoffs, s3bench.",
        href: "/guides/telemetry",
      },
      {
        name: "CPU & subrequest limits",
        desc: "Per-invocation limits.cpu_ms watchdog, limits.subrequests cap, version_metadata.",
        href: "/reference/limits",
      },
    ],
  },
];

export const TAIL_LEDGER: TailLedgerRow[] = [
  {
    measurement: "Concurrent DO SQLite writes (c=16)",
    result: "5,073 / s · 8.7 ms p99",
    condition: "RPO=0 output-gated (3.3× throughput & 2.3× lower p99 vs celld; 5.0× & 2.9× vs workerd)",
  },
  {
    measurement: "Single-client DO write / cold start (p99)",
    result: "4.16 / 23.0 ms",
    condition: "p99 warm write (2.2× lower vs celld) & cold SQLite cell start (−20% p99 vs celld)",
  },
  {
    measurement: "Stateless Worker throughput",
    result: "128.7k / s · 0.09 ms p99",
    condition: "4 threads (55.9k req/s on 1t, +11% vs workerd; 0.090 ms c=1 p99)",
  },
  {
    measurement: "Serving RSS & cell density",
    result: "62 MB / 0.38 MB",
    condition: "62.1 MB idle (−33% vs celld, leaner than workerd); ~2,500 cells / 8 GB (~$0.02/cell-mo)",
  },
  {
    measurement: "Fleet durable write (RPO=0)",
    result: "~25 ms",
    condition: "2+ nodes replicating to follower disks; bucket LTX upload races behind",
  },
  {
    measurement: "Tail failover & epoch stress",
    result: "~11 s / 0 faults",
    condition: "2 of 10 nodes killed under 10k cells + 20k WebSockets; 5,500 contended claims",
  },
];

export const VERIFY_STACK = [
  {
    title: "420 / 420 workerd differential tests",
    desc: "Identical Workers and Durable Objects programs run on Cloudflare's workerd (1.20261211.1) and Cello with zero skips. Bodies, headers, streams, and edge errors must agree.",
    href: "/concepts/testing#1-dual-runtime-conformance-workerd-diff",
    link: "Differential suite",
  },
  {
    title: "TLA+ & hostile-schedule simulation",
    desc: "The sans-I/O coordination protocol is model-checked in TLA+ and driven across millions of seeded schedules with clock drift, CAS races, and mid-await crashes.",
    href: "/concepts/testing#2-formal-verification-tla",
    link: "Protocol verification",
  },
  {
    title: "Live VM chaos lab",
    desc: "Every release faces SIGKILL mid-write with local disks deleted, frozen owners, bucket 429 throttling, and full host stops — zero lost acknowledged writes.",
    href: "/concepts/testing#4-live-fleet-chaos-lab",
    link: "Chaos test scenarios",
  },
];

export const FAQ_ITEMS: Array<[string, string]> = [
  [
    "How does Cello avoid split-brain without etcd, ZooKeeper, or Raft?",
    "Every cell has one ownership record (cells/<id>/own.json) in your bucket carrying a monotonic fencing epoch. A node claims ownership with a conditional PUT (If-None-Match / If-Match), and every activation advances the epoch prefix. A partitioned owner loses its lease, self-fences, and cannot acknowledge writes past its epoch.",
  ],
  [
    "How is Cello different from upstream denoland/celld?",
    "Cello is an actively maintained continuation of denoland/celld delivering 3.3× faster concurrent SQLite Durable Object writes, 33% lower idle serving RSS, Workers Cache API, service-backed Workers AI and outbound Email, deploy-time secrets, fail-closed binding and socket isolation, Landlock-confined deploys, staged activation with cello invoke, OTLP telemetry, per-invocation CPU and subrequest limits, and 420/420 workerd-diff conformance cases.",
  ],
  [
    "Which object stores work — and which do not?",
    "Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage, and Azure Blob Storage pass Cello's conditional-write and ranged-read contract. Backblaze B2, Hetzner Object Storage, and DigitalOcean Spaces lack the required conditional writes. Every node runs cello diagnose's probe automatically before serving.",
  ],
  [
    "What are the honest operational limits today?",
    "One application per fleet, Linux amd64/arm64 hosts only, and TLS terminates outside Cello at your ingress proxy (peer traffic runs over a private network or encrypted overlay). Unsupported Cloudflare bindings fail loudly at deploy time.",
  ],
  [
    "What license is Cello under, and how do I migrate from celld?",
    "Apache-2.0 — no enterprise clustering paywall or source-available terms. Cello reads celld-written buckets directly: stop all celld nodes first (mixed fleets are unsupported), rename CELLD_* variables to CELLO_*, and start Cello.",
  ],
];
