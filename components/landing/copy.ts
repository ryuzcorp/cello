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
    title: "Compute & Actors",
    items: [
      {
        name: "Durable Objects (SQLite & KV)",
        desc: "Single-writer actors with SQL, KV, alarms, transactions, and blockConcurrencyWhile().",
        href: "/services/durable-objects",
      },
      {
        name: "Workers & Cross-Isolate RPC",
        desc: "V8 isolates, RPC stubs/streams, limits.cpu_ms, HTMLRewriter, TCP sockets, Wasm.",
        href: "/services/workers",
      },
      {
        name: "WebSocket Hibernation",
        desc: "Hold thousands of idle sockets per node; pre-accept attachments survive deploys.",
        href: "/services/durable-objects",
      },
      {
        name: "Dynamic Workers & Facets",
        desc: "Load Worker bundles dynamically via env.LOADER and nest Durable Object Facets.",
        href: "/services/dynamic-workers",
      },
      {
        name: "Containers & Python Workers",
        desc: "OCI containers (experimental) and Pyodide fetch handlers (partial).",
        href: "/services/containers",
        badge: "partial",
      },
    ],
  },
  {
    title: "Storage & Messaging",
    items: [
      {
        name: "D1 Databases",
        desc: "Shared SQLite databases with prepared statements, batches, and Wrangler-matched CLI.",
        href: "/services/d1",
      },
      {
        name: "KV Namespaces",
        desc: "Dedicated runtime cells with expiration, metadata, and cursor listings.",
        href: "/services/kv",
      },
      {
        name: "R2 Object Storage",
        desc: "S3-compatible object binding with multipart uploads, range reads, and opaque cursors.",
        href: "/services/r2",
      },
      {
        name: "Queues, Workflows & Cron",
        desc: "Batch consumers, dead-letter queues with redrive, multi-step workflows, and cron.",
        href: "/services/queues",
      },
      {
        name: "Cache API & Static Assets",
        desc: "Per-node or deployment-scoped caches.default plus static file serving.",
        href: "/services/cache",
      },
    ],
  },
  {
    title: "Fleet & Hardening (+136 patches)",
    items: [
      {
        name: "Zero-control-plane clustering",
        desc: "S3, Cloudflare R2, Tigris, Google Cloud Storage, and Azure Blob Storage.",
        href: "/guides/run-fleet",
      },
      {
        name: "Staged activation & cello invoke",
        desc: "Upload with --no-activate, run migrations against live bindings, flip atomically.",
        href: "/guides/staged-versions",
      },
      {
        name: "Fail-closed isolation",
        desc: "Declared-binding enforcement, socket ownership tokens, non-dumpable serving process.",
        href: "/project/what-cello-adds/security-hardening",
      },
      {
        name: "Landlock deploys & egress policy",
        desc: "Confined esbuild reads, CELLO_EGRESS=public filtering, operator bearer token.",
        href: "/guides/security",
      },
      {
        name: "OTLP telemetry & S3 cost cuts",
        desc: "OpenTelemetry traces/logs, same-epoch dormant resume, lazy L0 handoffs, s3bench.",
        href: "/project/what-cello-adds/efficiency",
      },
    ],
  },
];

export const TAIL_LEDGER: TailLedgerRow[] = [
  {
    measurement: "Warm resident read (p99)",
    result: "~7 ms",
    condition: "Local SQLite on resident cell, 0 bucket calls (fixed-host measurement)",
  },
  {
    measurement: "Fleet durable write (RPO=0)",
    result: "~25 ms",
    condition: "2+ nodes replicating to follower disks; bucket upload races behind",
  },
  {
    measurement: "Single-node durable write",
    result: "~600 ms",
    condition: "1-node fallback proving each write directly against object storage",
  },
  {
    measurement: "Tail failover recovery",
    result: "~11 s",
    condition: "2 of 10 nodes (4 vCPU, 8 GB) stopped under 10,000 cells + 20,000 WebSockets",
  },
  {
    measurement: "Resident density & cost",
    result: "~1,000 / 8 GB",
    condition: "~$0.05/cell/month on commodity VMs; inactive cells sit in object storage",
  },
  {
    measurement: "Epoch contention stress",
    result: "0 violations",
    condition: "500 concurrent claimants, 5,500 ownership attempts on the same cells",
  },
];

export const VERIFY_STACK = [
  {
    title: "311 / 311 workerd differential tests",
    desc: "Identical Workers and Durable Objects programs run on Cloudflare's workerd and Cello. Bodies, headers, streams, and edge errors must agree.",
    href: "/concepts/testing#run-the-same-program-on-two-runtimes",
    link: "Differential suite",
  },
  {
    title: "TLA+ & hostile-schedule simulation",
    desc: "The sans-I/O coordination protocol is model-checked in TLA+ and driven across millions of seeded schedules with clock drift, CAS races, and mid-await crashes.",
    href: "/concepts/testing#drive-the-protocol-with-hostile-schedules",
    link: "Protocol verification",
  },
  {
    title: "Live VM chaos lab",
    desc: "Every release faces SIGKILL mid-write with local disks deleted, frozen owners, bucket 429 throttling, and full host stops — zero lost acknowledged writes.",
    href: "/concepts/testing#break-live-fleets",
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
    "Cello is an actively maintained continuation of denoland/celld carrying 136 patches: Workers Cache API, fail-closed binding and socket isolation, Landlock-confined deploys, staged activation with cello invoke, OTLP telemetry, per-invocation CPU limits, S3 request-cost cuts, same-epoch dormant resume, and 311 workerd-diff conformance cases.",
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
