export interface BindingCardItem {
  name: string;
  desc: string;
  api: string;
  href: string;
}

export interface TailKpiItem {
  value: string;
  label: string;
  sub: string;
}

export const BINDING_CARDS: BindingCardItem[] = [
  {
    name: "Durable Objects",
    desc: "Single-writer actors with private SQLite, KV storage, alarms, and hibernatable WebSockets.",
    api: "env.ROOM.getByName(id)",
    href: "/services/durable-objects",
  },
  {
    name: "Workers & RPC",
    desc: "Stateless V8 isolates, cross-isolate RPC stubs and streams, and per-invocation CPU caps.",
    api: "export default { fetch }",
    href: "/services/workers",
  },
  {
    name: "D1 Databases",
    desc: "Shared SQLite databases with prepared statements, batches, and Wrangler-compatible CLI output.",
    api: "env.DB.prepare(sql).all()",
    href: "/services/d1",
  },
  {
    name: "KV Namespaces",
    desc: "Key-value storage backed by dedicated runtime cells with expiration and cursor listing.",
    api: "env.KV.get(key, 'json')",
    href: "/services/kv",
  },
  {
    name: "R2 Object Storage",
    desc: "S3-compatible object binding supporting multipart uploads, range reads, and opaque cursors.",
    api: "env.FILES.put(key, body)",
    href: "/services/r2",
  },
  {
    name: "Queues & DLQ",
    desc: "Durable message queues with batch consumers, bounded retries, dead-letter queues, and redrive.",
    api: "env.JOBS.send(payload)",
    href: "/services/queues",
  },
  {
    name: "Workflows & Cron",
    desc: "Multi-step durable workflows and scheduled cron triggers backed by persistent wake entries.",
    api: "env.FLOW.create(opts)",
    href: "/services/workflows",
  },
  {
    name: "Cache & Static Assets",
    desc: "Per-node or deployment-scoped Workers Cache API plus static asset serving and Facets.",
    api: "caches.default.match(req)",
    href: "/services/cache",
  },
];

export const TAIL_KPIS: TailKpiItem[] = [
  {
    value: "~7 ms",
    label: "p99 warm resident read",
    sub: "Local SQLite read on a resident cell with zero bucket requests (fixed-host measurement).",
  },
  {
    value: "~25 ms",
    label: "Fleet durable write (RPO=0)",
    sub: "Follower disk fsync across 2+ nodes while object-store uploads race behind.",
  },
  {
    value: "~11 s",
    label: "Tail failover recovery",
    sub: "2 of 10 small nodes (4 vCPU, 8 GB) stopped under 10,000 cells and 20,000 WebSockets.",
  },
  {
    value: "311 / 311",
    label: "workerd differential cases",
    sub: "Same Workers and Durable Objects programs run on Cloudflare workerd and Cello.",
  },
];

export const VERIFY_PILLARS = [
  {
    title: "TLA+ formal specification",
    desc: "The ownership and fencing protocol is model-checked in TLA+ across every reachable state. Past bugs remain pinned as regression counterexamples.",
    href: "/concepts/testing#check-every-reachable-state",
    link: "TLA+ model checking",
  },
  {
    title: "Deterministic fault simulation",
    desc: "The sans-I/O coordination core runs across millions of seeded hostile schedules injecting clock drift, CAS races, lost responses, and mid-await crashes.",
    href: "/concepts/testing#drive-the-protocol-with-hostile-schedules",
    link: "Deterministic simulation",
  },
  {
    title: "Live VM chaos lab",
    desc: "Every release faces SIGKILL mid-write with local disks deleted, frozen owners, bucket 429 throttling, and provider host stops — zero lost acknowledged writes.",
    href: "/concepts/testing#break-live-fleets",
    link: "Live fleet fault tests",
  },
];

export const FAQ_ITEMS: Array<[string, string]> = [
  [
    "How does Cello prevent split-brain without etcd, ZooKeeper, or Raft?",
    "Every cell has one ownership record (cells/<id>/own.json) in your bucket carrying a monotonic fencing epoch. A node claims ownership with a conditional PUT (If-None-Match / If-Match), and every activation advances the epoch prefix. A partitioned owner loses its lease, self-fences, and cannot acknowledge writes past its epoch.",
  ],
  [
    "What does Cello add over upstream denoland/celld?",
    "Cello is a renamed continuation of denoland/celld carrying 136 patches: the Workers Cache API, fail-closed binding and socket isolation, Landlock-confined deploys, staged activation with cello invoke, OTLP telemetry, per-invocation CPU limits, S3 request-cost optimizations, same-epoch dormant resume, and 311 workerd-diff conformance cases.",
  ],
  [
    "Which object stores are qualified — and which fail?",
    "Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage, and Azure Blob Storage pass the conditional-write and ranged-read contract. Backblaze B2, Hetzner Object Storage, and DigitalOcean Spaces do not implement the required conditional writes. Every node runs cello diagnose's storage check automatically before serving.",
  ],
  [
    "What are the honest operational limits today?",
    "One application per fleet, Linux amd64/arm64 hosts only, and TLS terminates outside Cello at your own ingress proxy (peer traffic runs over your private network or encrypted overlay). Unsupported Cloudflare bindings — Workers AI, Vectorize, Hyperdrive, Browser Rendering, Email Workers — fail loudly at deploy time.",
  ],
  [
    "What does an idle cell cost, and how many fit on one machine?",
    "Inactive cells exist only as objects in your bucket, costing zero RAM or CPU. One 8 GB Linux node holds roughly 1,000 resident cells (about $0.05/cell/month on commodity VMs). Ten 4 vCPU / 8 GB nodes held 10,000 resident cells and 20,000 concurrent WebSockets in fleet testing.",
  ],
  [
    "What license is Cello under, and can I migrate from celld?",
    "Apache-2.0 — no enterprise clustering paywall or source-available restrictions. Cello reads celld-written buckets directly: stop all celld nodes first (mixed fleets are unsupported), rename CELLD_* environment variables to CELLO_*, and start Cello.",
  ],
];
