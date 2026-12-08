export interface ProofMetric {
  value: string;
  label: string;
  desc: string;
  href: string;
  linkLabel: string;
}

export interface UseCaseItem {
  id: string;
  tabLabel: string;
  tag: string;
  title: string;
  summary: string;
  bullets: string[];
  filename: string;
  code: string;
  href: string;
  linkLabel: string;
}

export interface CompareRow {
  dimension: string;
  cello: string;
  cloudflare: string;
  diy: string;
}

export const PROOF_METRICS: ProofMetric[] = [
  {
    value: "~1.1 ms",
    label: "p50 warm local reads",
    desc: "Resident cells answer from local SQLite with zero bucket calls (p99 ~7 ms).",
    href: "/concepts/testing#read-the-numbers-we-trust",
    linkLabel: "Read the benchmarks",
  },
  {
    value: "~25 ms",
    label: "Fleet-replicated durable writes",
    desc: "Two or more nodes fsync writes to peer disks while bucket uploads race behind.",
    href: "/concepts/durability",
    linkLabel: "Durability contract",
  },
  {
    value: "~$0.05",
    label: "Per resident cell / month",
    desc: "~1,000 resident cells per 8 GB node; inactive cells sit in object storage.",
    href: "/guides/run-fleet",
    linkLabel: "Fleet sizing",
  },
  {
    value: "311 / 311",
    label: "workerd differential cases",
    desc: "Same Workers & DO programs run on Cloudflare workerd and Cello — all matching.",
    href: "/concepts/testing",
    linkLabel: "How Cello is tested",
  },
];

export const USE_CASES: UseCaseItem[] = [
  {
    id: "agents",
    tabLabel: "AI Agents",
    tag: "Per-agent memory & turns",
    title: "One cell per agent session",
    summary:
      "Give every coding agent, workflow run, or user thread its own SQLite scratchpad and turn lock. Alarms wake long-running tasks on schedule, and idle agents cost almost nothing in S3.",
    bullets: [
      "Private SQLite table holds tool history and checkpoints across restarts.",
      "Single-writer ownership serializes turns without external distributed locks.",
      "setAlarm() resumes dormant agents on any healthy node in the fleet.",
    ],
    filename: "src/agent-session.js",
    code: `export class AgentSession {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
    this.storage = ctx.storage;
    this.sql.exec(\`CREATE TABLE IF NOT EXISTS steps (
      id INTEGER PRIMARY KEY, role TEXT, body TEXT
    )\`);
  }

  async fetch(request) {
    const { role, body, wakeInMs } = await request.json();
    this.sql.exec("INSERT INTO steps (role, body) VALUES (?, ?)", role, body);
    if (wakeInMs) await this.storage.setAlarm(Date.now() + wakeInMs);
    return Response.json({ steps: this.sql.exec("SELECT * FROM steps").toArray() });
  }

  async alarm() {
    // Runs durably even if the original node was killed.
  }
}`,
    href: "/services/durable-objects",
    linkLabel: "Durable Objects guide",
  },
  {
    id: "rooms",
    tabLabel: "Multiplayer & Chat",
    tag: "WebSocket hibernation",
    title: "Rooms that hold thousands of sockets",
    summary:
      "Route every player or collaborator in room-42 to one cell. Broadcast messages in memory at local latency, persist history in SQLite, and hibernate idle sockets without dropping connections.",
    bullets: [
      "10 small nodes (4 vCPU, 8 GB) held 10,000 cells and 20,000 WebSockets.",
      "Pre-accept serializeAttachment() survives hibernation and deployments.",
      "Lose a node and another takes over room-42 with every acknowledged message.",
    ],
    filename: "src/chat-room.js",
    code: `export class ChatRoom {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    server.serializeAttachment({ joinedAt: Date.now() });
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    this.ctx.storage.sql.exec("INSERT INTO messages (body) VALUES (?)", String(message));
    for (const peer of this.ctx.getWebSockets()) {
      peer.send(message);
    }
  }
}`,
    href: "/services/durable-objects",
    linkLabel: "WebSocket hibernation docs",
  },
  {
    id: "tenants",
    tabLabel: "Per-Tenant SaaS",
    tag: "Database-per-tenant",
    title: "Isolate every workspace by construction",
    summary:
      "Stop writing WHERE tenant_id = ? across one shared database. Address each customer workspace with idFromName(orgId) and give them a dedicated SQLite file replicated to your own bucket.",
    bullets: [
      "Zero noisy-neighbor lock contention across customer databases.",
      "Data stays in your own AWS, GCP, Azure, or EU S3-compatible bucket.",
      "Hot tenants stay resident in RAM; dormant workspaces evict to object storage.",
    ],
    filename: "src/workspace.js",
    code: `export class Workspace {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS items (id TEXT PRIMARY KEY, title TEXT)");
  }

  async fetch(request) {
    if (request.method === "POST") {
      const { id, title } = await request.json();
      this.sql.exec("INSERT OR REPLACE INTO items VALUES (?, ?)", id, title);
    }
    return Response.json(this.sql.exec("SELECT * FROM items").toArray());
  }
}

export default {
  fetch(request, env) {
    const org = request.headers.get("x-org-id") ?? "acme";
    return env.WORKSPACE.getByName(org).fetch(request);
  },
};`,
    href: "/guides/run-fleet",
    linkLabel: "Run a production fleet",
  },
  {
    id: "wrangler",
    tabLabel: "Existing Wrangler App",
    tag: "Drop-in config",
    title: "Bring the wrangler.jsonc you already have",
    summary:
      "Cello reads standard Wrangler config for Workers, Durable Objects, SQLite migrations, D1, KV, R2, Queues, Workflows, Cron Triggers, and static assets. Unsupported keys fail loudly at deploy time.",
    bullets: [
      "Run cello dev locally with persistent SQLite — no Docker or cloud bucket.",
      "Deploy to any bucket with cello deploy . --bucket s3://ledger.",
      "Stage versions with --no-activate, run migrations via cello invoke, then flip.",
    ],
    filename: "wrangler.jsonc",
    code: `{
  "name": "my-workers-app",
  "main": "src/index.js",
  "compatibility_date": "2026-11-24",
  "limits": { "cpu_ms": 30000 },
  "durable_objects": {
    "bindings": [{ "name": "ROOM", "class_name": "ChatRoom" }]
  },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["ChatRoom"] }],
  "d1_databases": [{ "binding": "DB", "database_name": "app" }],
  "kv_namespaces": [{ "binding": "CACHE", "id": "cache" }],
  "r2_buckets": [{ "binding": "FILES", "bucket_name": "uploads" }]
}`,
    href: "/reference/cloudflare-compat",
    linkLabel: "Full compatibility matrix",
  },
];

export const PLATFORM_SPECS: Array<[string, string]> = [
  [
    "Durable Objects & SQLite",
    "Single-writer actors with ctx.storage.sql, KV storage, transactions, alarms, and facets.",
  ],
  [
    "WebSocket hibernation",
    "Hold thousands of idle connections per node and resume cells cleanly on incoming frames.",
  ],
  [
    "Workers, RPC & Loaders",
    "V8 isolates with cross-isolate RPC stubs and streams, env.LOADER, and per-invocation CPU limits.",
  ],
  [
    "D1, KV & R2 bindings",
    "Shared SQLite databases, key-value namespaces, and S3-compatible object storage bindings.",
  ],
  [
    "Queues, Workflows & Cron",
    "Durable multi-step workflows, dead-letter queues with redrive, and cron schedules.",
  ],
  [
    "Cache API & Static Assets",
    "Per-node or deployment-scoped caches.default plus static asset serving with index routing.",
  ],
  [
    "RPO=0 output gate",
    "Responses wait until peer disks or the bucket prove every revealed write durable.",
  ],
  [
    "Any qualified bucket",
    "Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage, and Azure Blob Storage.",
  ],
  [
    "Staged activation & invoke",
    "Upload with --no-activate, run migrations via cello invoke, and switch versions atomically.",
  ],
  [
    "Production hardening",
    "Fail-closed binding isolation, Landlock-confined deploys, egress policy, and operator tokens.",
  ],
  [
    "OTLP telemetry & versions",
    "OpenTelemetry traces and logs plus cello versions reporting what every node serves.",
  ],
  [
    "136 patches past celld",
    "Active continuation of denoland/celld with S3 cost cuts, Cache API, and security hardening.",
  ],
];

export const COMPARE_ROWS: CompareRow[] = [
  {
    dimension: "Where it runs",
    cello: "Any Linux amd64/arm64 VM, bare metal, Kubernetes, or private VPC",
    cloudflare: "Cloudflare global network only",
    diy: "Your own servers",
  },
  {
    dimension: "Control plane",
    cello: "None — conditional writes to one object bucket",
    cloudflare: "Managed proprietary control plane",
    diy: "etcd / ZooKeeper / Raft + Redis + primary DB",
  },
  {
    dimension: "Data residency & lock-in",
    cello: "Your S3, R2, GCS, Tigris, or Azure bucket; Apache-2.0",
    cloudflare: "Proprietary runtime and billing model",
    diy: "You own the stack, and every failure mode",
  },
  {
    dimension: "Idle actor cost",
    cello: "Inactive cells live as objects in your bucket (~$0.05/mo resident)",
    cloudflare: "Per-request + duration + storage billing",
    diy: "Always-on cluster memory & database connections",
  },
  {
    dimension: "Workers & DO API",
    cello: "Drop-in wrangler.jsonc; 311/311 workerd-diff cases passing",
    cloudflare: "Native reference implementation",
    diy: "Custom actor framework & bespoke client SDKs",
  },
  {
    dimension: "Correctness bar",
    cello: "TLA+ spec, millions of sim schedules, live SIGKILL fleet lab",
    cloudflare: "Closed-source production fleet",
    diy: "Whatever your team writes and maintains",
  },
];

export const VERIFICATION_PILLARS = [
  {
    title: "311 workerd differential tests",
    text: "The exact same Workers and Durable Objects programs run on Cloudflare's workerd and on Cello. Outputs, headers, streams, and edge errors must agree.",
    href: "/concepts/testing#run-the-same-program-on-two-runtimes",
    linkLabel: "Differential testing",
  },
  {
    title: "TLA+ & hostile-schedule simulation",
    text: "The sans-I/O coordination core is specified in TLA+ and driven across millions of seeded schedules with clock drift, CAS races, and mid-await crashes.",
    href: "/concepts/testing#drive-the-protocol-with-hostile-schedules",
    linkLabel: "Protocol verification",
  },
  {
    title: "Fault-injected live VM lab",
    text: "Every release faces SIGKILL mid-write, frozen owners, bucket 429 throttling, and full host stops against real object storage — zero lost acknowledged writes.",
    href: "/concepts/testing#break-live-fleets",
    linkLabel: "Chaos test scenarios",
  },
];

export const FAQ_ITEMS: Array<[string, string]> = [
  [
    "How does Cello avoid split-brain without etcd or Raft?",
    "Every cell has an ownership record in your bucket carrying a monotonic fencing epoch. A node claims a cell with a conditional PUT (If-None-Match / If-Match), and every activation advances the epoch prefix. A partitioned owner loses its lease, self-fences, and can never acknowledge a write past its epoch.",
  ],
  [
    "How does Cello differ from upstream denoland/celld?",
    "Cello is a renamed continuation of denoland/celld carrying 136 patches: the Workers Cache API, fail-closed binding and socket isolation, Landlock-confined deploys, staged activation with cello invoke, OTLP telemetry, CPU limits, S3 request-cost optimizations, and 311 workerd-diff conformance cases.",
  ],
  [
    "Which object stores work — and which do not?",
    "Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage, and Azure Blob Storage are qualified. Backblaze B2, Hetzner Object Storage, and DigitalOcean Spaces lack the required conditional writes. Every node runs cello diagnose's conditional-write and ranged-read check before serving.",
  ],
  [
    "Can I move an existing Cloudflare Workers app over?",
    "Yes, if your app uses supported bindings: Workers, Durable Objects (SQLite & KV), Facets, D1, KV, R2, Queues, Workflows, Cron Triggers, Cache, Dynamic Workers, and static assets. Unsupported bindings like Workers AI, Vectorize, Hyperdrive, and Email Workers fail loudly at deploy time.",
  ],
  [
    "What are the honest operational limits today?",
    "One application per fleet, Linux amd64/arm64 hosts only, and TLS terminates at your own ingress proxy (peer traffic runs over your private network or encrypted overlay). Every limitation is written down up front in the Limits reference.",
  ],
  [
    "What is the license, and can I upgrade from celld?",
    "Apache-2.0 — no enterprise clustering paywall or source-available restrictions. Cello reads celld-written buckets: stop all celld nodes first (mixed fleets are unsupported), rename CELLD_* environment variables to CELLO_*, and start Cello.",
  ],
];
