# Examples

These Wrangler projects demonstrate the Workers platform services that Cello
supports:

- `hello/` — a stateless Worker `fetch` handler
- `static-assets/` — an asset-only website with headers and redirects
- `counter/` — a SQLite-backed Durable Object
- `d1/` — a guestbook on a D1 database
- `r2/` — object reads, writes, and deletes on an R2 bucket
- `kv/` — key reads, writes, and deletes in a KV namespace
- `queues/` — a producer and a consumer, with retries and a dead-letter queue
- `cron/` — a cron trigger that logs each tick
- `workflow/` — a Workflow that builds a report in one durable step
- `dynamic-worker-tails/` — a runtime-loaded Worker with a Tail Worker
- `facets/` — a Durable Object facet over a class the Worker Loader starts
- `container/` — a Durable Object that supervises a container with
  `@cloudflare/containers`; needs `npm install` and a Docker or Podman CLI
- `sandbox/` — the Cloudflare Sandbox SDK: commands, files, and processes
  in a container per sandbox; needs `npm install` and a Docker or Podman CLI
- `wasm/` — a Durable Object counter in Rust, compiled to Wasm with
  [workers-rs](https://github.com/cloudflare/workers-rs); needs a build step
  first (see its [README](wasm/README.md))

Deploy an example from its directory to the same bucket the nodes use:

```sh
cello deploy . --bucket s3://my-cells-bucket
```

The counter example uses the `name` query parameter as the Durable Object
name. It uses `default` when the parameter is absent. Send requests for
different names to demonstrate independent cells:

```sh
curl 'http://127.0.0.1:8080/increment?name=alpha'
curl 'http://127.0.0.1:8080/increment?name=beta'
curl 'http://127.0.0.1:8080/increment?name=alpha'
```

A fleet can place the named cells on different nodes, and each cell keeps an
independent counter.

They are examples, not the complete compatibility test suite.
