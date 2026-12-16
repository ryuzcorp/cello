---
title: KV
description: Store strongly consistent key-value pairs in a namespace cell, with TTLs, metadata, and cello kv CLI tools.
---

KV exposes a key-value store to your Workers via a binding. Cello backs each KV namespace with a Durable Object cell, storing values over 1 MiB in the fleet bucket. See the [Cloudflare KV API docs](https://developers.cloudflare.com/kv/api/).

## Minimal example

Full source: [`examples/kv`](https://github.com/ryuzcorp/cello/tree/main/examples/kv).

<!-- cello-example: kv -->

```jsonc
// wrangler.jsonc
{
  "name": "kv",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "kv_namespaces": [{ "binding": "VALUES", "id": "example-values" }]
}
```

```js
// index.js
export default {
  async fetch(request, env) {
    const key = new URL(request.url).pathname.slice(1);
    if (!key) return new Response("Use /KEY.", { status: 400 });
    if (request.method === "PUT") {
      await env.VALUES.put(key, request.body);
      return new Response(null, { status: 204 });
    }
    if (request.method === "DELETE") {
      await env.VALUES.delete(key);
      return new Response(null, { status: 204 });
    }
    const value = await env.VALUES.get(key);
    return value === null
      ? new Response("Not found.", { status: 404 })
      : new Response(value);
  },
};
```

```sh
cello dev .
curl -X PUT "http://127.0.0.1:9876/greet" --data-binary 'hello-kv'
curl "http://127.0.0.1:9876/greet"   # hello-kv
```

## Supported API

- **`get(key, type)`** — returns `"text"`, `"json"`, `"arrayBuffer"`, or `"stream"` (`null` if missing; unknown types throw Cloudflare's error). Bulk `get` accepts up to 100 keys.
- **`getWithMetadata(key, type)`** — returns value plus stored metadata (missing keys map to `null` in bulk calls).
- **`put(key, value, { expiration, expirationTtl, metadata })`** — accepts strings, `ArrayBuffer`, typed arrays, or `ReadableStream` (drains streams before writing). Both `expiration` and `expirationTtl` must be at least **60 seconds** in the future.
- **`delete(key)`** — removes a key immediately.
- **`list({ prefix, limit, cursor })`** — returns up to `1,000` keys per page in byte order; concurrent writes never skip keys.

### Identity, validation, and limits

- **Identity:** Keyed by `id` (any string; `preview_id` is ignored). Two Workers sharing an `id` share one namespace.
- **Limits:** Key `<= 512` bytes (non-empty; `.` and `..` rejected), value `<= 25 MiB`, metadata `<= 1,024` bytes, bulk `get` `<= 100` keys. Cello rejects violations rather than truncating.
- **Hot keys:** Every KV call dispatches to the namespace cell. Cache hot values in request scope, and use a [Durable Object](/services/durable-objects) for write-heavy counters.

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Consistency | **Strongly consistent.** Reads hit the owning cell directly and never return stale values (Cloudflare KV is eventually consistent). |
| Edge caching | None; `cacheTtl` is a no-op and `cacheStatus` is `null`. |
| Large values (`> 1 MiB`) | Require a fleet bucket; fails without one (`KV large values need a fleet bucket`). |
| Write throughput | Single writer per namespace; split hot workloads across namespaces or Durable Objects. |

## Operate with `cello kv`

Use the `id` from `kv_namespaces` as `NAMESPACE`:

```sh
cello kv put example-values greet --path ./greet.txt --ttl 3600 --bucket "$CELLO_BUCKET"
cello kv get example-values greet --bucket "$CELLO_BUCKET"
cello kv list example-values --bucket "$CELLO_BUCKET"
cello kv bulk put example-values wrangler-export.json --bucket "$CELLO_BUCKET"
```

Also supports `delete`, `info`, `bulk get`, `bulk delete`, `--expiration`, and `--metadata JSON`. Under `cello dev`, namespaces persist in local state with no bucket required.
