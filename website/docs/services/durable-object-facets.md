---
title: Durable Object Facets
description: Run child actors with isolated SQLite databases inside a parent Durable Object cell.
---

A facet is a child object inside a Durable Object with its own SQLite database. A supervisor Durable Object starts facets from classes loaded via [Dynamic Workers](/services/dynamic-workers) or `ctx.exports`, giving generated or isolated code durable storage without declaring a top-level Durable Object namespace. See the [Cloudflare Durable Object Facets docs](https://developers.cloudflare.com/dynamic-workers/usage/durable-object-facets/).

## Minimal example

Full source: [`examples/facets`](https://github.com/ryuzcorp/cello/tree/main/examples/facets).

<!-- cello-example: facets -->

```jsonc
// wrangler.jsonc
{
  "name": "facets",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "worker_loaders": [{ "binding": "LOADER" }],
  "durable_objects": {
    "bindings": [{ "name": "SUPERVISOR", "class_name": "Supervisor" }]
  },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Supervisor"] }]
}
```

```js
// index.js
import { DurableObject } from "cloudflare:workers";

export class Supervisor extends DurableObject {
  async fetch(request) {
    const worker = this.env.LOADER.get("app-v1", () => ({
      compatibilityDate: "2025-01-01",
      mainModule: "app.js",
      modules: { "app.js": "export class App extends DurableObject { /* ... */ }" },
    }));
    const facet = this.ctx.facets.get("app", () => ({
      class: worker.getDurableObjectClass("App"),
    }));
    return facet.fetch(request);
  }
}
```

## Supported API

- **`ctx.facets.get(name, () => ({ class, id }))`** — starts the named facet if not running and returns a stub supporting `fetch()` and RPC methods. Names cap at `256` bytes and identify the facet's database; facets can nest up to depth `4` (including root).
- **Class sources:** `worker.getDurableObjectClass("App")` from a Worker Loader, or `ctx.exports.App` (with optional `ctx.exports.App({ props })` structured-clone props) for an unmigrated exported `DurableObject` class. Plain `(state, env)` classes answer `fetch()` and require `js_rpc` for RPC.
- **`ctx.facets.abort(name, reason)`** — stops the facet while keeping its SQLite database; calls on the stopped stub throw `reason`.
- **`ctx.facets.delete(name)`** — stops the facet and deletes its database and all descendant facet databases.

## Ownership, transactions, and WebSockets

- **Shared root cell:** Facets have no independent ownership record or epoch. They run on the root cell's node and evict, reset, or migrate together with the root cell. Use separate [Durable Objects](/services/durable-objects) if children need to run across different nodes.
- **Separate SQLite commits:** Each facet commits to its own SQLite database—rolling back a root transaction does not roll back facet writes. Outbound facet effects and replies wait for both the facet's durability stream and the root cell's output gate.
- **WebSockets:** Facets can accept (`WebSocketPair` + `101` returned through the root) or open WebSockets. Facet sockets **do not hibernate**—they keep the root cell resident until closed. `abort()`/`delete()` close sockets with `1001` (no close event on the facet); drains/moves close with `1012`; output-gate failures close with `1011`.

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Class source | Migrated Durable Object classes and DO namespace bindings cannot be used as facet classes. |
| Alarms | Not supported in facets (`storage.setAlarm()` throws); schedule alarms on the root object. |
| WebSockets | No hibernation; `abort()`/`delete()` send `1001` (workerd drops with `1006`). |
| Stubs | Not awaitable, no pipelined property access, and no `clone()`. |

## Operate it

Run locally with `cello dev .`—facet databases live alongside the root cell under `.cello/dev`.
