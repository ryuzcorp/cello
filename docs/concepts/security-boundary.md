---
title: Security boundary
description: Cello's single-application trust model, runtime cell isolation, cache scoping, and external boundaries.
---

One Cello fleet runs **one trusted application**. Cello trusts your Worker code, your fleet nodes, and your operators. Do not run code from mutually distrusting tenants inside the same fleet.

## What Cello isolates vs. what you protect

| Boundary | Owner | Guarantee |
| --- | --- | --- |
| **Host engine functions** | Cello | Worker code cannot access host functions; `globalThis` exposes no `__`-prefixed internals. Dynamic Workers with `globalOutbound: null` reach only capabilities passed in `env`. |
| **Runtime cells (D1, KV, Queues)** | Cello | Run in a dedicated isolate pool that evaluates no tenant code and holds no tenant bindings, vars, services, or schedules. |
| **Per-cell storage fencing** | Cello | Ownership epochs prevent split-brain writes across nodes. Protects data integrity, not hostile tenant isolation. |
| **Internal listener (`--internal-listen`)** | Operator | Must live on a private network or encrypted overlay (WireGuard, Tailscale) and use `CELLO_OPERATOR_TOKEN`. |
| **Fleet bucket credentials** | Operator | Bucket credentials are root authority over deployments, cell data, leases, and peer secrets. Scope to one fleet bucket. |

See [Harden a node](/guides/security) for listener setup, egress filtering, and operator token configuration.

## Runtime cell isolation

Shared runtime classes—**D1 databases**, **KV namespaces**, and **Queue brokers**—serve every script in the fleet. Cello isolates them in a dedicated runtime isolate pool with an inert entry module:

- No tenant bundle runs in the runtime pool's V8 realm.
- The pool holds no tenant vars, service bindings, loaders, or schedules—only the deployment queue catalog, node identity, generation tag, and the union of compatibility switches.
- **Workflow** and **Cron** cells remain in their declaring script's pool because they execute that script's `run()` and `scheduled()` handlers with its bindings.

## Cache scoping (`CELLO_CACHE_SCOPE`)

By default, the Workers Cache API is isolated **per script**: no script can read, overwrite, or purge another script's cache entries.

Setting `CELLO_CACHE_SCOPE=deployment` at node startup shares `caches.default` and `caches.open(name)` across all scripts in the serving deployment (similar to a single Cloudflare zone):

- Enable it only when every co-hosted script in the deployment trusts the others (any script can read or purge another script's cached responses).
- Worker code cannot change the scope at runtime; an invalid env value prevents node startup.
- Different deployments, different fleets, runtime pools, and dynamically loaded Workers always stay isolated with independent size caps.

See [Cache API](/services/cache) for details and [Limits](/reference/limits) for resource bounds.
