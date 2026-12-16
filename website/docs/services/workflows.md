---
title: Workflows
description: Run durable multi-step Workflows backed by cells, with replay-safe steps, sleeps, events, and automatic retries.
---

A Workflow executes durable, multi-step logic that survives restarts and node failures. Cello runs each Workflow instance as its own [Durable Object cell](/concepts/durability).

## Minimal example

Full source: [`examples/workflow`](https://github.com/ryuzcorp/cello/tree/main/examples/workflow).

<!-- cello-example: workflow -->

```jsonc
// wrangler.jsonc
{
  "workflows": [
    { "binding": "REPORTS", "name": "report-builder", "class_name": "ReportBuilder" }
  ]
}
```

```js
// index.js
import { WorkflowEntrypoint } from "cloudflare:workers";

export class ReportBuilder extends WorkflowEntrypoint {
  async run(event, step) {
    return await step.do("build report", async () => {
      const response = await fetch(event.payload.url);
      if (!response.ok) throw new Error(`source answered ${response.status}`);
      const text = await response.text();
      return { bytes: text.length };
    });
  }
}

// Trigger and inspect from a fetch handler:
const instance = await env.REPORTS.create({ params: { url: "https://example.com" } });
const status = await env.REPORTS.get(instance.id).status();
```

## Supported API

- **Entrypoint:** Extend `WorkflowEntrypoint` and implement `run(event, step)`. `event.payload` holds input params, and the returned value becomes `status().output`. Each Workflow class is also available via `ctx.exports.<ClassName>` (two Workflows cannot share a class name).
- **Steps:**
  - `step.do(name, [options], callback)` — runs a durable step with automatic retries (default: `5` retries, `10 s` delay, exponential backoff, `10 min` per-attempt timeout).
  - `step.sleep(name, duration)` / `step.sleepUntil(name, timestamp)` — pauses until a deadline.
  - `step.waitForEvent(name, options)` — pauses until a matching event arrives (24-hour default timeout; early events buffer).
- **Binding methods:** `create()`, `createBatch()`, `get(id)`, and `deleteBatch()` (returns `{ deleted, errors }`; absent/malformed IDs report per-item error `10400`).
- **Instance methods:** `status()` (`{ status, error, output }`), `sendEvent()`, `pause()`, `resume()`, `restart()`, `terminate()`, and `delete()`. Events sent to `complete`/`errored`/`terminated` instances succeed and drop; events sent to `paused` instances buffer until `resume()`.

### Replay, budgets, and hibernation

- **Deterministic replay:** On each wakeup, Cello re-executes `run()` from the top and returns cached results for completed steps. Put every side effect and non-deterministic value inside `step.do()`, and keep step callbacks idempotent (see Cloudflare's [rules of Workflows](https://developers.cloudflare.com/workflows/build/rules-of-workflows/)).
- **Non-step work:** Code awaited outside a step fails the instance if it stalls `run()` for more than **60 seconds**.
- **Handler budget:** If total steps exceed `CELLO_HANDLER_BUDGET_S`, completed steps commit, the drive exits cleanly without consuming alarm retries, and the next replay continues where it left off. A single step longer than the budget never finishes.
- **Hibernation:** Waiting instances (`sleep`, `waitForEvent`, retry backoff) drop their isolate and hibernate whenever the next deadline is further away than `CELLO_ALARM_RESIDENT_MS` (default 1 hour). Ownership moves preserve all deadlines.

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Retention | Default and maximum retention for completed/failed instances is **30 days**. |
| Payload limits | Step results, event payloads, and workflow params each cap at **1 MiB**. |
| Placement | `locationHint` values are accepted, but fleet ownership chooses node placement. |
| Stricter validation | `sendEvent()` requires a valid `type`, `createBatch()` requires objects, and `restart()` rejects unknown options. |
| Unavailable | Rollbacks, sensitive or `ReadableStream` step results, `schedules`/`limits`/cross-script `script_name`, Workflows REST API, and CLI commands (drive via bindings). |

## Operate it

Manage instances through Worker bindings in `cello dev` or production. Tune `CELLO_HANDLER_BUDGET_S` and `CELLO_ALARM_RESIDENT_MS` identically across all fleet nodes.
