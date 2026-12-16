---
title: Cron Triggers
description: Run scheduled() Worker handlers on a UTC cron schedule, coordinated so each occurrence runs once across the fleet.
---

Cron Triggers invoke your Worker's `scheduled()` handler on a UTC schedule. Cello stores each script's schedule in a reserved [cell](/concepts/durability), ensuring every occurrence executes **once** across your fleet.

## Minimal example

Full source: [`examples/cron`](https://github.com/ryuzcorp/cello/tree/main/examples/cron).

<!-- cello-example: cron -->

```jsonc
// wrangler.jsonc
{
  "triggers": { "crons": ["* * * * *"] }
}
```

```js
// index.js
export default {
  async fetch() {
    return new Response("The cron runs once a minute.\n");
  },
  async scheduled(controller) {
    console.log("cron", controller.scheduledTime);
  },
};
```

```sh
cello dev --logs --port 9876
# Every minute: cell_console: cron <scheduledTime_ms>
```

## Supported API and cron syntax

Export `scheduled(controller, env, ctx)`:

- `controller.cron` — the matched cron expression.
- `controller.scheduledTime` — scheduled occurrence timestamp in milliseconds (stays stable across late runs and retries).
- `controller.noRetry()` — cancels retries for a failed occurrence.
- `ctx.waitUntil(promise)` — extends execution; Cello drains all `waitUntil()` work before starting the next occurrence.

### Cron dialect (UTC, 1-minute resolution)

Declare any number of 5-field expressions (`minute hour day-of-month month day-of-week`) in `triggers.crons`. Weekdays run `1–7` starting Sunday (`1-5` = Sunday–Thursday).

- Supports `*`, values, `a-b` ranges, `a,b` lists, `/n` steps (must not exceed field width), 3-letter names (`JAN`, `MON`), `L`, `L-<n>`, `LW`, `L-<n>W`, `<d>W`, `<dow>L`, and `<dow>#<n>`.
- Restricting both day-of-month and day-of-week forms a union (`0 0 1 * MON` runs on the 1st and every Monday).
- Cello rejects descending ranges (`SAT-SUN`), `*` inside lists (`1,*`), and `triggers.crons` without `main` at deploy time.

### Execution, retries, and downtime

- **Serialized per script:** One occurrence runs at a time per script. Offload slow work to [Queues](/services/queues) or [Workflows](/services/workflows) so long handlers do not delay the next run.
- **Retries:** Failed runs retry after `4 s` with exponential doubling up to 6 failures—stopping immediately if the next scheduled occurrence arrives, if `controller.noRetry()` is called, or if cell ownership moves.
- **After downtime:** Cello executes **one** missed occurrence and skips older ones. Use `controller.scheduledTime` to catch up in app code if needed.

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Strict dialect | Rejects descending ranges (`SAT-SUN`) and `*` in lists (`1,*`). |
| Service-binding targets | `triggers.crons` on a service-binding target never runs (logs a warning); declare crons on the script with `main`. |
| Inspection CLI | No CLI to list or manually trigger crons; watch `cello dev --logs` or production logs. |
