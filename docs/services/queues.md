---
title: Queues
description: Send messages from producer Workers and consume them in batches with retries and dead-letter queues.
---

[Queues](https://developers.cloudflare.com/queues/) provides durable producer/consumer messaging. Cello backs each queue with a Durable Object cell, committing every message before `send()` resolves. See the [Cloudflare Queues JS API](https://developers.cloudflare.com/queues/configuration/javascript-apis/).

## Minimal example

Enqueues one job per request; paths ending in `/fail` retry twice and move to the dead-letter queue. Full source: [`examples/queues`](https://github.com/ryuzcorp/cello/tree/main/examples/queues).

<!-- cello-example: queues -->

```jsonc
// wrangler.jsonc
{
  "name": "queues",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "queues": {
    "producers": [{ "binding": "JOBS", "queue": "example-jobs" }],
    "consumers": [
      {
        "queue": "example-jobs",
        "max_batch_size": 10,
        "max_batch_timeout": 5,
        "max_retries": 2,
        "dead_letter_queue": "example-jobs-dead-letter"
      },
      { "queue": "example-jobs-dead-letter" }
    ]
  }
}
```

```js
// index.js
export default {
  async fetch(request, env) {
    const job = {
      path: new URL(request.url).pathname,
      createdAt: new Date().toISOString(),
    };
    await env.JOBS.send(job);
    return Response.json({ queued: job });
  },

  async queue(batch) {
    for (const message of batch.messages) {
      if (batch.queue === "example-jobs-dead-letter") {
        console.log("dead job", message.body);
        message.ack();
        continue;
      }
      if (message.body.path.endsWith("/fail")) {
        message.retry({ delaySeconds: 1 });
        continue;
      }
      console.log("processing job", message.body);
      message.ack();
    }
  },
};
```

## Producer and consumer API

- **Send:** `env.JOBS.send(body, { contentType, delaySeconds })` (`contentType`: `"v8"`, `"json"`, `"text"`, or `"bytes"`) or `sendBatch(messages)` (up to `100` messages / `256,000` bytes). Single message limit: `128,000` bytes; max delay: `86,400` s. Producers may set a default `delivery_delay`.
- **Consume:** Export `queue(batch, env, ctx)`. Only one script may consume a given queue.
- **Settle:** Call `message.ack()`, `message.retry({ delaySeconds })`, `batch.ackAll()`, or `batch.retryAll()` (first call per message wins). Returning cleanly acknowledges unsettled messages; throwing retries them.
- **Config bounds:** `max_batch_size` (`10`, max `100`), `max_batch_timeout` (`5` s, max `60` s), `max_retries` (`3`), `max_concurrency` (max `250`), `retry_delay`, and `dead_letter_queue`.

### Delivery, retries, and backpressure

- **At-least-once, unordered:** `message.id` stays stable across redeliveries—use it as an idempotency key. Cello applies no automatic exponential backoff; compute backoff from `message.attempts`. Messages past `max_retries` move to `dead_letter_queue` (or are deleted if none is set).
- **Producer concurrency:** A queue broker admits up to `256` concurrent producer calls and refuses excess calls with an overload error that producers retry.
- **Isolate memory refusal:** If a consumer isolate lacks `ArrayBuffer` headroom or a stateless slot to run a batch, Cello releases the lease without spending a retry attempt and backs off (1 s doubling to 5 min for a full isolate; from 5 s for an overloaded node). After 6 consecutive refusals (or ~1 minute), further refusals consume attempts so unrunnable batches reach `dead_letter_queue`. See [memory per isolate](/reference/limits#cap-memory-per-isolate).

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Write throughput | Single writer per queue; shard across queues for higher throughput. |
| Retention | Fixed at 4 days (not configurable). |
| Unavailable | Pull consumers, Queues HTTP API, manual consumer attachment, R2 event notifications, and Queue event subscriptions. |

## Operate with `cello queue`

```sh
cello queue info example-jobs --bucket "$CELLO_BUCKET"
cello queue peek example-jobs --bucket "$CELLO_BUCKET"
cello queue pause example-jobs --bucket "$CELLO_BUCKET"
cello queue resume example-jobs --bucket "$CELLO_BUCKET"
cello queue redrive example-jobs-dead-letter --bucket "$CELLO_BUCKET"
cello queue purge example-jobs --force --bucket "$CELLO_BUCKET"
```

`peek` reads up to 10 head messages without consuming them; `redrive` returns up to 100 dead-lettered messages to their source queues. Under `cello dev`, queues deliver locally without a cloud bucket.
