---
title: Static Assets
description: Serve static directories with or without a Worker, supporting _headers, _redirects, SPA routing, and local disk caching.
---

Serve HTML, JS, CSS, and binary assets directly from your deployment—either standalone or paired with a Worker. `cello deploy` deduplicates files by SHA-256 in your fleet bucket, and each node caches served files on local disk.

## Minimal example

Serve `./public` with no Worker needed. Full source: [`examples/static-assets`](https://github.com/ryuzcorp/cello/tree/main/examples/static-assets).

<!-- cello-example: static-assets -->

```jsonc
// wrangler.jsonc
{
  "assets": { "directory": "./public" }
}
```

```sh
cello dev --port 9876
curl http://127.0.0.1:9876/
curl http://127.0.0.1:9876/home
```

![The routing decision for one request: the method test, run_worker_first, the _redirects rules, the html_handling lookup, the pointer re-read after a miss, not_found_handling, and the fall through to the Worker](static-assets-flow.svg)

## Configuration and routing

Allowed keys in `assets` (unknown keys fail deploy):

| Key | Purpose |
| --- | --- |
| `directory` | Path to static files to upload. |
| `binding` | Exposes `env.ASSETS.fetch(input)` to your Worker (`GET`/`HEAD` only; `405` on other methods; always applies `not_found_handling`). |
| `html_handling` | Maps clean URLs to HTML: `auto-trailing-slash` *(default)*, `force-trailing-slash`, `drop-trailing-slash`, or `none`. Non-canonical URLs redirect `307`. |
| `not_found_handling` | `single-page-application` (`200 /index.html`) or `404-page` (`404` nearest `404.html`). With a Worker, applies only to navigation requests. |
| `run_worker_first` | `true` or up to 100 route patterns (`!` prefix excludes; `/` matches root only) sent to the Worker before asset lookup. Not allowed on asset-only projects. |

### Request order

1. Only `GET` and `HEAD` hit static assets (all other methods go straight to the Worker).
2. `run_worker_first` routes matching requests to the Worker first.
3. `_redirects` in the asset directory runs before file lookup (first match wins; `301`/`302`/`303`/`307`/`308` redirect, `200` rewrites internally).
4. `html_handling` resolves files; on a miss, the node re-checks `deploy/current.json` at most once per 5 s to pick up newly deployed assets during rollouts.
5. `not_found_handling` handles misses (or falls through to the Worker; bucket read errors return `502`).

Responses include a strong SHA-256 `ETag` (`If-None-Match` → `304`), `Range` support (`206`/`416`), and default `Cache-Control: public, max-age=0, must-revalidate`. Add long-lived caching for content-hashed assets via `_headers`.

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Compression | No built-in gzip/brotli; enable compression at your ingress proxy. |
| Validators | Supports `If-None-Match` and `If-Range`; no `Last-Modified` or `If-Modified-Since`. |
| Protected headers | `_headers` cannot modify `connection`, `content-length`, or `transfer-encoding`. |
| Rejected inputs | Fails deploy on `.assetsignore`, symlinks, special files, non-UTF-8 or unsafe paths, and `_worker.js`. |
| Limits | Max `20,000` files, `1 GiB` total deployment, `25 MiB` per file (`CELLO_MAX_ASSET_FILE_BYTES`), `100 KiB` per `_headers`/`_redirects`. |

## Operate it

- **Disk cache:** Defaults to `512 MiB` LRU per node (`CELLO_ASSET_CACHE_BYTES`).
- **Per-file cap:** If raising `CELLO_MAX_ASSET_FILE_BYTES` above `25 MiB`, set the same value on the deploy builder and every serving node (requires restart).
