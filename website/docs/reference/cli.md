---
title: CLI reference
description: Every cello subcommand, flag, and exit behavior for running nodes, deploying apps, and operating D1, KV, Queues, and R2.
---

One `cello` binary handles everything: running `cello` with no subcommand starts a node, and every operational task is a subcommand. Fleet subcommands accept `--bucket` (or `CELLO_BUCKET`), `--endpoint` (or `S3_ENDPOINT`), and `--region` (or `AWS_REGION`, default `us-east-1`). Every command writes data to stdout and status messages to stderr.

## Start a node

```sh
cello --bucket s3://YOUR-BUCKET [OPTIONS]
```

| Flag | Effect |
| --- | --- |
| `--bucket s3://\|gs://\|az://NAME[/PREFIX]` | Fleet bucket and prefix. `gs://` and `az://` reject `--endpoint` and ignore `--region`. |
| `--no-deployment` | Serve without a Worker deployment: the node joins the bucket, installs Artifacts and OIDC, and serves the listeners, but never waits for a deployment pointer and runs no Workers. For a dedicated storage node driven over the internal API. Needs `--bucket`; conflicts with `--control-plane`. |
| `--endpoint URL` | S3-compatible endpoint. |
| `--region REGION` | Storage region. |
| `--listen IP:PORT` | Public Worker listener (default `127.0.0.1:8080`; a non-loopback address requires `--internal-listen`). |
| `--internal-listen IP:PORT` | Peer and operator listener (default `127.0.0.1:0`). |
| `--advertise ADDR:PORT` | Peer-reachable `IP:PORT` or `HOST:PORT` (requires `--internal-listen`). |
| `--peer NODE_ID` | Diagnose one node with a signed direct probe. Repeatable. |
| `--json` | Print one JSON object per diagnostic check. |
| `--read-only` | Skip the bucket write probe. |
| `--unsafe-public-advertise` | Permit a literal public IP in `--advertise`. |
| `--trust-forwarded-headers` | Let `X-Forwarded-Host` and `X-Forwarded-Proto` set the scheme and host in `request.url`. |
| `--require-drain-proof` | Make the stop promise durable, portable state: exit `0` only after the required drain, a bucket-sealed (or never-published) node-log record, and a finished local durability shutdown. Anything else exits `4`. See [stop proof](#stop-proof). |
| `--drain-proof-handoff` | With `--require-drain-proof`, accept a Handoff stop as a per-node certificate. Requires the proof flag. A migration stop should use Preserve instead. |
| `-h, --help` | Show the help. |
| `-V, --version` | Show the version. |

`cello diagnose --bucket s3://YOUR-BUCKET [--peer NODE_ID]... [--json] [--read-only]` reads the node leases and probes each live peer. It takes no lease and changes no ownership. Without `--read-only` it also tests the conditional write, which writes and deletes a small object under the `probe/` prefix.

### Stop proof

A graceful stop exits `0` by default even when its deadline cut the drain, so a supervisor cannot read exit `0` as "the bucket holds every acknowledged write". `--require-drain-proof` opts into a stop contract for migration consumers:

- A migration stop is **Preserve**: `POST /shutdown?handoff=preserve` also waits for every connection and WebSocket. `SIGTERM`/`POST /shutdown` is a Handoff that releases cells to successors, so exit 0 there is a per-node statement; strict mode refuses it (exit `4`) unless the invocation also passes `--drain-proof-handoff`. Either way the certificate describes this node, not a fleet-wide quiet snapshot.
- The node-log record in the bucket must be sealed, or this session must never have published one (the record is published before the first acknowledgement, so its absence proves this session acknowledged nothing outside the bucket). A sealed record that also declared retained bundle rows unrecoverable is **not** accepted: those rows have no per-cell copy, so the bucket is not a full snapshot.
- The local durability shutdown must join every admitted task, and no admitted `/invoke` task may still be live: a staged invoke runs detached once its connection is gone, so its permit must be back before the node certifies.

The portable state at exit `0` is the bucket alone, for the writes of this process's session: the per-cell objects under `cells/` plus, when a record was published, `nodes/<node>.json` reading `sealed` (`nodes/<node>.json` can carry `"log": null` when nothing was acknowledged past the bucket). Local files — the replica cache and the clean-reload certificate — are not portable and are never claimed.

Exit `4` means the stop did not prove that contract; the stderr summary names the failed fact (`drained=`, `durability_quiesced=`, `node_log=sealed|no-record|loss-declared|open|no-bucket-durability`, `local_shutdown=`, `invokes_quiet=`). A local-only node (`CELLO_TEST_SCRIPT_PATH` with no bucket, or any ownerless process) always exits `4`: it has no bucket durability to prove. A `SIGKILL`, crash, or self-fence (`3`) is never a success. Without the flag, exit behavior is unchanged.

A durable `log/<session>.bundle-*.loss.json` names acknowledged rows a session declared unrecoverable. This process's own declarations are refused above (`node_log=loss-declared`); declarations left by earlier sessions stay on disk, so a copy is complete except the rows they name.

## Deploy and release

```sh
cello deploy [PROJECT] --bucket NAME [--dry-run] [--no-activate] [--sourcemap PATH] [--read-root DIR]... [--secrets-file PATH] [--config PATH] [--json]
cello versions [SCRIPT] --bucket NAME [--json]
cello activate SCRIPT=VERSION... --bucket NAME [--primary SCRIPT] [--json]
cello discard SCRIPT=VERSION... --bucket NAME [--json]
cello secret list [SCRIPT] [--name SCRIPT] [--script SCRIPT] [--config PATH] --bucket NAME [--json] [--format json|pretty]
cello secret put KEY [--name SCRIPT] [--script SCRIPT] [--config PATH] --bucket NAME [--json]
cello secret delete KEY [--name SCRIPT] [--script SCRIPT] [--config PATH] --bucket NAME [--json]
cello invoke SCRIPT=VERSION... --path PATH --bucket NAME [--target SCRIPT] [--method METHOD] [--header N:V]... [--header-env N=VAR]... [--body TEXT | --body-file PATH] [--json] [--unsafe-public-advertise]
```

`PROJECT` is a directory or a Wrangler config, defaulting to the working directory. `--dry-run` bundles and prints the version without writing; pass `--bucket` or set `CELLO_BUCKET` for the printed version to include secrets inherited from the active deployment (without a bucket it uses explicit `--secrets-file` entries only). `--no-activate` uploads and validates without moving any pointer. `--sourcemap PATH` writes the Worker's source map to a file; the deployed bytes are identical with or without it. `--read-root DIR` (repeatable) names a directory beyond the project that build inputs may come from; only the operator sets it, on the command line. With `--json`, the deployment row carries an `oidc` object (`issuer`, `federated_issuer`, `subject`) when the deployment declares `oidc_tokens` or `federated_credentials` — `null` otherwise — so a host platform can record the workload identity without re-deriving it. See [OIDC credentials](../services/oidc-credentials.md).

`--secrets-file PATH` reads a JSON object of string values or a Wrangler-compatible dotenv file (comments, quotes, and `$VAR`/`${VAR}` expansion from earlier entries and the process environment; use JSON for literals). JSON `null` entries are dropped. Each remaining entry deploys as a `secret_text` binding readable as `env.NAME`; an entry overrides a config `vars` entry of the same name, stops on a collision with any other binding, and inherits unmentioned secrets from the currently active deployment. Values are never printed or included in `--dry-run`/`--json` output or errors, but they are stored in plaintext in every immutable version manifest in the fleet bucket — readable by anyone with bucket read access, including every serving node's credential. Purging a value requires discarding every version that contains it. See [Deploy an application](../guides/deploy.md).

`cello secret list` prints names only from the script's active deployment (resolved as serving resolves it); `put KEY` reads the value from stdin (never argv, trailing whitespace trimmed) and creates and activates a new version adding or updating it; `delete KEY` creates and activates a new version identical to the active one minus that secret binding. `--name` (Wrangler spelling), `--script`, or `--config` selects the script. A deleted or rotated secret remains in older immutable versions and is restored by `cello activate` of an older version; an asset-only deployment drops inherited secrets, so a worker → asset-only → worker sequence does not resurrect them. See [Deploy-time secrets](../guides/deploy.md#deploy-time-secrets).

`versions` lists the immutable deployments in the bucket, marking the serving generation `current`; an optional `SCRIPT` narrows the rows. It then lists every node lease with the deployment that node actually adopted — `stale` when the node is behind the pointer, `unknown` when its lease predates serving reports — so an orchestrator can tell a correct deploy from a stale fleet. `activate` replaces the fleet-wide pointer in one write, so nodes adopt the whole generation at once. Never run `activate` concurrently with another `activate` or `deploy`. `discard` deletes staged versions no pointer names; shared content-addressed objects stay.

`invoke` sends one HTTP request to a staged version on one node, served by that version's code with its declared bindings against the real data. `--body-file -` reads the body from stdin. `--header-env NAME=VAR` sends header `NAME` with the value of environment variable `VAR`, so secrets stay out of `/proc/<pid>/cmdline`. Stdout carries the staged answer body, or the result envelope with `--json`; a non-2xx answer still prints its body, then exits nonzero. See [stage versions](../guides/staged-versions.md).

## Develop locally

```sh
cello dev [PROJECT] [--host IP] [--port PORT] [--logs] [--no-watch] [--watch-ignore GLOB]... [--clean] [--state DIR]
```

`--port` defaults to `9876` (`0` assigns an ephemeral port); `--host` defaults to `127.0.0.1`. `--logs` shows node warning and information logs. `--no-watch` disables rebuilds; `--watch-ignore GLOB` (repeatable) ignores one more project-relative glob. `--clean` deletes the local state before the start. `--state DIR` (or `CELLO_DEV_STATE`) keeps local state in `DIR` instead of `PROJECT/.cello/dev`. A config without a top-level `name` still serves, under a default derived from the project directory; `cello deploy` requires `name`. See [develop locally](../guides/local-dev.md).

## Cells

```sh
cello cell list [CLASS] --bucket NAME [--limit N] [--after CURSOR] [--all] [--json]
cello cell gc --dry-run [CLASS] --bucket NAME [--grace-secs N] [--limit N] [--after CURSOR] [--all] [--json]
```

`cell list` prints one `Class:ID` scope per line (`--json` prints one JSON object per line, marking reserved classes `"reserved": true`). An instance appears after its first event. The listing stops at 1000 instances (`--limit N` changes the page size, `--all` reads everything) and prints the continuation on stderr: pass `--after SCOPE` for the next page.

`cell gc --dry-run` reports, for each cell, the epoch prefixes that epoch GC can delete, their bytes, and the restore base. It writes nothing and exits nonzero at the end if it could not read a cell. `--grace-secs` defaults to `3600`.

## D1

```sh
cello d1 execute DATABASE (--command SQL | --file PATH | --batch) [PROJECT] --bucket NAME [--json]
cello d1 export DATABASE [--output PATH] [--table NAME]... [--no-schema] [--no-data] [PROJECT] --bucket NAME
cello d1 size DATABASE [PROJECT] --bucket NAME [--json]
cello d1 migrations apply DATABASE [PROJECT] --bucket NAME
cello d1 migrations list DATABASE [PROJECT] --bucket NAME
```

`DATABASE` is a `database_name` the project declares in `d1_databases`. `execute` prints a table; `--json` prints one JSON object per row, with keys in SELECT order. `--batch` reads a JSON array of `{"sql", "params"}` from stdin and runs it as one transactional batch (requires `--json`). `export` writes the database as SQL read under one transaction; `--table` (repeatable) exports only those tables with their indexes and triggers. `size` reports the bytes a D1 quota counts, read from the owner's live SQLite; `--json` prints `{"version":1,"bytes":N,"materialized":true}`. Every measurement failure exits non-zero and means *unknown*; the only zero is `"materialized": false`, printed when the bucket holds no ownership record and no LTX for the database, so the read never creates a never-used database. Append `--local` to target the `cello dev` node instead of the fleet; `--local` takes no `--bucket`, needs no top-level `name`, and takes `--state DIR` when the dev node runs with an explicit state directory.

## KV

```sh
cello kv get <namespace-id> <key> [fleet options]
cello kv put <namespace-id> <key> <value> [--path FILE] [--ttl SECONDS] [--expiration SECONDS] [--metadata JSON] [fleet options]
cello kv delete <namespace-id> <key>... [fleet options]
cello kv list <namespace-id> [--prefix P] [--limit N] [--after CURSOR] [--all] [--json]
cello kv info <namespace-id> [fleet options]
cello kv bulk get <namespace-id> [FILE] [fleet options]
cello kv bulk put <namespace-id> FILE [fleet options]
cello kv bulk delete <namespace-id> FILE [fleet options]
```

The namespace id is the `id` from the project's `kv_namespaces` entry, verbatim. `get` writes the value to stdout as bytes. `put --ttl` expires seconds from now (at least 60); `--expiration` expires at an absolute unix time; `--metadata` stores at most 1024 bytes. `list` defaults to 1000 rows with `--limit`, `--after`, `--all`, and `--json` (one JSON object per line). `info` reports live keys, their bytes, and stored rows. Bulk files use Wrangler's format, so an export here imports there too.

## Queues

```sh
cello queue info QUEUE [fleet options]
cello queue peek QUEUE [--limit N] [fleet options]
cello queue purge QUEUE --force [fleet options]
cello queue pause QUEUE [fleet options]
cello queue resume QUEUE [fleet options]
cello queue redrive QUEUE [--limit N] [fleet options]
```

`peek` reads up to 10 head messages without consuming them; `redrive` returns up to 100 dead-lettered messages to their recorded sources. Both accept a limit from 1 through 100. `purge` deletes visible and delayed messages and marks live leases.

## R2

```sh
cello r2 get <bucket-name> <key> [--json] [fleet options]
cello r2 head <bucket-name> <key> [--json] [fleet options]
cello r2 put <bucket-name> <key> --path FILE | --pipe [--metadata JSON] [--content-type VALUE] [--content-language VALUE] [--content-disposition VALUE] [--content-encoding VALUE] [--cache-control VALUE] [--cache-expiry MS] [fleet options]
cello r2 delete <bucket-name> <key>... [fleet options]
cello r2 list <bucket-name> [--prefix P] [--delimiter D] [--cursor C] [--page] [--limit N] [--after CURSOR] [--all] [--json]
```

The bucket name is the `bucket_name` from the project's `r2_buckets` entry, not the binding name. `r2` reads the fleet bucket directly and needs no running node. `get` writes the object to stdout as bytes. A `get` or `head` of an absent key fails with `no object ...`; with `--json` it also prints `{"error":"not_found",...}` first. `delete` of an absent key succeeds. With `--page`, `list` prints one binding-shaped page object; continue a truncated listing with `--cursor`.

## Operator HTTP data-plane API

The same D1, KV, R2, and cell operations the CLIs above perform, over HTTP on the node's internal listener: `/_cello/admin/v1/...`. It exists so a runner (Noite's data workbenches) can call the node directly instead of spawning one `cello` subprocess per statement. Every route requires the operator token (`Authorization: Bearer $CELLO_OPERATOR_TOKEN`, the same gate as every other internal route); the public listener does not serve them. D1 and KV calls dispatch to the owning cell with the operator-ingress marker; R2 and the cell listing read the fleet store directly. Cell replies pass through verbatim — a `D1_ERROR` stays a 400, a refused route stays a 503 — so callers map errors exactly once. `size`, R2, and `cells` need a bucket-backed node and answer 503 without one.

D1 takes a `database_id` (the `database_id` from `d1_databases`, or the `database_name` when no id is set): `POST /d1/query {"database_id","sql","params"?}`, `POST /d1/execute {"database_id","sql"}`, `POST /d1/batch {"database_id","statements":[{"sql","params"?}]}` (32 MiB cap on the document, refused past it before a byte is read — the uploading client sees a reset write, not a 413), `GET /d1/schema?database_id=`, `POST /d1/export {"database_id","tables"?,"no_schema"?,"no_data"?}`, `GET /d1/size?database_id=` (`{"version","bytes","materialized"}`; `materialized:false` reads nothing and creates nothing), `POST /d1/migrations/pending {"database_id","names","table"?}`, `POST /d1/migrations/apply {"database_id","migrations":[{"name","sql"}],"table"?}` (sequential, stops at the first failure).

KV takes the `namespace` id verbatim: `POST /kv/get {"namespace","key"}`, `POST /kv/put {"namespace","key","value_base64","metadata"?,"expiration"?,"expirationTtl"?}`, `POST /kv/delete {"namespace","keys"}`, `POST /kv/list {"namespace","prefix"?,"limit"?,"after"?}` (one page, limit clamped), `GET /kv/info?namespace=`, `POST /kv/bulk-put {"namespace","entries"}`, `POST /kv/bulk-delete {"namespace","keys"}`.

R2 takes `bucket` and `key`: `GET /r2/get?bucket=&key=` (streams the bytes; 404 carries `{"error":"not_found",...}`), `GET /r2/head?bucket=&key=`, `PUT /r2/put?bucket=&key=` (streams the body, capped at the node's ingress bound; metadata via `x-cello-r2-http` / `x-cello-r2-custom` JSON headers), `POST /r2/delete {"bucket","keys"}`, `POST /r2/list {"bucket","prefix"?,"delimiter"?,"limit"?,"cursor"?,"start_after"?}` (one Worker-shaped page).

`GET /cells?class=&limit=&after=&page_token=` lists Durable Object scopes from the fleet bucket (1000 per page default); `class` filters to one class.

## Engine manifest

```sh
cello engine-manifest [--engine docker|podman] [--apparmor]
```

Prints the versioned manifest (`cello-engine/v1`) of every request this node sends the container engine, generated from the same constants and constructors the node uses. The full document covers the `docker`, `podman`, and `podman+apparmor` variants; `--engine docker|podman` prints one variant (`--apparmor` selects the Podman AppArmor shape). Noite vendors this manifest per pinned Cello version, refuses to boot when the running Cello's output differs from the vendored file, re-proves the vendored file in CI against the pinned release, and reports the pin under `sandbox.engineManifest` on `/ready`. See [Engine manifest](./engine-manifest.md).
