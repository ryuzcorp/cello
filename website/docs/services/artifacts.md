---
title: Artifacts
description: Manage Git repositories through a Cloudflare Artifacts-compatible Workers binding and serve them over Git smart HTTP from your fleet bucket.
---

<!-- Copyright 2026 Ryuz Corp. Apache-2.0 license. -->
<!-- Artifacts Workers binding, repository lifecycle, tokens, content reads and Git smart HTTP. -->

An `artifacts` binding gives a Worker the Cloudflare Artifacts Workers API.
Repositories, commit history and objects live in the fleet bucket under
`artifacts/`; Git smart HTTP is served from the same origin at
`/git/<namespace>/<repo>.git`. Git storage uses `git`'s compare-and-swap
WAL, so a push is durable before the client sees success.

Every Artifacts call requires a configured fleet bucket (or `cello dev`'s
local store).

## Minimal example

```jsonc
// wrangler.jsonc
{
  "name": "artifacts-demo",
  "main": "index.js",
  "compatibility_date": "2026-12-19",
  "artifacts": [{ "binding": "ARTIFACTS", "namespace": "default" }]
}
```

```js
// index.js
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/repos") {
      const created = await env.ARTIFACTS.create("starter-repo", {
        description: "Created from a Worker",
        setDefaultBranch: "main",
      });
      return Response.json({
        name: created.name,
        remote: created.remote,
        token: created.token,
      });
    }
    if (url.pathname === "/read") {
      using repo = await env.ARTIFACTS.get("starter-repo");
      const file = await repo.readFile({ ref: "main", path: "README.md" });
      if (file === null) return new Response("Not found", { status: 404 });
      return new Response(file, {
        headers: { "content-type": file.type },
      });
    }
    return Response.json(await env.ARTIFACTS.list());
  },
};
```

Push to the returned remote with a write token:

```sh
git -c http.extraHeader="Authorization: Bearer $TOKEN" push origin main
```

The remote origin defaults to the node's public listener. Behind a reverse
proxy, set `CELLO_ARTIFACTS_URL` (for example `https://artifacts.example.com`)
so returned `remote` values use the public origin.

## Supported API

`env.ARTIFACTS` implements the Artifacts Workers binding namespace methods:

- `create(name, opts?)` — creates a repository and returns its metadata and an
  initial write token (`token`, `remote`, `defaultBranch`). `opts` accepts
  `description`, `readOnly`, and `setDefaultBranch`.
- `get(name)` — returns a disposable `ArtifactsRepo` capability.
- `list({ limit?, cursor? })` — lists repositories in the namespace. Entries
  include `status` (`ready`, `importing`, or `forking`).
- `import({ source, target })` — imports a public HTTPS Git repository
  (`source.url`, optional `source.branch` and `source.depth`).
- `delete(name)` — deletes a repository and its Git objects. Deleting then
  recreating a name starts a completely fresh repository: the new incarnation
  never serves objects, refs, or mirrors left over from the deleted one.

The repository capability implements:

- `info()` — fresh repository metadata.
- `createToken(scope?, ttl?)`, `listTokens()`, `revokeToken(tokenOrId)` —
  repo-scoped `read` or `write` tokens. TTL is 60 to 31,536,000 seconds
  (default 86,400).
- `fork(name, { description?, readOnly?, defaultBranchOnly? })` — copies a
  repository (the default branch only by default).
- `log({ ref?, limit?, offset? })` — first-parent commit history, newest first.
- `listRefs({ prefix?, limit?, cursor? })` — symbolic `HEAD` and refs in UTF-8
  order, with `peeledHash` for annotated tags.
- `readCommit(hash)`, `readTree(hashOrOpts)` (including recursive listings with
  cursor pagination and `maxDepth`), `readBlob(hash)`, and
  `readFile({ ref, path })`. `readBlob` and `readFile` return `Blob` values.

Repository handles support `using` (`Symbol.dispose` and `Symbol.asyncDispose`).

## Git protocol

A repository's `remote` is an ordinary Git smart-HTTP endpoint:

- `read` tokens allow clone, fetch, and pull.
- `write` tokens allow the same plus push.
- Tokens are repo-scoped and can be revoked; an expired token is refused.
- A `readOnly` repository refuses pushes even with a write token.
- Smart-HTTP request bodies are capped at 32 MiB; larger pushes must arrive
  over several smaller pushes.
- Missing, unknown, and not-yet-ready repositories answer unauthenticated
  requests with the same `401` as a wrong token, so repository names cannot
  be probed.

Use the exact remote returned by `create`, `get`/`info`, `import`, or `fork`:

```sh
git -c http.extraHeader="Authorization: Bearer $TOKEN" clone "$REMOTE" repo
```

## Host control API

A host platform (a runner on another machine) cannot hold a Workers binding,
so the node exposes the same operations over HTTP on its **internal
listener** — never on the public one — at
`/_cello/artifacts/v1/...`. Every route requires the operator token
(`CELLO_OPERATOR_TOKEN`, Bearer), exactly like the rest of the internal
listener. Responses reuse the binding's camelCase JSON shapes and its
`{code, message, numericCode}` error codes; statuses are `201` for creates,
`409` for an existing name or a bundle aimed at a non-empty repository,
`404` for an unknown repository, `400` for bad input, and `503`
(`UNAVAILABLE`) when the node has no Artifacts service (for example a
bucketless `cello dev`).

- `POST /_cello/artifacts/v1/namespaces/{ns}/repos`
  `{name, description?, readOnly?, defaultBranch?}` — create (`201`).
- `GET .../repos?limit&cursor` — list. `GET .../repos/{name}` — info.
  `DELETE .../repos/{name}` — delete (returns `true`/`false`).
- `POST .../repos/{name}/fork` `{target, description?, readOnly?,
  defaultBranchOnly?}` — fork (`201`).
- `POST .../repos/{name}/import-bundle` — raw git bundle bytes
  (`Content-Type: application/octet-stream`, streamed to disk, capped at
  1 GiB). Creates the repository, or fills one that exists but has no refs
  yet (`201` created, `200` filled, `409` when it already has commits).
- `POST .../repos/{name}/tokens` `{scope?, ttl?}` — mint (`201`).
  `GET .../repos/{name}/tokens` — list. `DELETE
  .../repos/{name}/tokens/{id}` — revoke (the token or its id,
  percent-encoded).
- `GET .../repos/{name}/refs?prefix&limit&cursor`,
  `GET .../repos/{name}/log?ref&limit&offset`,
  `GET .../repos/{name}/commits/{sha}`,
  `GET .../repos/{name}/tree?ref&path&recursive&limit&maxDepth&cursor`
  (or `?hash=` for one object),
  `GET .../repos/{name}/blobs/{sha}`,
  `GET .../repos/{name}/file?ref&path` — content reads with the binding's
  caps and shapes.

The operator token also unlocks smart-HTTP directly: on `/git/...` it is
accepted as `Bearer <token>` or as an HTTP Basic password (any username),
granting fetch and push on any ready repository, including read-only ones.
Unknown repositories still answer `401`, so the operator spelling leaks
nothing. Push bodies are capped at 32 MiB by default and configurable with
`CELLO_ARTIFACTS_MAX_PUSH_BYTES` (bytes, `1 MiB`–`1 GiB`; a bad value
refuses the boot).

Operator pushes carry a per-request push policy in
`X-Artifacts-Push-Policy`: `fast-forward` (or an absent header) pins create
plus fast-forward-only updates (no non-fast-forward, no deletes); `any`
grants admin semantics (force updates and deletions allowed) for hosts that
authorized the operation themselves. The header is ignored for minted-token
pushes. Refusals travel the standard report-status path (`ng <ref>
<reason>` per ref), and an unknown value fails the push with `400`.

## Push webhooks

Set `CELLO_ARTIFACTS_WEBHOOK_URL` (and `CELLO_ARTIFACTS_WEBHOOK_SECRET`;
one without the other refuses the boot) and the node POSTs every ref
change, per repository incarnation, to that URL. Delivery is at-least-once:
a durable cursor in the bucket advances only on a `2xx`, so a crash replays
from the cursor and receivers dedupe on `dedupKey`. Each POST carries one
batch:

```jsonc
{
  "events": [
    {
      "event": "ref.updated", // or "ref.created" | "ref.deleted"
      "namespace": "default",
      "repo": "my-repo",
      "repoId": "repo_<24 hex>",
      "ref": "refs/heads/main",
      "refType": "branch", // or "tag" | "other"
      "action": "update", // or "create" | "delete"
      "oldSha": "abc…", // null for creates
      "newSha": "def…", // null for deletes
      "seq": 12,
      "dedupKey": "<hex sha256>",
      "pusher": "operator",
      "correlationId": "…",
    },
  ],
  "delivery": "<hex sha256 of the exact body>",
  "fromSeq": 11,
  "cursor": 12,
}
```

Headers on every delivery: `X-Artifacts-Signature:
sha256=<hex HMAC-SHA256 of the exact body, keyed with the secret>`,
`X-Artifacts-Delivery: <hex SHA-256 of the body>` (stable across retries),
`Content-Type: application/json`. Repository creates and deletes announce
themselves best-effort (no cursor) as `{"event":
"repository.created"|"repository.deleted", "namespace", "repo", "repoId"}`.
One node normally runs the pump; with several nodes sharing the bucket each
delivers, so receivers must dedupe regardless.

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Remote origin | `remote` uses this node's origin (`CELLO_ARTIFACTS_URL` or the public listener) instead of `artifacts.cloudflare.net`. |
| Namespaces | Namespaces are created implicitly by the first repository; there is no namespace control plane or jurisdiction setting. |
| Imports | HTTPS only, public hosts only, and no credentials in the source URL. Shallow clones by `depth` are supported (`1`–`100`). The server refuses imports on git older than 2.37 (which cannot pin DNS), kills clones whose scratch space passes 1 GiB, and runs at most 2 imports at once. Import failures return generic error codes without remote details. |
| Token format | Cello tokens look like `art_v2_x_<secret>?expires=<unix>`; treat them as opaque. |
| Lifecycle status | `create`, `import`, and `fork` finish before returning. While an operation is in flight, `get` reports `CREATE_IN_PROGRESS`, `IMPORT_IN_PROGRESS`, or `FORK_IN_PROGRESS`, and `list` reports `importing` or `forking`. |
| Control plane and browser `/content` routes | Operator host control API on the internal listener (see above); no browser `/content` routes. |
| Repository size | Content reads load the selected object into the request; list or read large files through Git instead. |
