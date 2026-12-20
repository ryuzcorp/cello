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

## Differences from Cloudflare

| Area | Cello behavior |
| --- | --- |
| Remote origin | `remote` uses this node's origin (`CELLO_ARTIFACTS_URL` or the public listener) instead of `artifacts.cloudflare.net`. |
| Namespaces | Namespaces are created implicitly by the first repository; there is no namespace control plane or jurisdiction setting. |
| Imports | HTTPS only, public hosts only, and no credentials in the source URL. Shallow clones by `depth` are supported (`1`–`100`). The server refuses imports on git older than 2.37 (which cannot pin DNS), kills clones whose scratch space passes 1 GiB, and runs at most 2 imports at once. Import failures return generic error codes without remote details. |
| Token format | Cello tokens look like `art_v2_x_<secret>?expires=<unix>`; treat them as opaque. |
| Lifecycle status | `create`, `import`, and `fork` finish before returning. While an operation is in flight, `get` reports `CREATE_IN_PROGRESS`, `IMPORT_IN_PROGRESS`, or `FORK_IN_PROGRESS`, and `list` reports `importing` or `forking`. |
| Control plane and browser `/content` routes | Not implemented; use the Workers binding and Git smart HTTP. |
| Repository size | Content reads load the selected object into the request; list or read large files through Git instead. |
