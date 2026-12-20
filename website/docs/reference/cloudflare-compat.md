---
title: Cloudflare compatibility
description: Which Cloudflare services and runtime APIs Cello supports, and how each difference behaves.
---
<!-- Modified by Ryuz Corp (Cello): per-isolate ArrayBuffer memory cap; node:crypto scrypt; cloned streaming bodies; cross-isolate RPC stubs and streams; per-node Workers Cache API; receiver-held RPC streams; AbortSignal.timeout is unreferenced (upstream #306); loader 101 webSocket target (upstream #305); loader sibling cloudflare:workers imports (upstream #304); AES-KW and symmetric JWK (upstream #295); EC raw point format (upstream #271); writable request /tmp, node:url file helpers, and the CELLO_TMP_MAX_BYTES /tmp cap (upstream #280); workerd close codes (upstream #279); fetch gzip/deflate decoding (upstream #238); Symbol.dispose on RPC results (upstream #260); post-response DO dial (upstream #254); synchronous caller cancel (upstream #281); workerd process identity and Buffer shape, iterator helper flags, and reportError's describer. -->

This page lists only the differences from the linked Cloudflare APIs. An
entry without a note matches Cloudflare.

- **Yes**: implemented, except for the listed differences.
- **Partial**: a substantial part is unavailable.
- **Experimental**: can change without notice.
- **No**: not implemented.

Cello rejects an unsupported configuration or API at deployment or first
use. An unsupported feature that stays silent is a defect.

## Services

| Service | Status | Differences |
| --- | --- | --- |
| [Workers](../services/workers.md) | **Yes** | No custom domains or TLS termination; `passThroughOnException()` has no effect |
| [Durable Objects](../services/durable-objects.md) | **Yes** | See the service page |
| [Durable Object Facets](../services/durable-object-facets.md) | **Yes** | See the service page |
| [Containers](../services/containers.md) | **Experimental** | See the service page |
| [Static assets](../services/static-assets.md) | **Yes** | See the service page |
| [Cron Triggers](../services/cron-triggers.md) | **Yes** | See the service page |
| [Dynamic Workers](../services/dynamic-workers.md) | **Yes** | See the service page |
| [KV](../services/kv.md) | **Yes** | See the service page |
| [Queues](../services/queues.md) | **Yes** | See the service page |
| [D1](../services/d1.md) | **Yes** | See the service page |
| [Workflows](../services/workflows.md) | **Yes** | See the service page |
| [R2](../services/r2.md) | **Yes** | See the service page |
| [Artifacts](../services/artifacts.md) | **Partial** | Workers binding and Git smart HTTP; no REST control plane, browser `/content` routes, or namespace control plane |
| [OIDC credentials](../services/oidc-credentials.md) | **Partial** | Self-hosted issuer and JWKS; OIDC tokens plus AWS, GCP, Anthropic, and OpenAI federated fetch; no AWS `handle()` or WebSockets, Previews, or Version URLs |
| [Cache](../services/cache.md) | **Yes** | Per-node and in-memory; no `fetch()` integration; purge by URL, not by tag |
| [Workers AI](../services/workers-ai.md) | **Yes** | Service-backed `ai` binding; calls use the proxy wire `POST /ai/<action>` |
| Vectorize | **No** | Not implemented |
| Hyperdrive | **No** | Not implemented |
| Browser Rendering | **No** | Not implemented |
| [Email](../services/email.md) | **Yes** | Outbound `send_email` through a service backend; no inbound `email` handler |
| Python Workers | **No** | Not implemented (`.py` entry points are refused at deploy) |

## Runtime APIs

| API | Status |
| --- | --- |
| [Fetch, Request, Response, and Headers](#fetch-request-response-and-headers) | **Yes** |
| [Bindings](#bindings) | **Yes** |
| [Context](#context) | **Yes** |
| [Handlers](#handlers) | **Yes** |
| [RPC](#rpc) | **Yes** |
| [Streams](#streams) | **Yes** |
| Encoding | **Yes** |
| [WebSockets](#websockets) | **Yes** |
| [Web Crypto](#web-crypto) | **Yes** |
| [Web standards](#web-standards) | **Yes** |
| [WebAssembly](#code-generation) | **Yes** |
| [Performance and timers](#performance-and-timers) | **Yes** |
| Console | **Yes** |
| [Node.js compatibility](#nodejs-compatibility) | **Partial** |
| [Cache](#cache) | **Yes** |
| HTMLRewriter | **Yes** |
| [TCP sockets](#tcp-sockets) | **Yes** |
| EventSource | **Yes** |
| MessageChannel | **Yes** |
| BroadcastChannel | **No** |

### [Fetch, Request, Response, and Headers](https://developers.cloudflare.com/workers/runtime-apis/fetch/)

- `Request` and `fetch()` accept `cache: "no-store"` and `cache: "no-cache"`
  and refuse every other mode with workerd's `TypeError: Unsupported cache
  mode: <value>`; the cache is not consulted. `redirect: "error"` is accepted
  only with the `fetch_redirect_error` compatibility flag or a compatibility
  date on or after 2026-12-22; then `fetch()` rejects any redirect status
  (with or without `Location`, but not `304`) with
  `TypeError: Received a redirect response with redirect mode set to "error".`
  and never follows it. Without the flag it is refused at construction with
  workerd's message naming the flag.
- A malformed HTTP response head rejects `fetch()` with
  `Error: Server returned invalid HTTP response: The headers sent by the
  server are not valid. (<client causes>)`; an unresolved host or failed TLS
  handshake rejects with `Error: Network connection failed: <cause>` and a
  connection lost before the head with `Error: Network connection lost.`
  Under `fetch_invalid_response_type_error` the malformed-response and
  connect-failure cases reject with `TypeError` instead of `Error`.
- An incoming request's `redirect` is `manual` and its `headers` are
  immutable, so `fetch(request)` returns a 3xx instead of following it and a
  header rewrite throws `TypeError: Can't modify immutable headers.`
- A string body (or any other non-`BodyInit` value) carries
  `content-type: text/plain;charset=UTF-8` unless the init names one. Bytes,
  `Blob`, `FormData`, `URLSearchParams` and stream bodies keep their own rules.
- `Response` validates its status (`200`-`599`, except `101` with a
  `WebSocket`), refuses a non-empty or streaming body on a null-body status
  (`101`, `204`, `205`, `304`), and refuses a C0 control in `statusText`. An
  accepted zero-length buffered body there becomes no body at all: `body` is
  `null`, `text()` is empty and no `content-type` is inferred, as in workerd
  -- including the type an empty typed `Blob` or `URLSearchParams` would
  otherwise carry.
- `Response.blob().type` is the parsed and re-serialized `content-type`;
  `Blob.type` on a user-built `Blob` is the raw lower-cased string, as in
  workerd.
- A fetched `204`, `205` or `304` has `body === null` and an empty `text()`,
  as in workerd; no body stream crosses from the host.
- Header names are validated with workerd's rule rather than the spec's token
  production: an empty name and a non-ASCII name are accepted (workerd
  accepts them), and the outgoing HTTP layer refuses to send them. On the way
  out, a name the writer cannot represent is dropped and the response still
  goes out; a byte a field value may not carry is dropped from the value.
  Workerd writes such a byte raw -- not a legal field value -- so that single
  case is stricter here, and the response survives either way. On the way
  in, values decode as UTF-8 with replacement, as in workerd, so a valid
  non-ASCII `Cookie` stays visible instead of dropping the header and an
  undecodable byte becomes U+FFFD; the way back out encodes the Worker's
  string as UTF-8, so valid values round-trip byte-for-byte (#295).
- A `Blob` appended to `FormData` without a filename is named after the entry
  key, which is workerd's behaviour and not the WHATWG spec's `"blob"`.
- `Blob.slice(start, end, type)` converts `start`/`end` as WebIDL
  `[Clamp] long long`: ToNumber, round to nearest with ties to even (NaN
  becomes 0, negatives count from the end), then clamp to `[0, size]`; a type
  outside U+0020–U+007E is discarded.
- `new Request(url, { method: "trace" })` normalizes to `TRACE`; `CONNECT`
  and `TRACK` are refused.
- `new Request(url, request)` takes the method, headers, and body from
  `request` while using the new URL. Both requests share the same body
  stream. Use `new Request(url, request.clone())` if you also need to read
  the original body.
- A gzip or deflate response body decodes before delivery, unless your
  request names `accept-encoding` (then the body arrives raw, as the Fetch
  standard requires). `content-encoding` and the original `content-length`
  both stay on the response, as in workerd, even though neither describes the
  decoded body. Sending a body drops a `content-length` or
  `transfer-encoding` the init replayed (a forwarded response's headers), and
  the host frames the request itself, as workerd does.
- A followed redirect sets `response.url` to the URL that answered and
  `response.redirected` to `true`. A redirect chain that lands back on the
  exact request URL reports `redirected: false` (the hop count is not
  exposed by the HTTP client).
- An inbound `Request` carries a `cf` object without Cloudflare edge
  fields. Cello cannot prove the geolocation, colo, or TLS metadata.
- Cello removes `Content-Length` from a Worker response, except for a
  `HEAD` response.
- A cloned body that the platform streams (a `fetch()`, RPC, Durable
  Object, or R2 body) buffers for the slower copy up to 32 MiB of skew,
  shared by all of one request's tees. Past that a copy is failed: a copy
  nobody has read from goes first -- the one holding the most, if it gives
  back enough of the overrun on its own -- and only when no unread copy
  gives back enough does the copy holding the most fail. A copy that is
  itself teed, or that a subrequest is streaming, is spared once it has
  read a byte; before its first byte it is indistinguishable from an
  unread copy, so a fetch streaming a copy can fail with the skew error
  too. The failed copy's next
  read rejects with `tee branch fell more than 32 MiB behind its sibling;
  read both branches concurrently`, a read already in flight rejects with
  the same error rather than ending the body as if it were complete, and
  the other copies keep flowing to completion. That budget is charged with
  the whole send, so a single chunk larger than 32 MiB fails every copy that
  has not read it. Workerd buffers for the slower copy within the isolate's
  128 MB limit instead of failing it.
- An isolate's `ArrayBuffer` memory is capped (`CELLO_V8_EXTERNAL_LIMIT_MB`,
  four V8 heap limits by default) instead of Workerd's single 128 MB
  per-isolate memory limit covering the heap and every buffer together. The
  cap covers the stores V8 allocates through the isolate: plain buffers and
  typed arrays, `SharedArrayBuffer`s without `maxByteLength`, `structuredClone`
  of one, and buffers the host hands to JavaScript (response bodies, WebSocket
  messages, RPC arguments, Queue message bodies, `/tmp` reads, D1 blobs). Past
  it the allocation is refused with a `RangeError` (V8's
  `Array buffer allocation failed`; a budget
  message on host stores), and the isolate is condemned: it takes on no new
  hibernatable socket, exactly as after a heap-limit hit, and serves again once
  both limits are back under 75 percent. Cello's defaults are more generous
  than Workerd's (128 MiB heap plus 512 MiB of buffers); lower
  `CELLO_V8_HEAP_LIMIT_MB` and `CELLO_V8_EXTERNAL_LIMIT_MB` together to
  approximate Workerd. Below 128 MB an isolate behaves the same as on
  Cloudflare.
- A resizable `ArrayBuffer`, a growable `SharedArrayBuffer` and
  `WebAssembly.Memory` are **not** covered by that cap. V8 allocates them from
  platform pages, which no embedder hook sees, so Cello neither refuses nor
  charges them, and workerd's 128 MB isolate limit has no equivalent for them
  here: a `maxByteLength` of 1 GiB is accepted where Workerd would fail the
  isolate later. What remains is per memory, not per isolate:
  `--wasm-max-mem-pages` fails every `grow` of one wasm memory past the cap,
  and the node's `CELLO_MAX_RSS_MB` pressure shedding bounds the number of
  such buffers. Keep loops over `maxByteLength`/`grow` out of Workers that
  also serve traffic. See [Limitations](limits.md).
- A `tee()` of a Worker-constructed `ReadableStream` bounds the skew the
  same way, counted per tee. The difference between what the two branches
  hold is measured just after a chunk is queued; past 32 MiB the branch
  that is behind fails its next read with the same error, while the branch
  being read keeps flowing. The chunk size alone fails no branch, but a
  branch that has not read an oversize chunk yet holds all of it and fails
  for lag, so with chunks larger than the budget both branches must be read
  concurrently. A chunk is charged its size -- 2 bytes per UTF-16 code unit
  for a string, the length of a buffer, the visible length of a view and
  not the buffer behind it -- and every chunk at least 64 bytes. That makes
  the budget a guard against accidental buffering rather than an isolate
  memory limit, so a payload hidden in an object chunk is not counted and a
  chain of N clones can hold N × 32 MiB. Workerd does not bound these
  branches at all.
- A streamed response body that produces no bytes for 60 seconds ends,
  even while the client stays connected. Workerd keeps an idle body open.
  Send a keepalive (an SSE comment line such as `: ping`) at least once a
  minute. A body that keeps producing streams for as long as the client
  listens; `CELLO_BACKGROUND_BUDGET_S` never ends it.
- A remote Durable Object call cannot retry after request-body
  transmission starts, because Cello keeps no replay copy.
- A remote Durable Object call waits for a rejected owner generation to
  change for at most `CELLO_OPERATION_DEADLINE_MS`.

### Reflected object shape

Workerd keeps the state of its Web API objects out of the JavaScript object,
and Cello matches that reflection. A `Request`, `Response`, `Headers`,
`FormData`, `AbortSignal`, `Blob`/`File`, `URL`/`URLSearchParams`, a stream,
an event object, `DOMException`, `MessagePort`/`MessageChannel`, `WebSocket`,
`CryptoKey`, a KV/R2/D1 binding or a `Cache` has no own property of its own:
`Object.keys()` is empty, spread and `JSON.stringify()` see `{}` (a
`DOMException` serializes as `code`/`name`/`message`/`stack`, as workerd's
does), and `Object.getOwnPropertyNames()` lists no host field or host helper.
Every WebIDL attribute is an enumerable accessor on the prototype -- workerd's
reflection, not a data property per instance -- so assigning to a read-only
attribute no longer changes what the object reports or does. Each interface
carries its `Symbol.toStringTag`, so
`Object.prototype.toString.call(response)` is `"[object Response]"` and
`[object DOMException]` for an error. `Request` and `Response` share workerd's
`Body` prototype level (a global `Body`), and `D1Database` inherits workerd's
`WrappedBinding` level, which is the tag a D1 database reports.

Known reflection-only differences:

- An interface's `prototype` property is non-writable: V8 refuses to redefine
  a class's, so where workerd's interface objects have a writable `prototype`
  Cello's do not.
- Method `length` values and accessor function names follow V8's class
  syntax. The differential gate pins structure, enumerability and
  accessor-versus-data, not those incidental values.
- `D1DatabaseSession` has no own properties and exposes `prepare`, `batch`
  and `getBookmark`. Its prototype is not pinned against workerd: workerd's
  own session reflects internal `WrappedBinding` members (`_queryOrThrow`,
  `_send`, `_updateBookmark`, ...), which Cello does not reproduce.
- A Durable Object's storage, state, SQL storage, cursor, id, namespace and
  stub keep Cello's internals as non-enumerable own properties rather than
  slots, so `Object.getOwnPropertyNames()` differs even though `Object.keys()`,
  `JSON.stringify()` and every enumerable member agree. Each interface
  reports workerd's tag (`[object DurableObjectStorage]`,
  `[object DurableObjectState]`, `[object SqlStorage]`, `[object Cursor]`,
  `[object DurableObjectId]`, `[object DurableObjectNamespace]`,
  `[object SyncKvStorage]`, `[object ListIterator]`, `[object DurableObject]`
  and `[object Fetcher]`), and none of them publishes a host-internal member
  on its prototype: `DurableObjectState`'s block path, readiness wait and
  socket lookup are private methods the runtime reaches through a static
  block. `ctx.facets` is the remaining object whose prototype carries
  `_`-prefixed helpers (`_validName`, `_abort`, `_release`); they are
  non-enumerable, unsupported, and may disappear without notice.
- `D1PreparedStatement` carries workerd's own `statement` and `params` data
  members. They are copies for reflection; the statement's behaviour reads
  internal slots.
- `Headers.getAll()` is workerd's Set-Cookie accessor: any other name throws
  its `TypeError: getAll() can only be used with the header name
  "Set-Cookie".`
- `Cache.add()`, `Cache.addAll()`, `Cache.matchAll()`, `Cache.keys()`,
  `CacheStorage.delete()`, `CacheStorage.match()`, `CacheStorage.has()` and
  `CacheStorage.keys()` exist with workerd's shapes and throw workerd's own
  synchronous "the method is not implemented" error: the pinned build does the
  same, and the per-node store exposes no operation that enumerates entries.
- `URL.createObjectURL()` and `URL.revokeObjectURL()` exist and throw
  workerd's own "is not implemented" error, as workerd's pinned build does.

### [Bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/)

Only the binding types in the [services table](#services) are available.
The `ai` binding (`run`, `models`, `toMarkdown`), the `send_email` binding
with `cloudflare:email`'s `EmailMessage`, the `version_metadata` binding, the
`artifacts` binding, and the `oidc_tokens` / `federated_credentials` bindings
are configured in Wrangler JSON; see
[Workers AI](../services/workers-ai.md), [Email](../services/email.md),
[Artifacts](../services/artifacts.md),
[OIDC credentials](../services/oidc-credentials.md), and the
[configuration section](#wrangler-configuration).

Every binding method converts its options argument the way workerd does: an
absent or `null` argument means no options, any object is read for its
fields, and another argument throws `parameter N is not of type
'XOptions'`. That covers R2 `get`/`put`/`list`/`createMultipartUpload`, KV
`put`/`list`, and Durable Object storage `get`/`put`/`delete`/`list`/
`setAlarm`/`deleteAlarm`. What a binding's *own* fields accept is per
service; the [KV](../services/kv.md), [R2](../services/r2.md) and
[D1](../services/d1.md) pages list them.

- **D1 `meta.rows_read`/`rows_written` are Cello's own counters.**
  `changes`, `last_row_id`, `changed_db`, `size_after`, `total_attempts` and
  `timings.sql_duration_ms` mean what they mean on Cloudflare: `last_row_id`
  is the last row id an application statement assigned (a read after a write
  still reports it), and `size_after` counts the application's pages only,
  because Cello's storage and replica control tables live in the same file
  and a D1 database on Cloudflare has none. Two deviations remain. The two row
  counters do not: workerd reads them from libSQL's btree layer, which
  charges a write for the rows it reads and a DDL statement for pages, so a
  `CREATE TABLE` reports `rows_read: 1, rows_written: 2` there and `0, 0`
  here. A statement whose row counts follow from its result (a `SELECT`
  returns the rows it read; an `INSERT`/`UPDATE`/`DELETE` reports the rows it
  wrote) agrees with workerd. `exec()` runs the whole input as one statement
  stream, where Cloudflare's local runtime sends each line as its own query
  (so a statement may not span lines there); its `count` follows Cloudflare's
  one-per-input-line rule in both.
- **D1 binds a whole number or boolean as INTEGER, while local workerd binds
  REAL.** Cello follows production D1's documented conversion (booleans to
  INTEGER `0`/`1`, whole numbers to INTEGER), so `typeof()` on a bound value,
  an untyped column's stored type, and anything distinguishing `1` from `1.0`
  differ from workerd's local D1 shim, which binds REAL. That shim behavior
  is a local-dev artifact; matching it would change stored types, so it is
  not reproduced (#250).
- **Durable Object SQL boolean binds are TEXT from compatibility date
  2026-11-24.** Workerd stores a `true`/`false` bind as `'true'`/`'false'`;
  Cello wrote INTEGER `1`/`0` before that date and keeps doing so at an older
  date or with none, so the rows a deployment already holds keep their
  meaning. `sql_boolean_text` and `no_sql_boolean_text` force either type.
  Bumping an existing deployment's date mixes the two types in one column,
  where the string `'false'` is truthy; the [Durable
  Objects](../services/durable-objects.md#boolean-binds) page has the
  migration.
- **Durable Object SQL cursors support `close()` and `Symbol.dispose`.**
  `close()` ends the query without stepping it, returns the native statement
  to the cache, is idempotent, and preserves `rowsRead`, `rowsWritten` and
  `columnNames`; a closed cursor answers `{ done: true }` from `next()` and
  an empty `toArray()`/`raw()`. `rowsWritten` is per statement: early close
  reports the rows this statement already wrote, and interleaved writes on
  the connection do not change it. It throws when called from another
  Durable Object (with workerd's `(I/O type: State)` suffix), and
  `using cursor = sql.exec(...)` closes it on block exit.
- **Durable Object session bookmarks are a local counter, and point-in-time
  recovery does not exist.** A local storage back-end has no PITR, exactly as
  workerd's local back end has none. `storage.getCurrentBookmark()` resolves
  to `00000000-<sequence>-00000000-<32 zeros>`, where a call to
  `getCurrentBookmark()` is what advances the sequence (a write does not) and
  `deleteAll()` resets it; `getBookmarkForTime()` and
  `onNextSessionRestoreBookmark()` convert their argument and then reject
  with `This Durable Object's storage back-end does not implement
  point-in-time recovery.` A wrong argument type is refused first, with
  workerd's `parameter 1 is not of type 'date'`/`'string'` message.
- **`ctx.setHibernatableWebSocketEventTimeout()` stores and reports the
  timeout.** The conversion, the one-week bound and the two refusal messages
  are workerd's, and `ctx.getHibernatableWebSocketEventTimeout()` reports the
  value, starting at `null`. Cello's hibernation driver does not cut an event
  short when the timeout passes, so the value is observability only.
- **A Durable Object stub is a `DurableObject` over `Fetcher`.** `fetch` and
  `connect` have arity 0, a detached `fetch` throws workerd's `Illegal
  invocation` message, and `name`/`id` are own, enumerable and read-only.
  `namespace.get(id, options)` converts `options` as workerd's
  `GetDurableObjectOptions` dictionary (a primitive refuses with parameter 2
  is not of type `GetDurableObjectOptions`); `locationHint: "offpeak"` is
  refused with `get called with an unsupported locationHint: "offpeak"`
  unless the `offpeak_location_hint` (or `experimental`) flag is set, while
  the other hints are accepted either way. Fleet ownership chooses placement.
  `stub.connect()` converts its argument as workerd's `AnySocketAddress`
  union does, from workerd's own `api/sockets.c++`: an object (or `null`) is
  the `SocketAddress` dictionary, whose required `uint16` `port` refuses with
  `The value cannot be converted because it is not an integer.`,
  `... because it is negative ...` or
  `Value out of range. Must be less than or equal to 65535.`, and whose
  optional `hostname` defaults to the empty string; every primitive is a
  `host:port` string split by the standard URL parser, so IPv6 literals work,
  and refuses with `Specified address is missing hostname.`/`missing port.`/
  `could not be parsed.`. The joined address must then be a valid host
  (`Specified address is empty string, contains unsupported characters or is
  too long.`). Address members are read once each. Its `SocketOptions`
  argument converts too: `secureTransport`, `allowHalfOpen` and the `uint64`
  `highWaterMark` are read once each, in that order, and the three
  `secureTransport` names are checked afterwards. A fully converted address
  then rejects: Cello has
  no Fetcher TCP transport for a stub, so no socket is opened.
- **R2 cursors are opaque tokens.** Any string outside the token format --
  a made-up word, a token that does not parse, or a plain key, even one
  the bucket holds -- gets the empty page R2 answers instead of a listing
  restarted from the top. A token is honoured as a position inside the
  binding's own bucket and prefix; it is unsigned, so a client can mint
  one, but it cannot read another bucket, escape the prefix's
  directory, or widen a page bound.

`env` additionally carries `CELLO_NODE`: the name of the node running your
code, injected by the host after every deployment binding. A bundle that
must refuse a credential minted for another region reads this, not
placement. No deployment may bind the name — `vars`, `.dev.vars`,
`--secrets-file`, and every other binding kind are refused at deploy
time — and a loaded Worker's props cannot smuggle it past the host value
of an isolate that has one.

In a Worker Loader bundle (`env.LOADER`), a `cloudflare:workers` name
imported only by a non-entry chunk still resolves: external stubs cover
the union of the main module's and every sibling's imports.

### [Context](https://developers.cloudflare.com/workers/runtime-apis/context/)

- `passThroughOnException()` has no effect, because Cello has no CDN
  fallback.
- `ctx.facets` is available only inside a Durable Object.
- `ctx.exports` is the module's export map, in a Durable Object as in a
  stateless entrypoint: each export is an own, enumerable, writable property
  whose `typeof` is `"function"`, and the value is workerd's loopback handle
  for it. A Durable Object class is a callable
  `[object LoopbackDurableObjectNamespace]` (its `get`, `getByName`,
  `idFromName`, `idFromString`, `newUniqueId` and `jurisdiction` reach the
  same object the binding does, and calling it with `{ props }` specializes
  the class for a facet); a class with no namespace is a callable
  `[object LoopbackDurableObjectClass]`; and a plain handler is an
  `[object LoopbackServiceStub]` whose `fetch` reaches that entrypoint. A
  handle carries no own `name`, `length` or `prototype`. `jurisdiction()`
  answers a fresh `[object DurableObjectNamespace]` object on every call --
  never the handle, never the binding -- over the same instance store, on
  the handle and the binding paths alike. `new` on a handle specializes
  exactly as calling it does, while a specialized class refuses `new`.
- Each handle keeps workerd's prototype levels: one holding only an own
  non-enumerable `constructor` and the interface's tag, over the level that
  carries the members -- `DurableObjectNamespace.prototype` for a namespace
  (the same function objects `env.NS` answers with, so `handle.get` and
  `env.NS.get` are one function and either receiver works), a
  `Fetcher`-tagged `ServiceStub.prototype` holding `fetch` and `connect` for
  a service stub, and `DurableObjectClass.prototype` for a class handle and
  for the object a handle specializes into. The runtime's own classes and
  the script-scoped workflow alias (`__Workflow.<script>`) are never handles:
  `ctx.exports` asks the host for its reserved-class list rather than
  guessing from the name.
- Cello is stricter than workerd in one place: an ID minted by another class
  is refused rather than resolved. `exports.Probe.get(exports.Thrower.idFromName("x"))`
  throws `Durable Object ID is not valid for this namespace`, and so does
  `env.NS.get(otherClassId)`; workerd accepts either, since its ID carries no
  class. The same rule on both paths means a Worker cannot reach a class it
  was not given an ID for, which matters because a cell's whole surface is an
  operator protocol. Everything else about a handle follows workerd: the
  interface's refusals, the tags, the prototype levels, and the specialized
  class handle. A non-function, non-object export fails the deployment's
  load, as it does on workerd.
- A `WorkflowEntrypoint` class export is the one export that is not a
  `typeof "function"` handle: it is the Workflow's **binding**, keyed by the
  class name rather than the binding name, so `ctx.exports.ReportBuilder`
  names the same workflow `env.REPORTS` does. It is a distinct object over
  the same instance store -- a create through one path is visible to the
  other -- reflecting as workerd's `[object WrappedBinding]`: a `WorkflowImpl`
  over `WrappedBinding`, with `create`, `createBatch`, `deleteBatch` and `get`
  on the prototype and no own property at all, the workflow name in a private
  slot. Because the class name is the key, a config that names one class for
  two workflows, or that names the `default` export, is refused.

### [Handlers](https://developers.cloudflare.com/workers/runtime-apis/handlers/)

The `tail` and `email` handlers are unavailable.

### [RPC](https://developers.cloudflare.com/workers/runtime-apis/rpc/)

- Durable Object RPC stubs cross isolate boundaries on the same node: a
  method you call on a stub returned by another isolate runs against the
  owning cell. A stub whose owner runs on another node rejects with a
  clear error (no cross-node forwarding yet); a stub whose owner was
  evicted or reloaded rejects like a released same-isolate stub. Old-shape
  markers (no host id) keep failing on use exactly as before.
- The caller's request owns a stub it receives: when the fetch, RPC,
  alarm, or queue invocation ends, Cello disposes every stub it still
  holds and routes every release to the owner. There is no idle expiry: a
  quiet-but-live handle stays usable however long nothing flows, and a
  validated operation pins its entry so a racing release cannot fail it.
  Owner eviction revokes synchronously, and isolate retirement releases
  whatever the freed isolate still held.
- A stream you receive over RPC stays usable while you hold it: an active
  reader (or writer) keeps the stream past the receiving call and its
  invocation, the way a ReadableStream sent over RPC stays open until its
  writer closes it. Reading to the end, closing, cancelling, or an
  explicit dispose releases the hold at once; a dropped stream frees when
  collected, or when its isolate retires.
- A caller-owned `ReadableStream` in call arguments crosses to the cell
  through an upload channel: your isolate pumps it host-side (bounded,
  backpressured) and the cell pulls. Cancellation propagates both ways,
  and the channel dies with the sender's invocation. A caller-owned
  `WritableStream` has no reverse path: it keeps a same-isolate marker and
  fails on use across isolates.
- Minting is capped per scope (4096 live stubs) and per process (65536
  stubs, 8192 uploads); calls past the cap fail with a clear error.
  `CELLO_STUB_SCOPE_CAP`, `CELLO_STUB_PROCESS_CAP`, and
  `CELLO_UPLOAD_CAP` override the caps. Stub ids are 128-bit bearer
  tokens bound to the isolate that revived them; a stolen id alone is
  useless, and ids never log or serialize observably. Upload ids are
  process-wide bearer tokens without holder binding (any isolate
  presenting one can pull, push, or cancel it), contained by the same
  unguessability, uniform errors, and non-observability: markers never
  surface to script, and forwarding moves the wrapper rather than the id.
  One Cello process is one fleet, so the bearer boundary is the process.
- An `AbortSignal` in a Durable Object RPC call crosses on the same node
  (live: the receiver observes an abort the sender fires later) but does
  not cross a node boundary. Cancelling publishes synchronously, so the
  abort reaches the callee even as the caller's entry retires.
- A remote RPC retries only when the failed peer attempt did not start
  the method. Use a stable operation ID for your own retry.
- A plain object or array returned over RPC carries a no-op
  `Symbol.dispose`, so a `using` declaration typechecks; only results that
  revive stubs or disposers release anything.
- A JS RPC call promise exposes `Symbol.dispose`. Disposing it after the call
  completed disposes the result. With `rpc_dispose_cancels_call` (on by
  default for compatibility dates on or after 2027-01-12;
  `no_rpc_dispose_cancels_call` opts out), disposing it while in flight
  cancels the call, rejects the promise with an `AbortError` (`The RPC call
  was canceled because its promise was disposed.`), and ends a stateless
  callee's pending I/O on the cross-isolate service path; on a same-isolate
  loopback call it cancels the callee's pending timers and owned stub
  operations. A canceled Durable Object method still runs to completion, as
  on workerd. A canceled same-isolate loopback or scheduled call leaves its
  awaiting continuation suspended: its timers stop, but `finally` blocks do
  not run, whereas workerd rejects the await. Without the flag disposing a
  pending RPC promise waits for the call and only disposes its result once
  it completes. A `using` declaration's disposal does not produce an
  unhandled rejection.
- With `service_binding_extra_handlers` unset (the default), service
  bindings do not install `Fetcher.scheduled()`: `env.SVC.scheduled(...)`
  resolves through the binding's RPC wildcard. Its promise is always
  disposable; with `rpc_dispose_cancels_call` disposing it cancels the call
  and rejects with the generic RPC `AbortError` (`The RPC call was canceled
  because its promise was disposed.`), and without the flag disposal waits
  and the call resolves to RPC `undefined`. With
  `service_binding_extra_handlers` set, the proper `scheduled()` handler is
  installed: its promise is disposable only under
  `rpc_dispose_cancels_call`, disposing it in flight cancels the scheduled
  event and rejects with `The scheduled() call was canceled because its
  promise was disposed.`, and without the flag it is a plain promise
  resolving `{ outcome, noRetry }`.
- Workerd stub lifetimes differ in three cases: a stub you use only from
  `waitUntil` work after the handler settles is already disposed; a stub
  a Durable Object stores on its instance does not survive into a later
  invocation; a stub does not survive a socket upgrade. Each fails closed
  with a disposed error instead of leaking.
- `globalThis.__celloStubStatsForTestOnly()` reports your isolate's stub
  counts for the conformance suite. It exists only on nodes booted with
  `CELLO_TEST_STUB_STATS=1` (a process environment variable, which tenant
  code cannot set); production isolates never define it. It is test
  tooling, not a runtime API.

### [Streams](https://developers.cloudflare.com/workers/runtime-apis/streams/)

- Cello expires an unclaimed and inactive HTTP stream after 60 seconds. A
  successful stream operation starts a new 60-second period.
- An expired or unknown stream reports an error instead of EOF.
- A `TransformStream` applies backpressure, as in Workerd: its readable side
  defaults to a highWaterMark of 0, and `writer.write()` / `writer.ready`
  stay pending until a consumer reads. A cancelled readable, `abort()`,
  `controller.error()`, and `controller.terminate()` release a parked write.
  With compatibility dates before 2026-11-17 (or
  `no_pipe_to_backward_propagation`), cancelling the readable while a `pipeTo`
  is feeding the writable fulfills the feeder pipe once the destination's
  writes have drained -- the source is still cancelled with the reason -- and
  a `controller.error()` on an otherwise idle pipe fulfills the same way, as
  old Workerd did. With `pipe_to_backward_propagation` (implied from
  2026-11-17), a destination error or cancel reason rejects the pipe once the
  source cancel settles, or with the source cancel's own error if it fails;
  `preventCancel` rejects with the destination's error without cancelling.
  When the source is already done and the destination `close()` fails, the
  pipe rejects with the close error without cancelling the source. A write the
  cancel lands on rejects with `TypeError: The readable side of this
  TransformStream is no longer readable.`, while `writer.closed` and later
  operations keep reporting the cancel reason; a write whose transform was
  already running still completes, as does one queued behind it, and a
  cancel landing on parked writes leaves `writer.ready` fulfilled.
  `IdentityTransformStream` and
  `FixedLengthStream` resolve a write only once its bytes have been read, and
  their writable side is an internal stream like a compression stream's: once
  `close()` was called every later write reports the closed stream, a failed
  push or flush settles the writable as closed (later `write()`/`close()`
  report the closed stream while `writer.closed` rejects with the failure),
  `releaseLock()` on the closed writable is a no-op, and `abort()` ends in
  the closed shape -- ready fulfills, `closed` rejects with the abort reason,
  and later operations report the closed stream. A
  chunk that is not a `BufferSource` rejects only that write with a
  `TypeError`, leaving both sides usable and -- for `FixedLengthStream` --
  not counting toward the expected length; a string chunk is UTF-8 encoded
  and `undefined` is an empty chunk, as on compression streams. A
  `FixedLengthStream` overflow resolves the write that trips it and errors
  the readable, a further write keeps rejecting with the overflow error,
  the `close` reports the closed stream, and `closed` rejects with the
  overflow error.
- A pull source runs on Workerd's schedule, which differs from the WHATWG
  text: `pull()` is called when a read request is registered and again while
  an `enqueue` leaves the desired size positive, but not after a `read()`
  dequeues an already-buffered chunk (the spec's `[[PullSteps]]` pulls
  there too; V8 does, Workerd does not). Every `read()` -- a default reader,
  a byte stream's default reader, or a BYOB reader -- resolves one microtask
  later than a plain JS promise, as Workerd's native binding does, so a pull
  that fulfils a pending read and its follow-up pull both run before the
  awaiting `read()` resumes. A source that prefetches, charges quota, or
  advances a cursor in `pull` therefore sees the same pull count per read as
  on Workerd.
- `tee()` cancels its source with the cancellation reason of the branch
  that cancels last, passed through unchanged. The WHATWG text joins the
  two reasons into an array; Workerd does not, and neither does Cello. A
  source that inspects its cancellation reason (a client abort versus a
  shutdown) reads the same value on both runtimes.
  - `CompressionStream` and `DecompressionStream` are capped at 128 live
  streams per isolate; Workerd has no such cap. The 129th constructor call
  throws a `RangeError`. A readable `cancel()` ends the native stream once
  nothing it accepted is still outstanding -- right away when the cancel
  finds the writable idle, otherwise when the last accepted write settles
  -- so a cancel on its own frees the slot with no close, no abort, and no
  wait for the collector; the outcome is stashed and a `close()` that
  follows replays the member's true end instead of failing with `zlib
  stream already closed`. Beyond that a stream is released by a close's
  flush, by an `abort()`, or by the collector once neither side is
  reachable. A stream whose writable is left open and never ended holds
  its slot until then.
  Their writable side is an internal stream: once it has closed,
  `releaseLock()` is a no-op and the stream stays locked, as on Workerd. A
  readable `cancel()` records its error on the writable instead of erroring
  it, so every write it already accepted still runs -- a queued one
  included, and a failed push is the error the stream keeps -- and a write
  accepted afterwards fails with the cancel reason. A pending `read()`
  rejects with an `Error` built from the cancel reason, and it settles after
  the isolate's microtask drain, so a `cancel()` or `abort()` in the same
  turn as the producing write wins over the chunk. `abort()` on that
  writable is an ordinary abort: it resolves, `writer.closed` rejects with
  the abort reason, and the writable ends in the closed shape
  (`desiredSize` 0, later `write()` and `close()` report the closed stream)
  instead of the errored one a JS sink gets. An `abort()` racing a queued
  or in-flight `close()` wins -- even when the flush fails, in which case
  a pending read still keeps the flush failure: the close and `closed`
  reject with the abort reason, the abort fulfills, and the readable errors
  with it too. A `close()` or `write()` that follows an `abort()` reports
  the closed stream. A `close()` already queued or
  in flight when the readable is cancelled resolves too: its flush drops the
  output rather than enqueueing it into the cancelled readable and does not
  close that side a second time, and when the cancel already ended the
  compressor the flush replays the stashed outcome, so `writer.closed`
  resolves as on Workerd. An encoder enqueues what it
  emitted for each push -- the gzip or zlib header on the first write, and
  nothing more until deflate has a block or the stream ends, while
  `deflate-raw` and `brotli` stay silent until `close()` -- as Workerd does,
  so chunk boundaries match too, not only the bytes. A
  string chunk is UTF-8 encoded and `undefined` is an empty chunk; any
  other non-`ArrayBuffer`/`ArrayBufferView` chunk rejects only that write
  with a `TypeError`, leaving both sides usable. A
  gzip header CRC (FHCRC) is verified, and the trailer's CRC-32 and ISIZE
  are checked by the push that completes each field; a member whose trailer
  never arrived -- empty or truncated input -- reports the incomplete-data
  error on `close()` and `closed`, however the close lines up with a
  readable `cancel()`, while a complete member still closes cleanly; bytes
  after the member report the trailing-bytes error; a `deflate` or
  `deflate-raw` stream reports the same trailing-bytes error for input past
  its end. The encoders write Workerd's bytes: zlib level 7, gzip with
  mtime 0, XFL 0 and OS 3, and a `deflate` stream whose zlib header is
  `78 9c` with an Adler-32 over exactly the bytes the encoder consumed, so
  a byte comparison of compressed output agrees with Workerd, chunked or
  not.
- `releaseLock()` recomputes backpressure after dropping the released
  writer's queued writes and keeps the dispatched write's size in the queue
  total, so a new writer's `ready` and `desiredSize` settle exactly as on
  Workerd; `ready` follows backpressure alone, staying pending behind a
  queued close while the stream is over its high-water mark and resolving
  when the close lands. `desiredSize` keeps reporting the queue formula
  while the stream is erroring (it can go negative) instead of `null`. A
  locked stream reports `This WritableStream is currently locked to a
  writer.` or `This ReadableStream is currently locked to a reader.`, in
  `pipeTo`/`pipeThrough` as well (Workerd's `pipeTo` writable message has
  no trailing period; `pipeThrough`'s does), and cancelling a locked stream
  reports the reader message too. A `pipeTo` onto a destination a previous
  pipe already closed is refused up front with `This destination writable
  stream is closed.`.
- Byte streams cross isolate boundaries on the same node as part of
  Durable Object RPC, in both directions: a `ReadableStream` your cell
  returns reads chunk by chunk, and a `WritableStream` it returns accepts
  writes, closes, and aborts. A `ReadableStream` in call arguments
  crosses the other way, pumped caller-side through a bounded host
  channel the cell pulls (see RPC above). Only byte chunks cross that
  channel: a non-bytes chunk fails the stream with a disconnect rather
  than mangling it. Nothing here expires on a timer.

### [WebSockets](https://developers.cloudflare.com/workers/runtime-apis/websockets/)

- `binaryType` defaults to `"blob"` for a compatibility date on or after
  2026-03-17 and for a deployment with no `compatibility_date`, so a binary
  message arrives as a `Blob`; an older date keeps `"arraybuffer"`, and
  `websocket_standard_binary_type` / `no_websocket_standard_binary_type`
  forces either. Setting both flags refuses startup. Setting
  `"arraybuffer"` switches the next message. Hibernation does not follow it:
  `webSocketMessage(ws, message)` always receives an `ArrayBuffer`.
- `send()` on a socket that neither `accept()` nor
  `state.acceptWebSocket()` claimed throws, instead of dropping the frame.
  Calling `send()` on a `new WebSocket()` still in `CONNECTING` throws
  workerd's default `TypeError` (the same accept refusal), not
  `InvalidStateError`. `close()` while `CONNECTING` enters workerd's
  released state: `readyState` reads `OPEN` and `send()` drops payloads into
  `bufferedAmount` until the cancelled handshake settles with `error` and
  `close` (`1006`, reason `"Failed to establish websocket connection"`).
  A valid second `close()` in the released state is a no-op that leaves
  `readyState` reading `OPEN`; invalid code or reason validation still
  throws first, and an invalid close code reports
  `InvalidAccessError: Invalid WebSocket close code: <code>.`. A failed
  dial fires `error` then `close` with code `1006` and that same
  connection-failure reason. A refused dial reports
  `Error("Network connection lost.")`; a non-101 handshake response reports
  a `TypeError` naming the expected `101` status and the received status,
  matching workerd's error messages.
- `accept()` on a `new WebSocket()` refuses while `CONNECTING`
  (`TypeError: Websockets obtained from the 'new WebSocket()' constructor
  cannot call accept`) and once it has been closed or settled
  (`TypeError: Can't accept() WebSocket that was already used in a
  response.`). Sockets obtained from a fetch response upgrade still accept
  through `accept()`.
- `close()` follows workerd's closing handshake state machine: a local
  `close()` leaves `readyState` CLOSING until the peer's Close frame arrives
  (or the connection drops), then CLOSED; a second `close()` is a silent
  no-op (arguments are still validated first). With
  `web_socket_auto_reply_to_close` (default for compatibility dates on or
  after 2026-04-07) a received Close frame is answered automatically before
  the close event fires, so the event sees CLOSED; `accept({ allowHalfOpen:
  true })` or `web_socket_manual_reply_to_close` leaves it CLOSING until the
  application calls `close()`. `send()` after `close()` throws workerd's
  `TypeError("Can't call WebSocket send() after close().")`, in CLOSING or
  CLOSED. This applies to both ends of an accepted pair, sockets handed off in
  a 101 response, raised fetch-upgrade sockets, and hibernatable sockets.
- `send(Blob)` sends the Blob's bytes as a binary frame, in order with the
  string and buffer sends around it, instead of sending `"[object Blob]"`.
- `onopen`, `onmessage`, `onclose` and `onerror` are enumerable accessor
  attributes on `WebSocket.prototype` with HTML event handler semantics:
  they read `null` before assignment, retain a non-callable object without
  invoking it, deactivate on primitive assignment, and occupy one
  listener-list position across reassignment so handlers run in
  registration order with `addEventListener()`. Handlers run with the global
  object as `this` (workerd's JSG attribute receiver); a listener removed or
  a handler cleared mid-dispatch does not run from the dispatch snapshot;
  an unmanaged own `on<type>` data property runs before regular listeners.
- `websocket_standard_url_and_extensions` parses the constructor URL with
  the WHATWG URL parser, maps `http:`/`https:` to `ws:`/`wss:`, reports the
  serialized URL from `url`, compares offered protocols
  case-insensitively, rejects fragments, and reports unselected `protocol`
  and `extensions` as `""` after the connection opens;
  `websocket_legacy_url_and_extensions` opts out. Without the flag the
  legacy constructor keeps the input URL, validates with workerd's
  `scheme://authority` rules (rejecting relative/whitespace/case-mangled
  forms and non-ASCII hosts that the WHATWG parser accepts), and reports
  `null` for an unselected `protocol`/`extensions` after open. A numeric
  constructor argument is treated as a URL string and refused as invalid in
  both modes, as workerd does. Setting both flags refuses startup.
- Same-isolate `WebSocketPair` traffic between a regular-accepted end and a
  `state.acceptWebSocket()`-accepted end reaches the DO's
  `webSocketMessage`/`webSocketClose`/`webSocketError` handlers in pipe
  order, with `getWebSockets()` listing, tags, `serializeAttachment()`, and
  the auto-response pair working on the hibernation-accepted end. Handler
  exceptions are reported without closing the socket, and the close handler
  observes `readyState` CLOSING until it calls `close()`.
- Accepting an already accepted socket with `acceptWebSocket()` throws, and
  `setWebSocketAutoResponse(null)` throws; call it with no argument to
  clear the pair. A `new WebSocketPair()` has no own `length`.
- An outbound Worker socket closes when its event and `waitUntil` work
  end. A socket returned in the response stays open.
- Each isolate-polled input queue has a 1 MiB budget for non-terminal
  frames. A message larger than 1 MiB uses the complete budget.
- If your isolate stops polling, Cello discards unread frames during
  cleanup. A later pull reports an abnormal close.
- Each pipe direction between two ends is bounded twice: at most 16 MiB
  may wait in its output channel (the admission cap), and at most 16 MiB
  may sit staged upstream of its destination (the staging cap) — another
  isolate's input queue, a cell dispatch, or the socket itself. Admission
  bytes release when the pipe's forwarder receives a frame, and staged
  bytes when its send completes, so a direction with a full staging queue
  can still admit up to another 16 MiB into its output channel: the two
  limits are separate, not one 16 MiB aggregate. Either cap polices only
  bytes already held ahead of each frame: one message up to the 32 MiB
  message cap below passes whatever small backlog precedes it, so a
  heartbeat staged ahead never dooms the large message behind it. A
  backlog already at either cap still ends the pipe loudly, as does a
  frame larger than one message. Each ledger therefore holds at most just
  under its cap plus one message, so the transient worst case per
  direction is just under twice that (about 96 MiB). A flood past either
  cap ends the pipe loudly instead of growing host memory without bound:
  both ends observe close code 1011 with `wasClean: false`, an abnormal
  host-originated close no peer sent. Only staged bytes count against the
  cap: handler runtime stays unbounded, so a slow `webSocketMessage`
  handler never trips it, and a slow but live peer still drains fully —
  ordinary data writes never time out. Only the closing writes run under
  a 5-second progress bound — the close flush, the automatic ping/pong and
  close replies, and the loud-1011 attempts — and each frame delivered
  restarts the wait.
- A single WebSocket message — one frame or fragments assembled — is
  bounded at 32 MiB, Cloudflare's own message size limit: a peer that
  fragments past it ends the socket loudly with close code 1009 (Message
  Too Big) instead of growing host memory without bound, and your cell
  observes the 1009 as an abnormal application close. Each frame is held
  to what its message has left, so a frame that would pass the cap is
  refused from its header before its payload is read. A single message up
  to this cap also passes each 16 MiB pipe stage above whatever small
  backlog precedes it. Bytes held while a message is read do not count
  against the 16 MiB staging cap above: up to 32 MiB of assembly plus the
  WebSocket parser's read buffer, which can keep about twice the largest
  frame (about 64 MiB). The worst case per socket is therefore under about
  100 MiB plus one staged budget and the message ahead of it (just under
  16 MiB plus one message).
- Socket delivery is best-effort: if a 1011 attempt times out, the local
  pipe still reports 1011 but the wire peer may see an abnormal
  disconnect with no Close frame. Likewise, a write that stops mid-frame
  poisons the socket: no further frame is ever written after it, and the
  transport drops instead — the peer sees a truncation, never a terminal
  frame parsed as a continuation of the unfinished one.
- A close queued behind data still delivers every frame first, in order,
  while the peer can make progress; a peer that stopped reading ends the
  pipe instead of blocking closure.
- A WebSocket transport cannot move to a new cell owner. Your client must
  reconnect with the same application operation ID.
- A tunneled connection forwards the owner's Close without an additional
  Close. If the owner connection fails between frames before a Close, the
  ingress sends code 1012. If a frame is incomplete, the ingress closes
  the transport instead.
- `acceptWebSocket()` throws above 90 percent of the V8 heap limit.
- A response with a WebSocket to a request without `Upgrade: websocket`
  fails, as in workerd. Your Durable Object's `stub.fetch()` call then
  rejects, and an HTTP client receives status 500. The server end of the
  socket receives a close event with code 1006.
- Your Durable Object's `stub.fetch()` call rejects when the handler
  fails, on the owner node and on any other node. A failure on another node
  reports the same value a local owner would: the class is kept (an `Error`
  subclass stays that class, a `DOMException` stays one, a thrown object
  crosses by value), every object carries the `remote` marker, and a stack
  is its first line only. Two bounded exceptions apply to a remote owner: a
  thrown object whose clone does not fit the 64 KiB peer handler-failure
  body arrives as an `Error` carrying its message, and an owner running an
  older release reports its text message as an `Error` instead. Both are
  rolling-upgrade or bound cases; neither turns the failure into an
  application response.
- A Worker Loader worker (`env.LOADER`) answers a WebSocket upgrade the
  same way: a `101` response carrying `webSocket` routes to its target
  whether the loaded worker made the socket itself or forwards the
  upgrade to a Durable Object.
- `close()` sends 1000–4999 except the reserved no-status codes 1004,
  1005, 1006, and 1015, which stay refused. Codes 1001–1014 that the old
  WHATWG-only rule rejected now close, so a 1008 policy-violation refusal
  reaches the peer instead of throwing.
- A Durable Object can open an outbound WebSocket after it answers: the
  dial routes by the object's cell, not by the dead request.

### [Web Crypto](https://developers.cloudflare.com/workers/runtime-apis/web-crypto/)

- `webcrypto_modern_algorithms` exposes the modern WebCrypto set:
  SHA3-256/384/512 digests; cSHAKE256 and TurboSHAKE256 dictionaries;
  ChaCha20-Poly1305; ML-KEM-768/1024, ML-DSA-44/65/87, and
  MLKEM768-X25519; `getPublicKey()`; AKP JWKs; and static
  `SubtleCrypto.supports()`. Without the flag those methods are absent and
  the algorithms report `NotSupportedError`.
- HMAC accepts MD5, SHA-1, SHA-256, SHA-384, and SHA-512.
- ECDSA supports only the P-256 curve with SHA-256, so a request that
  names a different curve or hash for a P-256 key is refused with
  `NotSupportedError`. Workerd accepts a mismatched curve/hash pair on the
  request, so callers written against it may need the request corrected.
- AES-GCM accepts any non-empty IV length and the authentication tag
  lengths 32, 64, 96, 104, 112, 120, and 128 bits.
- RSA-OAEP accepts SHA-1, SHA-256, SHA-384, and SHA-512. A nonempty label
  must contain valid UTF-8.
- AES-KW wraps and unwraps (RFC 3394; an IV mismatch fails the unwrap). A
  symmetric key imports and exports as `raw` bytes and as `jwk` with
  `kty: "oct"`.
- Ed25519 signs and verifies, and `NODE-ED25519` names the same
  algorithm. A signature from one spelling verifies under the other.
  With `webcrypto_ed25519_spec_verify` (implied for compatibility dates on or
  after 2027-01-12, and without a compatibility date), `verify()` returns
  false for wrong-length signatures and
  for small-order public keys or R points; without it, wrong-length
  signatures reject with `OperationError` (`Invalid [NODE-]Ed25519 signature
  length N`) and small-order points are accepted, as in workerd.
- X25519 derives bits and keys. A peer key of a low order gives a shared
  secret of all zero bytes, so `deriveBits()` rejects that key instead.
- A `CryptoKey`'s `algorithm` and `usages` are fresh frozen copies on each
  read, and the key's state is held outside the JavaScript object. Assigning
  to the copy throws in strict mode, where workerd's socket copy accepts the
  assignment and ignores it; the key's behaviour is the same either way.
- An Ed25519 or X25519 public key uses its 32-byte point for the `raw`
  format, so `importKey()` and `exportKey()` both carry the point alone.
- An EC public key imports and exports the uncompressed point as `raw`.
- An invalid EC or OKP JWK point is a `DataError` `DOMException`, and
  `deriveBits()` converts a fractional bit length with WebIDL unsigned-long
  truncation (`2.5` -> 2 bits).
- Asymmetric and symmetric JWK exports carry `ext`, `key_ops`, and the JOSE
  `alg` in workerd's field order, and JWK imports validate `ext`, `use`,
  `key_ops`, curve, and `alg` in workerd's order.
- RSA JWK imports are stricter than workerd in four ways: an even modulus,
  repeated `p`/`q` prime factors, a `d`-only private key, and CRT
  `dp`/`dq`/`qi` values that do not match the key are refused.

### [Web standards](https://developers.cloudflare.com/workers/runtime-apis/web-standards/)

`AbortSignal.timeout()` never keeps its event (or its admission slot)
alive: the timer is unreferenced, so it fires or dies with the request,
whichever comes first, and carries no timer id or cancellation.

The global object reports `ServiceWorkerGlobalScope` as its
`Symbol.toStringTag`, `globalThis.origin` is the string `"null"`, and the
interface constructors workerd defines exist here too — `Crypto`,
`Navigator`, `Performance*`, `FetchEvent`, `ScheduledEvent`, `TailEvent`,
`TraceEvent`, `PromiseRejectionEvent`, `WorkerGlobalScope`,
`ServiceWorkerGlobalScope`, and `Body` — so feature detection and
`instanceof` agree. Only `PerformanceMark` and `PerformanceObserver` are
constructible from script; every other one throws `TypeError: Illegal
constructor`. `crypto` is a `Crypto` instance and `navigator` a `Navigator`
instance (with `platform` `""` and `sendBeacon`). `reportError` exists and
dispatches the global `error` event synchronously, with workerd's
`Uncaught <value>` message; `URL.createObjectURL` and `URL.revokeObjectURL`
exist and throw workerd's
`Error: URL.createObjectURL() is not implemented`, because it does not
implement them either.

Three globals Cello used to expose have been removed to match workerd:
`DigestStream` (it remains at `crypto.DigestStream`), `FileReader`, and the
internal `DurableObjectRoutingError`. `Temporal` and
`Date.prototype.toTemporalInstant` come from V8's temporal implementation
behind the `temporal` compatibility flag, on by default for compatibility
dates on or after 2026-12-01; without the flag both are deleted before user
code runs. `Temporal.Now` reads the same I/O-frozen clock as `Date.now()` and
`performance.now()` inside a turn instead of advancing with V8's native wall
clock. `MessageEvent` is constructible with workerd's
`data`/`origin`/`lastEventId`/`source`/`ports` and its own non-writable
properties. A `CompressionStream`/`DecompressionStream` accepts `brotli`
(byte-identical to workerd's output), stringifies a present format argument,
and rejects an unknown format with workerd's own TypeError. A `structuredClone` of a compiled
`WebAssembly.Module` throws `Error: Unable to deserialize cloned data.`, as
on workerd, so a module never crosses the clone boundary.

### Code generation

A Worker has no code generator, as on Cloudflare. `eval()`, `new Function()`
and `Function(...)` throw `EvalError: Code generation from strings disallowed
for this context`, and compiling wasm from JavaScript bytes — `new
WebAssembly.Module(bytes)`, `WebAssembly.compile()` and
`WebAssembly.instantiate(bytes)` — throws `CompileError: Wasm code generation
disallowed by embedder`. A library that probes `eval` inside `try`/`catch`
just detects no support and keeps running.

`WebAssembly.validate()` reads the bytes without compiling them and still
answers. `WebAssembly.Memory`, and `WebAssembly.instantiate()` of an
already-compiled `WebAssembly.Module` are not code generation and still work.
A `.wasm` file imported by the bundle is compiled ahead of time (Wrangler's
`CompiledWasm` rule, or the `no_bundle` sibling scan), so its default export
is a `WebAssembly.Module` and a wasm-bindgen or workers-rs bundle runs
unchanged. With `wasm_source_url_support`, on by default for compatibility
dates on or after 2026-12-01, each bundled Wasm module compiles with a source
URL, so stack frames read `<source URL>:wasm-function[...]`: under the new
module registry (`new_module_registry`, on by default for compatibility dates
on or after 2026-11-17) the source URL is a percent-encoded
`file:///bundle/<module>` URL, while `legacy_module_registry` uses the bare
module name. Without `wasm_source_url_support` V8 names the module
`wasm://wasm/<hash>`. A Worker Loader loaded Worker follows its own
compatibility setting (including its module registry flag) and recompiles the
module when that setting differs.
See [WebAssembly](wasm.md).

### Module identities and `import.meta`

With `new_module_registry`, on by default for compatibility dates on or after
2026-11-17 and when no date is set, bundle modules are identified by
percent-encoded `file:///bundle/<module>` URLs, matching workerd. Stack frames
name their module by that URL (`at file:///bundle/worker.js:L:C`), and relative
or bare import specifiers, dynamic `import()`, and query/fragment-bearing
imports resolve against the importing module's URL. `import.meta` exposes
`url`, `main` (true for the main module), `filename` and `dirname` for `file:`
URLs, and `resolve(specifier)` (equivalent to `new URL(specifier,
import.meta.url).href`, mapping bare Node builtin names to `node:`).

Specifiers in a builtin namespace (`node:`, `cloudflare:`) ignore any query
or fragment (`node:fs?x` is the same module as `node:fs`), and under
`nodejs_compat_v2` Node's `sys`/`node:sys` aliases and bare builtin names map
to their canonical `node:` module before resolution; a query or fragment on a
bare builtin name makes it a regular bundle specifier, as in workerd. Python
Workers force the legacy registry even when
`new_module_registry` is configured, while the reported compatibility flag
keeps its configured value. In a Worker Loader bundle, plain-string module
names must end in `.js` or `.py` (explicit module objects are exempt). Under
the new registry `cloudflare:`, `workerd:` and `data:` module names are
refused before registration; under the legacy registry only the plain-string
extension rule applies (so an explicit `text` module named `data:helper.js`
loads, as in workerd). Explicit
module objects also support `cjs` (CommonJS modules with `exports`, `require`,
`module`, `__filename` and `__dirname`, whose `module.exports` is the default
export), `text` (a string default export), `data` (a fresh `ArrayBuffer`
default export), and `json` (the parsed JSON value as the default export),
under both registries with the same module URLs and resolution rules. A `py`
module in a JavaScript bundle is refused with workerd's TypeError; Python
entry points cannot be loaded through the Worker Loader in Cello.

 `legacy_module_registry` opts out on a dated Worker, and compatibility dates
before 2026-11-17 keep the legacy behavior: stack frames use bare module names
(`worker.js:L:C`) and `import.meta` is an empty object. Durable Objects and
service-binding Workers use their own compatibility settings, and a Worker
Loader loaded Worker uses its own date and flags with the same
`file:///bundle/` base and its `mainModule` name.

Node builtins resolve only when `nodejs_compat` or `nodejs_compat_v2` is in
effect — implied for compatibility dates on or after 2026-08-04 — matching
workerd's node compat gate; without it, `node:*` specifiers become ordinary
missing module URLs. `node:process` stays importable even without Node
compatibility, and `node:async_hooks` is also available under `nodejs_als`.
The bare Node names (and `import.meta.resolve` mapping of them) require
`nodejs_compat_v2` (implied by `nodejs_compat` for dates on or after
2024-09-23, and default on for dates on or after 2026-08-04); without it a
bare name such as `util` or `fs` resolves as a bundle specifier. The
`nodejs_compat_v2` gate also controls the Node globals: `process`, `Buffer`,
`global`, `setImmediate` and `clearImmediate` are absent without it, while
`node:process` still resolves to the process object.
`node:fs` and `node:os` require `enable_nodejs_fs_module` /
`enable_nodejs_os_module` (implied by `nodejs_compat` for dates on or after
2025-09-15; `disable_nodejs_fs_module` / `disable_nodejs_os_module` opt out);
`node:fs/promises` does not require the fs switch. `process.getBuiltinModule`
maps bare Node names regardless of `nodejs_compat_v2` but returns `undefined`
for modules the compatibility gates do not expose. A Worker Loader module may
shadow a builtin by name (for example `node:util`); bundle modules resolve
before the builtin bundle. In the legacy registry, `require()` follows
`export_commonjs_namespace` (opt out of `export_commonjs_default`) and
`require_returns_namespace` (opt out of `require_returns_default_export`,
default on for dates >= 2026-01-22), and
`disable_top_level_await_in_require` / `enable_top_level_await_in_require`
(default on for dates >= 2024-12-02) gate top-level await in synchronous
`require()`. The new registry always rejects top-level await in `require()`
with workerd's `Top-level await is not supported in this context for module:
<url>` error, while legacy `require()` uses `Top-level await in module is not
permitted at this time.` or `Top-level await in module is unsettled.`.

### [Performance and timers](https://developers.cloudflare.com/workers/runtime-apis/performance/)

`performance.timeOrigin` is `0`, and `performance.now()` matches
`Date.now()`. Both clocks advance at an I/O boundary and stay fixed
during JavaScript execution.

`performance` is a `Performance` instance with workerd's interface: marks,
measures and their entry classes (`PerformanceEntry`, `PerformanceMark`,
`PerformanceMeasure`, `PerformanceResourceTiming`), `getEntries*`,
`clearMarks`/`clearMeasures`/`clearResourceTimings`,
`setResourceTimingBufferSize`, `markResourceTiming`, `toJSON`, `timerify`,
`eventLoopUtilization`, `eventCounts`, and `nodeTiming` (all-zero node
timings; there is no libuv loop). `PerformanceObserver` exists with
`supportedEntryTypes` `["mark", "measure"]`, but never delivers a callback
inside a request — measured on workerd 1.20261121.1, and `takeRecords()`
returns an empty array on both.

A timer returns a `Timeout` object rather than a number: `refresh()`,
`ref()`, `unref()`, `hasRef()`, `close()` (returning the handle), and a
numeric primitive. `clearTimeout`/`clearInterval` accept either the handle or
its numeric value. A non-function callback throws workerd's TypeError
synchronously. Mark and measure names are coerced as DOM strings (a Symbol
throws `TypeError`). `detail` accepts any value and is stored as a structured
clone on the mark or measure: a missing or `undefined` detail reads back as
`null` and is omitted by `toJSON()`, an explicit `null` is kept, and an
uncloneable value throws `DataCloneError` and records no entry. `mark()` and
`PerformanceMark` reject a negative `startTime` with `TypeError`. `measure()`
validates options like workerd: an options object carrying any field must
include `start` or `end`, and may not include `start`, `end` and `duration`
together; negative `start`, `end`, or `duration` throw `TypeError`,
`PerformanceTiming` mark names throw `TypeError`, and a missing mark throws a
`SyntaxError` `DOMException` naming the first missing mark (end before start).

### [Node.js compatibility](https://developers.cloudflare.com/workers/runtime-apis/nodejs/)

- Cello implements `node:assert`, `node:async_hooks`, `node:buffer`,
  `node:diagnostics_channel`, `node:events`, `node:fs`, `node:os`,
  `node:path`, `node:stream`, `node:timers/promises`, and `node:util`.
- `node:diagnostics_channel` does not export messages to a tail Worker.
- `node:crypto` does not implement Diffie-Hellman, streaming signatures,
  ciphers, RSA-PSS, or DSA signatures and key generation.
- `node:crypto` implements `scrypt`/`scryptSync` with Node's parameters
  and defaults (`N`/`cost` 16384, `r`/`blockSize` 8,
  `p`/`parallelization` 1, `maxmem` 32 MiB).
- `node:crypto.randomUUIDv7()` returns an RFC 9562 version 7 UUID and
  validates `options` (including `disableEntropyCache`) like Node.
- `KeyObject.toCryptoKey()` applies the requested algorithm,
  extractability, and usages to an asymmetric key.
- `KeyObject.export()` refuses a non-extractable key
  (`TypeError: Unable to export non-extractable key`), matching workerd. Node
  exports the material with a `DEP0204` deprecation warning instead.
- `node:zlib` implements only the synchronous gzip and deflate functions.
- `node:fs` provides `access`, `mkdir`, `realpath`, `stat`, `lstat`,
  `readFile`, `writeFile`, `writeFileSync`, `appendFile`,
  `appendFileSync` (plus `fs.promises`), and read/write streams. `/tmp`
  is writable and request-local: `writeFile` truncates unless
  `{ flag: "a" }` appends, `createWriteStream` writes chunks as they
  arrive, and anything that would push a request past
  `CELLO_TMP_MAX_BYTES` (default 64 MiB) fails with `ENOSPC`, while an
  overwrite frees the replaced bytes. `/bundle` is read-only and holds
  the Worker modules, and it is also `process.cwd()`, so a relative path
  resolves onto them. The entry module is projected as `worker.js`, while
  workerd uses the configured `main` name.
- `node:url` provides `pathToFileURL`/`fileURLToPath` plus the WHATWG URL
  API (including the global `URLPattern` on the named and default exports),
  with POSIX path rules only.
- `node:util.MIMEType.parse(input)` returns a parsed `MIMEType` or `null` for
  invalid input and has `length` 1.
- The global `process` matches workerd for each field that it defines,
  such as `process.execPath`, `process.argv`, `process.title`,
  `process.version` (`v22.23.4`, or `v24.22.2` with
  `nodejs_process_version_24` / compatibility dates on or after
  2026-11-24), `process.versions` (the same 28 keys, only `node` carrying
  a value matching `process.versions.node`) and `process.cwd()`
  (`/bundle`). Other fields, such as `process.kill` and
  `process.features`, are undefined.
- `Buffer` matches workerd's shape: `Buffer.poolSize` is `0` and
  read-only, so `Buffer.from`/`allocUnsafe` never allocate out of a pool;
  `Buffer.length` is `3`; `Buffer.prototype.inspect` prints Node's 50-byte
  hex dump; and `offset`/`parent` exist as enumerable accessors.
- `Iterator.prototype.includes`, `Iterator.prototype.join`, `Iterator.zip`
  and `Iterator.zipKeyed` exist, as on workerd; V8 15.2 still gates them,
  so Cello enables the flags (`--js-iterator-includes`,
  `--js-iterator-join`, `--js-joint-iteration`) at startup.
- `reportError` describes its value with V8's own no-side-effects
  describer, never the guest `toString` and never a Proxy trap: a
  `Proxy` (revoked ones included) is described by V8, and
  `Object.create(null)` reports `Uncaught [object Object]` rather than
  throwing. The event's `error` member is the reported value itself. A
  `DOMException` reports its `name: message` where workerd's describer
  finds none (workerd exposes those members as accessors).
- The Cello bundler supports a synchronous CommonJS `require()` of a
  Node.js built-in module. A raw ESM Worker has no global `require()`.
- A Node.js built-in module object is writable, so a dependency such as
  `graceful-fs` can patch it at load. The patch stays in its isolate.
- An import of another Node.js module succeeds, but its first call throws
  an error.

### [Cache](https://developers.cloudflare.com/workers/runtime-apis/cache/)

See [Cache](../services/cache.md) for the full behavior, freshness
rules, and limits.

- The cache is per-node and in-memory: entries survive across isolates of
  one script on one node, never cross scripts, and never cross nodes.
- `fetch()` neither reads nor populates the cache, and `cf.cacheKey` is
  unsupported; the request URL is the whole key.
- No API purges by `Cache-Tag`; purge by URL with `delete`.
- `Cache.add`, `Cache.addAll`, `Cache.matchAll`, `Cache.keys`,
  `CacheStorage.delete`, `CacheStorage.match`, `CacheStorage.has`, and
  `CacheStorage.keys` exist as on workerd, but every call throws workerd's
  `Error: Failed to execute '…': the method is not implemented.` — workerd
  1.20261121.1 does not implement them, and matching that keeps a bundle's
  feature detection and failure path identical.

### [TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/)

- A socket cannot outlive its event. Your Durable Object must reconnect
  during a later event.
- Cello verifies a TLS server against its bundled Mozilla root store.
- Cello does not block the destination ports that Cloudflare blocks. Your
  fleet network controls the egress policy.

### BroadcastChannel

The class exists so that your bundle loads, but its constructor throws.

## Compatibility flags

Cello honors these compatibility flags:

- `delete_all_deletes_alarm`
- `js_rpc`
- `fetcher_no_get_put_delete`
- `sqlite_vec`
- `websocket_standard_binary_type`, implied for compatibility dates on or
  after 2026-03-17; `no_websocket_standard_binary_type` opts out
- `web_socket_auto_reply_to_close`, implied for compatibility dates on or
  after 2026-04-07; `web_socket_manual_reply_to_close` opts out. With it on, a
  received Close frame is answered automatically and `readyState` is CLOSED
  when the close event fires; `accept({ allowHalfOpen })` overrides it.
- `websocket_standard_url_and_extensions` (opt-in, no implied date);
  `websocket_legacy_url_and_extensions` opts out. Setting both refuses
  startup.
- `sql_boolean_text`, implied for compatibility dates on or after
  2026-11-24; `no_sql_boolean_text` opts out. Setting both refuses startup.
- `webcrypto_modern_algorithms` exposes the modern WebCrypto algorithms and
  helpers listed under Web Crypto. `experimental` does not enable it.
- `enable_request_signal`, implied for compatibility dates on or after
  2026-11-17; `disable_request_signal` opts out. A client disconnect
  aborts the incoming request's `signal`; without the flag the signal
  stays silent while every other await still settles normally.
- `pipe_to_backward_propagation`, implied for compatibility dates on or
  after 2026-11-17; `no_pipe_to_backward_propagation` opts out. Setting both
  refuses startup. A destination error or cancel rejects the `pipeTo`/
  `pipeThrough` pipe promise with the destination's error once the source
  cancel settles (or with the cancel's error if it fails) instead of
  resolving `done`.
- `fetch_redirect_error`, implied for compatibility dates on or after
  2026-12-22; `no_fetch_redirect_error` opts out. Enables
  `redirect: "error"` on `Request` and rejects redirect statuses in
  `fetch()`. Setting both refuses startup.
- `fetch_invalid_response_type_error`; `fetch_invalid_response_legacy_error`
  opts out. Malformed response heads and failed connections reject
  `fetch()` with `TypeError` instead of `Error`. Setting both refuses
  startup.
- `temporal`, implied for compatibility dates on or after 2026-12-01;
  `no_temporal` opts out. Exposes the `Temporal` global and
  `Date.prototype.toTemporalInstant`; without it both are removed.
- `nodejs_process_version_24`, implied for compatibility dates on or after
  2026-11-24; `no_nodejs_process_version_24` opts out.
  `process.version`/`process.versions.node` report `v24.22.2`/`24.22.2`
  instead of `v22.23.4`/`22.23.4`.
- `wasm_source_url_support`, implied for compatibility dates on or after
  2026-12-01; `no_wasm_source_url_support` opts out. Bundled Wasm stack
  frames use the module's source URL instead of `wasm://wasm/<hash>`.
- `new_module_registry`, implied for compatibility dates on or after
  2026-11-17 and when no compatibility date is set; `legacy_module_registry`
  opts out. JS module stack frames, `import.meta.url`, module resolution and
  bundled Wasm source URLs use percent-encoded `file:///bundle/...` URLs under
  the new registry, and bare module names (with an empty `import.meta`) under
  the legacy registry.
- `nodejs_compat` (implied for compatibility dates on or after 2026-08-04;
  `no_nodejs_compat` opts out) and `nodejs_compat_v2` (implied by
  `nodejs_compat` on or after 2024-09-23 and by date on or after 2026-08-04;
  `no_nodejs_compat_v2` opts out) enable Node builtins; either enables the
  `node:` module surface, while `nodejs_compat_v2` also enables bare builtin
  name resolution, the Node globals (`process`, `Buffer`, `global`,
  `setImmediate`, `clearImmediate`) and bare mapping in `import.meta.resolve`.
- `nodejs_als` / `no_nodejs_als`: expose `node:async_hooks` without Node
  compatibility.
- `enable_nodejs_fs_module` / `disable_nodejs_fs_module` and
  `enable_nodejs_os_module` / `disable_nodejs_os_module`: gate `node:fs` and
  `node:os`; both are implied by `nodejs_compat` for dates on or after
  2025-09-15.
- `export_commonjs_default` / `export_commonjs_namespace`,
  `require_returns_default_export` / `require_returns_namespace`, and
  `disable_top_level_await_in_require` /
  `enable_top_level_await_in_require` follow workerd's legacy-registry
  `require()` semantics and defaults.
- `rpc_dispose_cancels_call`, implied for compatibility dates on or after
  2027-01-12; `no_rpc_dispose_cancels_call` opts out. Disposing an in-flight
  RPC call promise (and `Fetcher.scheduled()` when installed) cancels it and
  rejects with an `AbortError`; without it disposal only disposes the RPC
  result when the call completes and an installed `scheduled()` has no
  `Symbol.dispose`.
- `service_binding_extra_handlers`, experimental and off by default: installs
  `Fetcher.scheduled()` on service bindings; without it `scheduled()`
  resolves through the RPC wildcard with RPC disposal semantics.
- `offpeak_location_hint` (or `experimental`): `DurableObjectNamespace.get()`
  accepts `locationHint: "offpeak"`.
- `webcrypto_ed25519_spec_verify`, implied for compatibility dates on or
  after 2027-01-12; `no_webcrypto_ed25519_spec_verify` opts out. Setting
  both refuses deployment/startup.
- The static-assets navigation flags

Cello accepts every other flag without effect, except explicit flags whose
runtime behaviour it cannot provide. Those are refused loudly at `cello
deploy` and Worker Loader `load()` with an error naming the flag, instead of
being accepted as no-ops:

- `import_defer` (deferred module evaluation)
- `connect_handler_starttls` and `connect_handler_immediate_tls` (Cello has
  no inbound `connect()` handler)
- `udp_ingress`: refused when explicitly listed; its date-implied enablement
  (compatibility dates on or after 2026-12-16, or an omitted date) is
  accepted because its only effects — delivering UDP flows to a `connect()`
  handler and `Socket.prototype.protocol` — do not apply to Cello's
  fetch/DO-only Workers. `no_udp_ingress` opts out; setting both flags
  refuses deployment/startup.
- `wasm_esm_integration_builtins` is accepted as a flag. Cello fails loudly
  at Wasm compile/link only when a deployed or Worker Loader module actually
  imports a `wasm:*` builtin namespace (`wasm:js-string`,
  `wasm:js/string-constants`); modules that do not import `wasm:*` are
  unaffected.

Deployments already stored by an earlier Cello with these explicit flags or
without a `compatibility_date` are loaded with the unsupported features
inert (a warning names the flags), so upgrading does not strand existing
manifests.

`Cloudflare.compatibilityFlags` reports only the honored flags.

## Wrangler configuration

`cello deploy` accepts `wrangler.jsonc` or `wrangler.json`, not
`wrangler.toml`.

Your `name` must contain 1 to 63 lowercase ASCII letters, digits, or
internal hyphens. It cannot start or end with a hyphen.

The accepted top-level keys:

- `$schema`, `name`, `main`, and `no_bundle`
- `compatibility_date` and `compatibility_flags`
- `durable_objects` and `migrations`
- `assets`, `services`, `triggers`, and `vars`
- `ai`, `send_email`, and `version_metadata`
- `d1_databases`, `kv_namespaces`, `queues`, `workflows`,
  `r2_buckets`, and `artifacts`
- `worker_loaders` and `containers`
- `define` and `rules`
- `limits`

Any other top-level key, including `routes`, stops the deployment.

`limits` holds two keys:

- `cpu_ms`: the per-invocation CPU limit in whole milliseconds, from 1 to
  300000 (workerd's 5 minute ceiling), defaulting to 30000. Past it the event
  fails with `Worker exceeded CPU limit of N ms`.
- `subrequests`: the per-invocation cap on outgoing subrequests (global
  `fetch()`, service-binding calls including same-script AI/email backends,
  Durable Object stub `fetch()`/RPC calls, and `connect()`), a positive
  integer up to 4294967295. The failed attempt counts too, and past it the
  operation throws `Worker exceeded subrequest limit of N`.

Unknown `limits` sub-keys stop the deployment. See [Limitations](limits.md)
for what happens past the limit.

`ai` is an object: `{ "binding": "AI", "service": "<script name>" }`. The
service must be a deployed script; the binding calls it over HTTP on
`https://<service>/ai/<action>` (`run`, `models`, `toMarkdown`) with JSON
`{ "action", "model"?, "inputs", "options"?, "projectId"?, "aiToken"? }`,
taking `projectId` and `aiToken` from the deployment's `__PROJECT_ID` and
`__VOID_PROXY_TOKEN` vars when present. `send_email` is an array of
`{ "name", "destination_address"?, "allowed_destination_addresses"?,
"allowed_sender_addresses"?, "service" }` objects: the binding enforces the
allow-lists locally with workerd's `email from ... not allowed` / `email to
... not allowed` errors and delivers with `POST https://<service>/send` and
JSON `{ "from", "to": [string], "raw": base64 }`; non-2xx rejects with the
response's `error`/`message` (as `code`/`message`). `version_metadata` is
`{ "binding", "id", "tag", "timestamp" }` and exposes `{ id, tag, timestamp }`
on that binding name. `artifacts` is an array of `{ "binding", "namespace" }`
objects: the binding exposes the Cloudflare Artifacts Workers API over
repositories stored in the fleet bucket, and authenticated Git smart HTTP is
served at `/git/<namespace>/<repo>.git`. `remote: true` is refused because
Cello has no remote Cloudflare Artifacts service; omit it or set it to false.

`define` and `rules` go to the esbuild run. Each `define` value is a
JavaScript expression, as in Wrangler. A rule `type` must be `Text`,
`Data`, or `CompiledWasm`, and each glob must have the form `**/*.ext`
or `*.ext`, because esbuild selects a loader by extension. Two rules that
give one extension different types stop the deployment. Cello already
applies `CompiledWasm` to `**/*.wasm`, so only that type is valid for
`.wasm`. `no_bundle` skips esbuild, so `no_bundle` with `define` or
`rules` stops the deployment.

Deploy-time secrets come from `cello deploy --secrets-file PATH` (a JSON
object of string values or Wrangler-compatible dotenv lines, with dotenv
variable expansion from earlier entries and the process environment; JSON
`null` entries are dropped). Each entry becomes a `secret_text` binding
readable as `env.NAME`; an explicit entry replaces a config var of the same
name, a collision with any other binding stops the deploy, and unmentioned
secrets are inherited from the currently active deployment. `cello secret list`
prints names only from the active deployment, `cello secret put KEY` reads a
value from stdin and activates a new version, and `cello secret delete KEY`
activates a new version with that binding removed. Secret values are never
printed, but they are stored in plaintext in every immutable version manifest
in the fleet bucket, readable by anyone with bucket read access (including
every serving node's credential). Purging a value requires first
`cello secret delete KEY --name SCRIPT --bucket BUCKET`, then
`cello versions SCRIPT --bucket BUCKET` and
`cello discard SCRIPT=VERSION --bucket BUCKET` for each version containing it.
Activating an older version serves that version's secret snapshot; an
asset-only intermediate deployment has no secrets, so a worker → asset-only →
worker deploy sequence drops earlier inherited secrets. Deployments carrying secrets require the `secret-text-v1` node feature. A
`--dry-run` includes inherited secrets in its printed version only when a
bucket is supplied (`--bucket` or `CELLO_BUCKET`).

An asset-only project can omit `main`. `cello deploy` refuses an unsafe
asset path, and `.assetsignore` requires Wrangler.

See [Limitations](limits.md) for the operational limits.
