// The gate: every case here must produce the same transcript on workerd and
// on cello. A divergence is filed as an issue and its case removed until it
// passes; there are no expected-diff allowlists. `requests` is the scripted
// sequence, `body` an array of chunks sent as a chunked upload.

export const cases = [
  { name: "shape-fetch", fixture: "shape", path: "/fetch" },
  { name: "shape-binary", fixture: "shape", path: "/binary" },
  { name: "shape-streams", fixture: "shape", path: "/streams" },
  { name: "shape-events", fixture: "shape", path: "/events" },
  { name: "shape-crypto", fixture: "shape", path: "/crypto" },
  { name: "shape-details", fixture: "shape", path: "/details" },
  { name: "shape-bindings", fixture: "shape", path: "/bindings" },
  { name: "shape-websocket", fixture: "shape", path: "/websocket" },
  // #295: request headers carrying raw non-ASCII bytes (valid UTF-8
  // `caf` + U+00E9, a lone Latin-1 byte, and invalid sequences). The
  // Worker echoes what it sees as code-point lists; `{ bytes }` values
  // bypass string encoding in the runner so the bytes hit the wire exactly.
  {
    name: "header-non-ascii-bytes",
    fixture: "header-bytes",
    requests: [
      {
        path: "/headers",
        headers: {
          Cookie: { bytes: [0x78, 0x3d, 0x63, 0x61, 0x66, 0xc3, 0xa9] },
          "X-Broken": { bytes: [0x61, 0xe9, 0x62] },
          "X-Invalid": { bytes: [0x71, 0xff, 0x77, 0xc3] },
        },
      },
    ],
  },
  { name: "readable-basics", fixture: "streams", path: "/readable-basics" },
  { name: "readable-pull-order", fixture: "streams", path: "/readable-pull-order" },
  // #371: cancel() on a closed/errored/cancelled stream is a no-op.
  { name: "readable-cancel-states", fixture: "streams", path: "/readable-cancel-states" },
  { name: "readable-byob", fixture: "streams", path: "/readable-byob" },
  { name: "byte-read-order", fixture: "streams", path: "/byte-read-order" },
  { name: "identity-read-order", fixture: "streams", path: "/identity-read-order" },
  { name: "writable-order", fixture: "streams", path: "/writable-order" },
  { name: "writable-close-states", fixture: "streams", path: "/writable-close-states" },
  { name: "writable-abort-states", fixture: "streams", path: "/writable-abort-states" },
  { name: "writable-write-states", fixture: "streams", path: "/writable-write-states" },
  { name: "writer-released", fixture: "streams", path: "/writer-released" },
  { name: "writable-release-before-start", fixture: "streams", path: "/release-before-start" },
  { name: "writable-erroring-desired-size", fixture: "streams", path: "/erroring-desired-size" },
  { name: "decompression-close-after-error", fixture: "streams", path: "/decompression-close-after-error" },
  { name: "compression-string-chunks", fixture: "streams", path: "/compression-string-chunks" },
  { name: "compression-truncated-close", fixture: "streams", path: "/compression-truncated-close" },
  { name: "compression-abort-racing-push", fixture: "streams", path: "/compression-abort-racing-push" },
  { name: "compression-release-after-failure", fixture: "streams", path: "/compression-release-after-failure" },
  { name: "compression-gzip-header-crc", fixture: "streams", path: "/compression-gzip-header-crc" },
  { name: "compression-trailer-split", fixture: "streams", path: "/compression-trailer-split" },
  { name: "compression-cancel-then-abort", fixture: "streams", path: "/compression-cancel-then-abort" },
  // #262: writer.close() across a same-turn readable cancel, both orderings.
  { name: "compression-close-cancel-queued", fixture: "streams", path: "/compression-close-cancel?only=queued" },
  { name: "compression-close-cancel-inflight", fixture: "streams", path: "/compression-close-cancel?only=inflight" },
  { name: "compression-close-cancel-no-write", fixture: "streams", path: "/compression-close-cancel?only=no-write" },
  { name: "compression-close-cancel-cancel-first", fixture: "streams", path: "/compression-close-cancel?only=cancel-first" },
  { name: "compression-queued-write-cancel", fixture: "streams", path: "/compression-queued-write-cancel" },
  // #276: an invalid chunk rejects only its own write on compression streams.
  { name: "compression-invalid-chunk", fixture: "streams", path: "/compression-invalid-chunk" },
  { name: "decompression-invalid-chunk", fixture: "streams", path: "/decompression-invalid-chunk" },
  // #269: pipeTo onto a taken or closed destination, pipeThrough onto taken sides.
  { name: "pipe-to-destination-states", fixture: "streams", path: "/pipe-to-destination-states" },
  { name: "pipe-through-locked", fixture: "streams", path: "/pipe-through-locked" },
  // #270: close() racing writer.abort(), and empty DecompressionStream closes.
  { name: "compression-close-abort", fixture: "streams", path: "/compression-close-abort" },
  { name: "decompression-empty-close", fixture: "streams", path: "/decompression-empty-close" },
  // #270 round 2: cancel-only slot release, and abort over a failing flush.
  { name: "compression-cancel-releases-slot", fixture: "streams", path: "/compression-cancel-releases-slot" },
  { name: "compression-response-cancel-releases-slot", fixture: "streams", path: "/compression-response-cancel-releases-slot" },
  { name: "compression-pipe-fail-releases-slot", fixture: "streams", path: "/compression-pipe-fail-releases-slot" },
  { name: "compression-abort-failing-flush", fixture: "streams", path: "/compression-abort-failing-flush" },
  { name: "compression-encoder-chunks", fixture: "streams", path: "/compression-encoder-chunks" },
  { name: "locked-stream-messages", fixture: "streams", path: "/locked-stream-messages" },
  { name: "writable-ready-queued-close", fixture: "streams", path: "/writable-ready-queued-close" },
  { name: "compression-encoder-bytes", fixture: "streams", path: "/compression-encoder-bytes" },
  { name: "gzip-member-names", fixture: "streams", path: "/gzip-member-names" },
  { name: "compression-trailing-bytes", fixture: "streams", path: "/compression-trailing-bytes" },
  { name: "transform-error", fixture: "streams", path: "/transform-error" },
  { name: "transform-close-after-cancel", fixture: "streams", path: "/transform-close-after-cancel" },
  // #272: a plain TransformStream readable cancel racing an in-flight pipe.
  { name: "transform-pipe-cancel-idle", fixture: "streams", path: "/transform-pipe-cancel-idle" },
  { name: "transform-write-cancel-running", fixture: "streams", path: "/transform-write-cancel-running" },
  { name: "pipe-dest-error-completing", fixture: "streams", path: "/pipe-dest-error-completing" },
  { name: "transform-flush-cancel-drain", fixture: "streams", path: "/transform-flush-cancel-drain" },
  // #387: pipe_to_backward_propagation from compatibility date 2026-11-17.
  { name: "pipe-backward-cancel-idle", fixture: "streams-backward", path: "/transform-pipe-cancel-idle" },
  { name: "pipe-backward-dest-error", fixture: "streams-backward", path: "/pipe-dest-error-completing" },
  { name: "pipe-backward-cancel-fails", fixture: "streams-backward", path: "/pipe-dest-error-cancel-fails" },
  { name: "pipe-backward-prevent-cancel", fixture: "streams-backward", path: "/pipe-dest-error-prevent-cancel" },
  { name: "pipe-backward-dest-closing-idle", fixture: "streams-backward", path: "/pipe-dest-closing-idle" },
  { name: "pipe-backward-dest-closing-write", fixture: "streams-backward", path: "/pipe-dest-closing-write" },
  // #387: the same destination close-in-flight shapes on the old date.
  { name: "pipe-dest-closing-idle", fixture: "streams", path: "/pipe-dest-closing-idle" },
  { name: "pipe-dest-closing-write", fixture: "streams", path: "/pipe-dest-closing-write" },
  // #272 round 2: close-error pipes skip the source cancel, invalid chunks
  // report dead-stream state errors, parked-cancel keeps ready fulfilled,
  // and internal-stream writes after close() report the closed stream.
  { name: "pipe-close-error-no-cancel", fixture: "streams", path: "/pipe-close-error-no-cancel" },
  { name: "byte-transform-invalid-on-dead", fixture: "streams", path: "/byte-transform-invalid-on-dead" },
  { name: "transform-parked-cancel-ready", fixture: "streams", path: "/transform-parked-cancel-ready" },
  { name: "internal-stream-write-while-closing", fixture: "streams", path: "/internal-stream-write-while-closing" },
  { name: "gzip-large", fixture: "streams", path: "/gzip-large" },
  { name: "writable-backpressure", fixture: "streams", path: "/writable-backpressure" },
  { name: "tee-basic", fixture: "streams", path: "/tee-basic" },
  { name: "tee-of-tee", fixture: "streams", path: "/tee-of-tee" },
  { name: "tee-a-then-b", fixture: "streams", path: "/tee-a-then-b" },
  { name: "tee-cancel-branch", fixture: "streams", path: "/tee-cancel-branch" },
  { name: "tee-cancel-reason", fixture: "streams", path: "/tee-cancel-reason" },
  { name: "clone-both", fixture: "streams", path: "/clone-both" },
  { name: "transform-order", fixture: "streams", path: "/transform-order" },
  { name: "transform-backpressure", fixture: "streams", path: "/transform-backpressure" },
  { name: "identity-transform", fixture: "streams", path: "/identity-transform" },
  { name: "fixed-length", fixture: "streams", path: "/fixed-length" },
  // #280: an invalid chunk rejects only its own write on internal byte streams.
  { name: "identity-invalid-chunk", fixture: "streams", path: "/identity-invalid-chunk" },
  { name: "fixed-length-invalid-chunk", fixture: "streams", path: "/fixed-length-invalid-chunk" },
  // #280 round 2: overflow/close/write shapes, string chunks, abort shape.
  { name: "fixed-length-overflow-write-close", fixture: "streams", path: "/fixed-length-overflow-write-close" },
  { name: "identity-string-chunks", fixture: "streams", path: "/identity-string-chunks" },
  // #283: same-turn write+cancel on a plain transform, and a write landing
  // between abort() and its settlement on internal byte streams.
  { name: "transform-same-turn-cancel", fixture: "streams", path: "/transform-same-turn-cancel" },
  { name: "identity-fixed-write-during-abort", fixture: "streams", path: "/identity-fixed-write-during-abort" },
  // #290: plain-TransformStream abort() settles after writer.closed, with
  // and without a write parked in transform; plus the idle plain
  // WritableStream abort(err)-then-write() settlement order.
  { name: "transform-abort-order", fixture: "streams", path: "/transform-abort-order" },
  { name: "writable-abort-write-order", fixture: "streams", path: "/writable-abort-write-order" },
  // #318 review: a throwing sink abort's rejection value for a same-turn
  // write, and abort() racing an in-flight plain close that fails.
  { name: "writable-abort-throw-order", fixture: "streams", path: "/writable-abort-throw-order" },
  { name: "writable-abort-close-race", fixture: "streams", path: "/writable-abort-close-race" },
  { name: "gzip-roundtrip", fixture: "streams", path: "/gzip-roundtrip" },
  { name: "deflate-roundtrip", fixture: "streams", path: "/deflate-roundtrip" },
  { name: "text-encoder-stream", fixture: "streams", path: "/text-encoder-stream" },
  { name: "text-decoder-stream", fixture: "streams", path: "/text-decoder-stream" },
  { name: "pipe-to-abort", fixture: "streams", path: "/pipe-to-abort" },
  { name: "pipe-through-chain", fixture: "streams", path: "/pipe-through-chain" },
  { name: "pipe-to-error", fixture: "streams", path: "/pipe-to-error" },
  { name: "sse", fixture: "streams", path: "/sse" },
  { name: "error-in-stream", fixture: "streams", path: "/error-in-stream" },
  {
    name: "streamed-request-body",
    fixture: "streams",
    requests: [{ method: "POST", path: "/streamed-request-body", body: ["alpha", "be", "ta"] }],
  },
  {
    name: "body-used-reader",
    fixture: "streams",
    requests: [{ method: "POST", path: "/body-used-reader", body: ["alpha"] }],
  },
  { name: "res-body-used", fixture: "streams", path: "/res-body-used" },
  { name: "clone-consumed", fixture: "streams", path: "/clone-consumed" },
  { name: "string-chunks", fixture: "streams", path: "/string-chunks" },
  { name: "string-chunks-response", fixture: "streams", path: "/string-chunks-response" },
  { name: "body-chunk-shadows", fixture: "streams", path: "/body-chunk-shadows" },
  { name: "blob-part-shadow", fixture: "streams", path: "/blob-part-shadow" },
  { name: "request-copy-locked", fixture: "streams", path: "/request-copy-locked" },
  { name: "websocket-send-copy", fixture: "streams", path: "/websocket-send-copy" },
  { name: "chunk-shadow-response", fixture: "streams", path: "/chunk-shadow-response" },
  { name: "chunk-shadow-response-tight", fixture: "streams", path: "/chunk-shadow-response-tight" },
  { name: "chunk-shadow-response-dataview", fixture: "streams", path: "/chunk-shadow-response-dataview" },
  { name: "request-copy-used", fixture: "streams", path: "/request-copy-used" },
  { name: "request-bodyless-post", fixture: "streams", path: "/request-bodyless-post" },
  {
    name: "incoming-bodyless",
    fixture: "streams",
    requests: [{ method: "POST", path: "/incoming-bodyless", noFraming: true }],
  },
  { name: "incoming-empty", fixture: "streams", requests: [{ method: "POST", path: "/incoming-empty" }] },
  { name: "kv-string-chunk", fixture: "kv", path: "/kv-string-chunk" },
  { name: "kv-view-shadow", fixture: "kv", path: "/kv-view-shadow" },
  { name: "incoming-get-framed", fixture: "streams", requests: [{ method: "GET", path: "/incoming-empty" }] },
  {
    name: "incoming-get-bodyless",
    fixture: "streams",
    requests: [{ method: "GET", path: "/incoming-bodyless", noFraming: true }],
  },
  { name: "iterable-string-body", fixture: "streams", path: "/iterable-string-body" },
  { name: "body-read-twice", fixture: "streams", path: "/body-read-twice" },
  { name: "body-used-fetch-aborted", fixture: "streams", path: "/body-used-fetch-aborted" },
  { name: "iterable-body-lazy", fixture: "streams", path: "/iterable-body-lazy" },
  { name: "iterable-infinite-body", fixture: "streams", path: "/iterable-infinite-body" },
  {
    name: "cache-put-string-chunks",
    fixture: "cache",
    path: "/cache-put-string-chunks",
  },
  // Code generation is an isolate capability: workerd refuses `eval`,
  // `Function`, and runtime wasm compilation, and still instantiates a
  // `.wasm` module the deployment compiled ahead of time (#194).
  { name: "codegen-eval", fixture: "codegen", path: "/eval" },
  { name: "codegen-wasm-runtime", fixture: "codegen", path: "/wasm-runtime" },
  { name: "codegen-wasm-import", fixture: "codegen", path: "/wasm-import" },
  // Binding conformance: KV, R2, D1 and the Cache API. The runner passes
  // `--experimental` so workerd accepts `wrangler.json` binding sections.
  { name: "kv-get-types", fixture: "kvbindings", path: "/get-types" },
  { name: "kv-keys", fixture: "kvbindings", path: "/keys" },
  { name: "kv-validation", fixture: "kvbindings", path: "/validation" },
  { name: "kv-list", fixture: "kvbindings", path: "/list" },
  { name: "kv-bulk", fixture: "kvbindings", path: "/bulk" },
  { name: "kv-options", fixture: "kvbindings", path: "/options" },
  { name: "r2-etag", fixture: "r2", path: "/etag" },
  { name: "r2-ranges", fixture: "r2", path: "/ranges" },
  { name: "r2-conditional", fixture: "r2", path: "/conditional" },
  { name: "r2-list", fixture: "r2", path: "/list" },
  { name: "r2-options", fixture: "r2", path: "/options" },
  { name: "r2-keys", fixture: "r2", path: "/keys" },
  { name: "r2-metadata", fixture: "r2", path: "/metadata" },
  { name: "r2-multipart", fixture: "r2", path: "/multipart" },
  { name: "d1-shape", fixture: "d1", path: "/shape" },
  { name: "d1-bind-types", fixture: "d1", path: "/bind-types" },
  { name: "d1-exec-errors", fixture: "d1", path: "/exec-errors" },
  { name: "d1-batch", fixture: "d1", path: "/batch" },
  { name: "d1-meta", fixture: "d1", path: "/meta" },
  // #239: exec() counts input lines, and a fresh database's last_row_id and
  // size_after are the application's own, not a cell's storage tables'.
  { name: "d1-exec-lines", fixture: "d1", path: "/exec-lines" },
  { name: "d1-exec-unicode", fixture: "d1", path: "/exec-unicode" },
  { name: "d1-meta-fresh", fixture: "d1", path: "/meta-fresh" },
  // #251: a session keeps its database and bookmark private, and a query
  // advances the bookmark.
  { name: "d1-session", fixture: "d1", path: "/session" },
  { name: "cache-put-refusals", fixture: "cache", path: "/put-refusals" },
  { name: "cache-match-options", fixture: "cache", path: "/match-options" },
  { name: "cache-delete", fixture: "cache", path: "/delete" },
  { name: "cache-open", fixture: "cache", path: "/open" },
  { name: "cache-put-consumes", fixture: "cache", path: "/put-consumes" },
  { name: "cache-match-twice", fixture: "cache", path: "/match-twice" },
  { name: "cache-status-text", fixture: "cache", path: "/status-text" },
  // Web Crypto: key-usage enforcement (#197), argument validation (#198),
  // AES-GCM IV and tag ranges (#199), and the values the sweep measured as
  // already agreeing, so they cannot regress.
  { name: "crypto-usages", fixture: "crypto", path: "/usages" },
  { name: "crypto-operations", fixture: "crypto", path: "/ops" },
  { name: "crypto-validation", fixture: "crypto", path: "/validation" },
  { name: "crypto-aes-gcm", fixture: "crypto", path: "/gcm" },
  { name: "crypto-values", fixture: "crypto", path: "/values" },
  { name: "crypto-key-isolation", fixture: "crypto", path: "/isolation" },
  { name: "clone-genuine-host-objects", fixture: "crypto", path: "/clone-genuine" },
  // #391: flag-gated modern WebCrypto algorithms (pinned-compatible set).
  { name: "crypto-modern", fixture: "crypto-modern", path: "/" },
  { name: "crypto-modern-off", fixture: "crypto-modern-off", path: "/" },
  // #399: asymmetric/symmetric JWK export fields and order, plus asymmetric
  // JWK import validation order.
  { name: "crypto-jwk-export", fixture: "crypto-jwk", path: "/export" },
  { name: "crypto-jwk-import", fixture: "crypto-jwk", path: "/import" },
  // Durable Objects and WebSockets: the bindings-sweep probes that agree, plus
  // the behaviour each fixed divergence pins.
  ...["/ids", "/alarm-handler", "/thrower", "/stub-errors", "/storage-basics",
    "/storage-list", "/storage-delete", "/storage-keys", "/storage-options",
    "/sql", "/sql-types",
    "/alarms", "/websockets", "/block-concurrency", "/storage-sync",
    "/transaction", "/ws-message-types",
    // #239: put(entries) shapes, ListOptions field conversion and the arity
    // of every binding method.
    "/storage-put-entries", "/storage-list-fields", "/method-lengths",
    // #251: storage, state, SQL, cursor, id, namespace and stub surfaces --
    // internals private, the prototype members workerd's, the bookmark
    // methods and the hibernatable WebSocket event timeout.
    "/storage-surface", "/stub-surface",
    // #256: the state's prototype carries only workerd's members.
    "/state-surface",
    // #261: argument refusal and nested-block scheduling.
    "/block-refusals", "/nested-block-order",
    // #259: `ctx.exports` lists every export as a callable handle.
    "/exports-surface",
  ].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #267: a throw, the 64-level limit or the 30 s limit in
  // blockConcurrencyWhile breaks the event on workerd: the stub call rejects
  // with the value the block threw, the object resets, and a handle that saw
  // the abort stays broken while a fresh stub works. (The 30 s limit itself
  // is pinned by the `do_block_limit_conformance` test behind
  // `CELLO_TEST_BLOCK_LIMIT_MS`; no gate case can wait out workerd's 30 s.)
  ...["/block-fail-top", "/block-fail-nested", "/block-fail-limit"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #271: P2/RPC and P3/replay keep the thrown value's class with no
  // `remote` marker on repeats (and never on RPC); P1 rolls an open
  // transaction back across the reset.
  ...["/block-fail-rpc", "/block-fail-open-tx"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #268: while a nested section is open, workerd holds the enclosing body's
  // timers and subrequests (microtasks and storage run free). Each case
  // records completion order; the old code fires the timer while the
  // section is still open.
  ...["/nested-hold-timers", "/nested-hold-fetch"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #282: a held timer whose callback throws must not wedge the section.
  ...["/nested-hold-throwstuck"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #268 P1a/P1b: pre-armed timers must wait for sections that open after
  // they were armed, and a nested failure must leave no trace in the
  // open-section records. The orchestration fails a nested block on one
  // stub and then runs the pre-armed shapes on the same stub, so a leaking
  // implementation poisons the second leg with the first leg's records.
  ...["/nested-hold-prearmed-after-fail"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #282: several timers held past their deadlines release innermost
  // scope first, deadline order within a scope, scopeless timers last.
  ...["/nested-hold-order"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #284: a dispatched event suspended in sleep across another event's
  // block failure must be refused, not hang; a later sequential event
  // still answers, proving the gate is not stuck shut.
  ...["/nested-hold-crossfail", "/nested-hold-crossabort",
    "/nested-hold-crossabort-none", "/nested-hold-crossabort-error"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  // #261: the section outlives the guest's promise, so the nested block that
  // a response left running still writes, and a second event's block waits
  // behind it before it reads.
  // #278: sibling nested sections in one body run one at a time, in
  // schedule order: the second starts only after the first has fully
  // settled, body and descendants alike. A failing sibling breaks the
  // event and the sibling behind it never runs, so its write stays
  // missing (the second request reads it back).
  ...["/nested-siblings", "/nested-siblings-await", "/nested-siblings-await-second",
    "/nested-siblings-child", "/nested-siblings-inner-timer",
    "/nested-siblings-inner-fetch", "/nested-siblings-storage"].map((path) => ({
    name: `do${path}`,
    fixture: "do",
    path,
  })),
  { name: "do/nested-siblings-fail", fixture: "do", path: "/nested-siblings-fail" },
  {
    name: "do/nested-block-drain",
    fixture: "do",
    requests: [
      { path: "/nested-block-post-response" },
      { path: "/nested-block-after-response" },
    ],
  },
  // #321: overlapping transactions from one event serialize in call order
  // and commit (upstream denoland/celld#325): `overlap-then-third` starts
  // two transactions together and a third after the first settles, while
  // `background-settle` settles one from a `waitUntil` job as the handler
  // claims the next. The old code deadlocked both until the block limit
  // reset the object.
  // #384: close()/Symbol.dispose landed in workerd after the pinned
  // 2026-11-21 build (commit 6bf27f0, 2026-11-23); run on wd-new 1.20261211+.
  { name: "do/sql-cursor-close", fixture: "do", path: "/sql-cursor-close", minWorkerd: "1.20261211.1" },
  { name: "do/sql-cursor-rows-written", fixture: "do", path: "/sql-cursor-rows-written", minWorkerd: "1.20261211.1" },
  // #395: rpc_dispose_cancels_call is newer than the pinned workerd build;
  // the cases pin the flag/opt-out against wd-new 1.20261211+.
  { name: "rpc-dispose/pending", fixture: "rpc-dispose", path: "/pending?id=flag", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose/using", fixture: "rpc-dispose", path: "/using?id=flag-using", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose/after", fixture: "rpc-dispose", path: "/after?id=flag-after", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose/entrypoint-local", fixture: "rpc-dispose", path: "/entrypoint-pending?id=ep-local&via=local", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose/entrypoint-svc", fixture: "rpc-dispose", path: "/entrypoint-pending?id=ep-svc&via=svc", minWorkerd: "1.20261211.1" },
  // With service_binding_extra_handlers unset (the default), scheduled()
  // resolves through the RPC wildcard and uses the generic RPC disposal rules.
  { name: "rpc-dispose/scheduled", fixture: "rpc-dispose", path: "/scheduled-pending?id=sched-flag", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose/scheduled-using", fixture: "rpc-dispose", path: "/scheduled-using?id=sched-using", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose-legacy/pending", fixture: "rpc-dispose-legacy", path: "/pending?id=legacy", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose-legacy/using", fixture: "rpc-dispose-legacy", path: "/using?id=legacy-using", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose-legacy/after", fixture: "rpc-dispose-legacy", path: "/after?id=legacy-after", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose-legacy/scheduled", fixture: "rpc-dispose-legacy", path: "/scheduled-pending?id=sched-legacy", minWorkerd: "1.20261211.1" },
  // service_binding_extra_handlers installs the proper Fetcher.scheduled()
  // handler: disposal is gated by rpc_dispose_cancels_call and uses the
  // scheduled-specific AbortError; off-flag it is a plain promise.
  { name: "rpc-dispose-extra/scheduled", fixture: "rpc-dispose-extra", path: "/scheduled-pending?id=sched-extra", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose-extra/scheduled-using", fixture: "rpc-dispose-extra", path: "/scheduled-using?id=sched-extra-using", minWorkerd: "1.20261211.1" },
  { name: "rpc-dispose-extra-legacy/scheduled", fixture: "rpc-dispose-extra-legacy", path: "/scheduled-pending?id=sched-extra-legacy", minWorkerd: "1.20261211.1" },
  { name: "do/transaction-overlap", fixture: "do", path: "/transaction-overlap" },
  { name: "do/transaction-nested", fixture: "do", path: "/transaction-nested" },

  // #259: the runtime's script-scoped workflow class is aliased into the
  // classes registry, and `ctx.exports` must not expose it as a handle.
  { name: "do-workflow/exports-surface", fixture: "do-workflow", path: "/exports-surface" },
  // #266: a module's WorkflowEntrypoint classes are its workflows'
  // bindings in `ctx.exports`, in a plain Worker and inside a Durable Object.
  { name: "workflow-exports", fixture: "workflow", path: "/exports" },
  { name: "workflow-exports-do", fixture: "workflow", path: "/do" },
  // #275: `status()` answers exactly `{status, error, output}` in every
  // state, and `sendEvent` to a terminal instance is accepted and dropped.
  { name: "workflow-status/shape-terminal", fixture: "workflow-status", path: "/shape-terminal" },
  { name: "workflow-status/shape-live", fixture: "workflow-status", path: "/shape-live" },
  { name: "workflow-status/send-terminal", fixture: "workflow-status", path: "/send-terminal" },
  { name: "workflow-status/lifecycle-a", fixture: "workflow-status", path: "/lifecycle-a" },
  { name: "workflow-status/lifecycle-b", fixture: "workflow-status", path: "/lifecycle-b" },
  { name: "workflow-status/binding", fixture: "workflow-status", path: "/binding" },
  { name: "ws-pair", fixture: "ws", path: "/pair" },
  { name: "ws-send-blob", fixture: "ws", path: "/send-blob" },
  { name: "ws-send-blob-peer", fixture: "ws", path: "/send-blob-peer" },
  { name: "ws-send-connecting", fixture: "ws", path: "/send-connecting" },
  { name: "ws-upgrade-close-state", fixture: "ws", path: "/upgrade-close-state" },
  { name: "ws-pair-close-state", fixture: "ws", path: "/pair-close-state" },
  { name: "ws-pair-close-unaccepted", fixture: "ws", path: "/pair-close-unaccepted" },
  { name: "ws-pair-close-peer", fixture: "ws-hib", path: "/ws-pair-close-peer" },
  { name: "ws-hib-accept-pair-errors", fixture: "ws-hib", path: "/accept-pair-errors" },
  { name: "ws-hib-pair-throw", fixture: "ws-hib", path: "/pair-throw" },
  { name: "ws-hib-pair-order", fixture: "ws-hib", path: "/pair-order" },
  { name: "ws-hib-pair-delivery", fixture: "ws-hib", path: "/pair-delivery" },
  { name: "ws-hib-pair-big-delivery", fixture: "ws-hib", path: "/pair-big" },
  { name: "ws-hib-pair-auto-times", fixture: "ws-hib", path: "/pair-auto-times" },
  { name: "ws-hib-pair-auto", fixture: "ws-hib", path: "/pair-auto" },
  { name: "ws-hib-pair-close-reply", fixture: "ws-hib", path: "/pair-close-reply" },
  { name: "ws-hib-pair-server-close", fixture: "ws-hib", path: "/pair-server-close" },
  {
    name: "ws-hib-pair-fire",
    fixture: "ws-hib",
    requests: [{ path: "/pair-fire" }, { path: "/pair-fire-log" }],
  },
  { name: "ws-handoff-close", fixture: "ws", websocket: "/ws-handoff-close" },
  { name: "ws-do-released-close", fixture: "ws-do", path: "/released-close" },
  { name: "ws-handlers", fixture: "ws-handlers", path: "/handlers" },
  { name: "ws-standard-urls", fixture: "ws-url-standard", path: "/urls" },
  { name: "ws-legacy-urls", fixture: "ws-url-legacy", path: "/urls" },
  { name: "ws-upgrade", fixture: "ws", websocket: "/ws" },
  { name: "ws-hibernation", fixture: "ws-hib", websocket: { path: "/ws", close: false } },
  { name: "ws-legacy-pair", fixture: "ws-legacy", path: "/pair" },
  { name: "queues-shape", fixture: "queues", path: "/shape" },
  { name: "queues-ack", fixture: "queues", path: "/ack" },
  { name: "queues-retry-all", fixture: "queues", path: "/retry-all" },

  // Fetch API object model. Every case below produces the same transcript on
  // workerd and cello; the divergences still owned by other slices (#140,
  // #170, #171, #174) are filed and their cases stay out until they pass,
  // as the gate requires.
  { name: "headers-validate", fixture: "fetchapi", path: "/headers/validate" },
  { name: "headers-set-cookie", fixture: "fetchapi", path: "/headers/set-cookie" },
  { name: "headers-immutable-redirect", fixture: "fetchapi", path: "/headers/immutable-redirect" },
  { name: "headers-forbidden-request-names", fixture: "fetchapi", path: "/headers/forbidden-request-names" },
  { name: "headers-incoming-immutable", fixture: "fetchapi", requests: [{ path: "/headers/incoming-immutable", headers: { "x-sent": "one" } }] },
  { name: "request-method", fixture: "fetchapi", path: "/request/method" },
  { name: "request-options", fixture: "fetchapi", path: "/request/options" },
  { name: "request-signal-abort", fixture: "fetchapi", path: "/request/signal-abort" },
  { name: "request-clone", fixture: "fetchapi", path: "/request/clone" },
  // #339: a Request used as init lends its live body. Two requests so the
  // incoming-GET shape is pinned both with a wire body and bodyless.
  {
    name: "request-as-init",
    fixture: "fetchapi",
    requests: [
      { method: "GET", path: "/request/as-init", body: ["g=1"] },
      { method: "GET", path: "/request/as-init" },
    ],
  },
  // Slice A: the pre-abort default signal reason, the Request copy
  // constructor's buffered-body steal, and the object-model routes that match
  // by construction. The incoming request is pinned with and without a wire
  // body, minus the edge-metadata keys cello hardcodes to `{}`.
  { name: "abort-defaults", fixture: "fetchapi", path: "/abort/defaults" },
  { name: "request-defaults", fixture: "fetchapi", path: "/request/defaults" },
  { name: "request-copy-constructor", fixture: "fetchapi", path: "/request/copy-constructor" },
  { name: "headers-basics", fixture: "fetchapi", path: "/headers/basics" },
  { name: "response-defaults", fixture: "fetchapi", path: "/response/defaults" },
  { name: "response-websocket", fixture: "fetchapi", path: "/response/webSocket" },
  { name: "formdata-basics", fixture: "fetchapi", path: "/formdata/basics" },
  { name: "abort-static", fixture: "fetchapi", path: "/abort/static" },
  { name: "incoming-instanceof", fixture: "fetchapi", requests: [{ path: "/incoming/instanceof" }] },
  { name: "internals-own-keys", fixture: "fetchapi", path: "/internals/own-keys" },
  { name: "response-static", fixture: "fetchapi", path: "/response/static" },
  {
    name: "incoming-request",
    fixture: "fetchapi",
    requests: [
      { method: "GET", path: "/incoming/request?without=cfKeysSorted", body: ["g=1"] },
      { method: "GET", path: "/incoming/request?without=cfKeysSorted" },
    ],
  },
  { name: "response-status", fixture: "fetchapi", path: "/response/status" },
  { name: "body-invalid-json", fixture: "fetchapi", path: "/body/invalid-json" },
  { name: "body-formdata-urlencoded", fixture: "fetchapi", path: "/body/formdata-urlencoded" },
  { name: "body-formdata-multipart", fixture: "fetchapi", path: "/body/formdata-multipart" },
  { name: "body-formdata-wrong-type", fixture: "fetchapi", path: "/body/formdata-wrong-type" },
  { name: "body-blob", fixture: "fetchapi", path: "/body/blob" },
  { name: "body-buffers", fixture: "fetchapi", path: "/body/buffers" },
  { name: "body-used", fixture: "fetchapi", path: "/body/used" },
  { name: "url-parse", fixture: "fetchapi", path: "/url/parse" },
  { name: "url-canparse", fixture: "fetchapi", path: "/url/canparse" },
  { name: "url-searchparams", fixture: "fetchapi", path: "/url/searchparams" },
  { name: "url-idna", fixture: "fetchapi", path: "/url/idna" },
  { name: "url-relative", fixture: "fetchapi", path: "/url/relative" },
  { name: "blob-slice", fixture: "fetchapi", path: "/blob/slice" },
  { name: "blob-from-parts", fixture: "fetchapi", path: "/blob/from-parts" },
  { name: "file-basics", fixture: "fetchapi", path: "/file/basics" },
  { name: "fetch-self", fixture: "fetchapi", path: "/fetch/self" },
  { name: "fetch-redirect-modes", fixture: "fetchapi", path: "/fetch/redirect-modes" },
  // #383: legacy redirect validation message; newest workerd changed the text.
  { name: "issue-redirect-error-legacy", fixture: "fetchapi", path: "/issue/redirect-error" },
  // #393: malformed response heads reject with the wrapped reason, legacy Error.
  { name: "issue-fetch-errors-legacy", fixture: "fetchapi", path: "/issue/fetch-errors" },
  // #393: malformed response heads reject with TypeError under the flag.
  { name: "fetch-invalid-response/malformed", fixture: "fetch-invalid-response", path: "/malformed" },
  // Newest workerd reports an unresolved host as a connect failure.
  { name: "fetch-invalid-response/connect-failure", fixture: "fetch-invalid-response", path: "/connect" },
  // #383: redirect: "error" behind fetch_redirect_error.
  { name: "fetch-redirect-error/construct", fixture: "fetch-redirect-error", path: "/construct" },
  { name: "fetch-redirect-error/modes", fixture: "fetch-redirect-error", path: "/fetch" },
  // #383: redirect: "error" on DO-stub, loader-entrypoint and globalOutbound fetches.
  { name: "fetch-redirect-error-targets/stub", fixture: "fetch-redirect-error-targets", path: "/stub" },
  { name: "fetch-redirect-error-targets/loader-entry", fixture: "fetch-redirect-error-targets", path: "/loader-entry" },
  { name: "fetch-redirect-error-targets/loader-global", fixture: "fetch-redirect-error-targets", path: "/loader-global" },
  { name: "fetch-redirect-error-targets/facet", fixture: "fetch-redirect-error-targets", path: "/facet" },
  { name: "fetch-redirect-error-targets/service", fixture: "fetch-redirect-error-targets", path: "/service" },
  // #398: redirect: "follow" on DO-stub and brokered globalOutbound fetches.
  { name: "fetch-redirect-follow-targets/stub", fixture: "fetch-redirect-follow-targets", path: "/stub" },
  { name: "fetch-redirect-follow-targets/loader-global", fixture: "fetch-redirect-follow-targets", path: "/loader-global" },
  { name: "fetch-redirect-follow-targets/wrapper", fixture: "fetch-redirect-follow-targets", path: "/wrapper" },
  { name: "fetch-redirect-follow-targets/loader-global-wrapper", fixture: "fetch-redirect-follow-targets", path: "/loader-global-wrapper" },
  { name: "fetch-redirect-follow-targets/direct-invalid", fixture: "fetch-redirect-follow-targets", path: "/direct-invalid" },
  { name: "fetch-redirect-follow-targets/fetch-shape", fixture: "fetch-redirect-follow-targets", path: "/fetch-shape" },
  { name: "fetch-redirect-follow-targets/service-stream", fixture: "fetch-redirect-follow-targets", path: "/service-stream" },
  { name: "fetch-redirect-follow-targets/service-cf", fixture: "fetch-redirect-follow-targets", path: "/service-cf" },
  { name: "fetch-cf-option", fixture: "fetchapi", path: "/fetch/cf-option" },
  { name: "fetch-gzip", fixture: "fetchapi", path: "/fetch/gzip" },
  { name: "fetch-not-found", fixture: "fetchapi", path: "/fetch/not-found" },
  { name: "fetch-echo", fixture: "fetchapi", path: "/fetch/echo" },
  { name: "fetch-null-body", fixture: "fetchapi", path: "/fetch/null-body" },
  { name: "fetch-reframe", fixture: "fetchapi", path: "/fetch/reframe" },
  { name: "raw-odd-headers", fixture: "fetchapi", path: "/raw/odd-headers" },
  { name: "body-string-headers", fixture: "fetchapi", path: "/body/string-headers" },
  { name: "raw-string-response", fixture: "fetchapi", path: "/raw/string-response" },
  { name: "raw-json-response", fixture: "fetchapi", path: "/raw/json-response" },
  { name: "raw-bytes-response", fixture: "fetchapi", path: "/raw/bytes-response" },
  { name: "fetch-request-redirect-propagation", fixture: "fetchapi", path: "/fetch/request-redirect-propagation" },
  { name: "fetch-request-redirect-manual-override", fixture: "fetchapi", path: "/fetch/request-redirect-manual-override" },
  { name: "request-formdata-body", fixture: "fetchapi", requests: [{ method: "POST", path: "/request/formdata-body", headers: { "content-type": "application/x-www-form-urlencoded" }, body: ["a=1&b=hello+world"] }] },
  { name: "request-bytes-body", fixture: "fetchapi", requests: [{ method: "POST", path: "/request/bytes-body", body: ["hello"] }] },
  { name: "response-error-immutable", fixture: "fetchapi", path: "/response/error-immutable" },
  { name: "request-cache-valid", fixture: "fetchapi", path: "/request/cache-valid" },
  { name: "request-header-array-record", fixture: "fetchapi", path: "/request/header-array-record" },
  { name: "fetch-cache-option", fixture: "fetchapi", path: "/fetch/cache-option" },
  { name: "raw-mixed-headers", fixture: "fetchapi", path: "/raw/mixed-headers" },
  { name: "body-blob-type-explicit", fixture: "fetchapi", path: "/body/blob-type-explicit" },
  { name: "issue-request-init-validation", fixture: "fetchapi", path: "/issue/request-init-validation" },
  { name: "issue-request-url-validation", fixture: "fetchapi", path: "/issue/request-url-validation" },
  { name: "issue-file-last-modified", fixture: "fetchapi", path: "/issue/file-last-modified" },
  { name: "issue-status-matrix", fixture: "fetchapi", path: "/issue/status-matrix" },
  { name: "issue-null-body-status", fixture: "fetchapi", path: "/issue/null-body-status" },
  { name: "issue-status-text", fixture: "fetchapi", path: "/issue/status-text" },
  { name: "issue-incoming-redirect", fixture: "fetchapi", path: "/issue/incoming-redirect" },
  { name: "issue-incoming-headers-mutation", fixture: "fetchapi", requests: [{ path: "/issue/incoming-headers-mutation", headers: { "x-sent": "one" } }] },
  { name: "issue-get-with-body", fixture: "fetchapi", path: "/issue/get-with-body" },
  { name: "issue-method-matrix", fixture: "fetchapi", path: "/issue/method-matrix" },
  { name: "issue-request-defaults-fields", fixture: "fetchapi", path: "/issue/request-defaults-fields" },
  { name: "request-body-used-incoming-post", fixture: "fetchapi", requests: [{ method: "POST", path: "/request/body-used-incoming", body: ["hello"] }] },
  { name: "issue-blob-body-content-type", fixture: "fetchapi", path: "/issue/blob-body-content-type" },
  { name: "issue-header-latin1", fixture: "fetchapi", path: "/issue/header-latin1" },
  { name: "issue-null-body-zero-length", fixture: "fetchapi", path: "/issue/null-body-zero-length" },
  // #320: outbound streaming uploads: buffered control, response-body
  // passthrough and multipart-framed stream (booleans plus exact totals, so
  // TCP chunking cannot flake the comparison), per-shape framing, mid-stream
  // errors, and abort mid-upload.
  { name: "fetch-upload-modes", fixture: "fetchapi", path: "/fetch/upload-modes" },
  { name: "fetch-upload-framing", fixture: "fetchapi", path: "/fetch/upload-framing" },
  { name: "fetch-upload-errors", fixture: "fetchapi", path: "/fetch/upload-errors" },
  { name: "fetch-upload-abort", fixture: "fetchapi", path: "/fetch/upload-abort" },
  { name: "fetch-upload-drip", fixture: "fetchapi", path: "/fetch/upload-drip" },
  // #320: the same uploads through a Durable Object stub (the object
  // observes framing, totals and whether the source was done at entry),
  // plus stub-upload abort; and actual-vs-advertised length mismatches.
  { name: "fetch-do-upload-modes", fixture: "fetchapi", path: "/fetch/do-upload-modes" },
  { name: "fetch-upload-length-mismatch", fixture: "fetchapi", path: "/fetch/upload-length-mismatch" },
  // These three agreed once #140/#142's body-presence rules landed on main
  // (#174's body stream); the rest of the sweep's `issue-*` replicas stay out
  // until their own slices pass.
  { name: "request-null-body-read", fixture: "fetchapi", path: "/request/null-body-read" },
  { name: "request-body-used-incoming", fixture: "fetchapi", requests: [{ path: "/request/body-used-incoming" }] },
  { name: "issue-incoming-body", fixture: "fetchapi", path: "/issue/incoming-body" },
  // The missing-API sweep (#195, #196, #201-#204, #214, #219, #220).
  { name: "message-event", fixture: "missing-apis", path: "/message-event" },
  { name: "cache-surface", fixture: "missing-apis", path: "/cache-surface" },
  { name: "compression-brotli", fixture: "missing-apis", path: "/compression" },
  { name: "fixed-length-lengths", fixture: "missing-apis", path: "/fixed-length" },
  { name: "performance-surface", fixture: "missing-apis", path: "/performance" },
  { name: "globals-surface", fixture: "missing-apis", path: "/globals" },
  { name: "timers-surface", fixture: "missing-apis", path: "/timers" },
  { name: "error-messages", fixture: "missing-apis", path: "/messages" },
  { name: "clone-wasm-module", fixture: "missing-apis", path: "/clone-wasm" },
  // #210, #211, #212, #228: the process identity, Buffer shape, the iterator
  // helpers V8 still gates behind flags, and reportError's describer.
  { name: "process-surface", fixture: "missing-apis", path: "/process-surface" },
  { name: "buffer-surface", fixture: "missing-apis", path: "/buffer-surface" },
  { name: "iterator-surface", fixture: "missing-apis", path: "/iterator-surface" },
  { name: "report-error", fixture: "missing-apis", path: "/report-error" },
  // #388, #389, #392: Temporal, the Node 24 process identity, and bundled
  // Wasm frame URLs. The flag fixture exercises the explicit switches at
  // 2026-11-01; the date fixture checks the 2026-11-24 default and the
  // still-off Temporal/Wasm surfaces. (pinned workerd caps dates at
  // 2026-11-28, so the 2026-12-01 defaults are covered in Cello tests.)
  { name: "globals-compat", fixture: "globals-compat", path: "/compat" },
  { name: "temporal-now", fixture: "globals-compat", path: "/temporal-now" },
  { name: "globals-compat-date", fixture: "globals-compat-date", path: "/compat" },
  // The 2026-12-14 fixtures need a workerd build that knows that date (and
  // its new_module_registry default); pinned 1.20261121.1 supports only
  // dates up to 2026-11-28, so these are skipped on the pinned binary.
  {
    name: "wasm-source-url-new",
    fixture: "wasm-source-url-new",
    path: "/wasm",
    minWorkerd: "1.20261211.1",
  },
  {
    name: "wasm-source-url-legacy",
    fixture: "wasm-source-url-legacy",
    path: "/wasm",
    minWorkerd: "1.20261211.1",
  },
  // #397: JS module identities, import.meta and stack-frame URLs under the
  // new module registry (2026-12-14 default, legacy flag, and 2026-11-16).
  { name: "module-registry-new", fixture: "module-registry-new", path: "/new" },
  { name: "module-registry-legacy", fixture: "module-registry-legacy", path: "/legacy" },
  { name: "module-registry-predate", fixture: "module-registry-predate", path: "/predate" },
  { name: "module-registry-python", fixture: "module-registry-review", path: "/python" },
  { name: "module-registry-wasm-query", fixture: "module-registry-review", path: "/wasm-query" },
  { name: "module-registry-builtins", fixture: "module-registry-review", path: "/builtins" },
  { name: "module-registry-internals", fixture: "module-registry-review", path: "/internals" },
  { name: "module-registry-loader-names", fixture: "module-registry-review", path: "/loader-names" },
  { name: "module-registry-explicit-new", fixture: "module-registry-explicit-kinds", path: "/new" },
  { name: "module-registry-explicit-legacy", fixture: "module-registry-explicit-kinds", path: "/legacy" },
  { name: "module-registry-explicit-py", fixture: "module-registry-explicit-kinds", path: "/py" },
  { name: "module-registry-data-legacy", fixture: "module-registry-review2", path: "/data-legacy" },
  { name: "module-registry-legacy-dot-module", fixture: "module-registry-review2", path: "/legacy-dot-module" },
  { name: "module-registry-forged-marker", fixture: "module-registry-review2", path: "/forged" },
  { name: "module-registry-node-compat", fixture: "module-registry-review2", path: "/node-compat" },
  { name: "module-registry-shadow", fixture: "module-registry-review2", path: "/shadow" },
  { name: "module-registry-tla-require", fixture: "module-registry-review2", path: "/tla" },
  { name: "module-registry-require-flags", fixture: "module-registry-review2", path: "/flags" },
  { name: "module-registry-cjs-cycle", fixture: "module-registry-review2", path: "/cycle" },
  { name: "module-registry-query-cjs", fixture: "module-registry-review2", path: "/query-cjs" },
  { name: "module-registry-synthetic-query", fixture: "module-registry-review2", path: "/synthetic-query" },
  { name: "module-registry-wasm-many", fixture: "module-registry-review2", path: "/wasm-many" },
  { name: "module-registry-node-matrix", fixture: "module-registry-node-matrix", path: "/matrix" },
  // #233: storage refuses a URL/URLSearchParams instead of storing `{}`.
  { name: "do-storage-refusals", fixture: "do", path: "/storage-refusals" },
  // #396: node:util.MIMEType.parse, Blob.slice [Clamp] rounding, DO
  // locationHint validation, and Ed25519 verify's spec/legacy flag paths.
  { name: "mime-type-parse", fixture: "misc-gaps", path: "/mime-parse" },
  { name: "blob-slice-clamp", fixture: "misc-gaps", path: "/blob-slice-clamp" },
  { name: "do-location-hint", fixture: "misc-gaps", path: "/location-hint" },
  { name: "do-offpeak-hint-allowed", fixture: "misc-gaps-offpeak", path: "/" },
  { name: "ed25519-spec-verify", fixture: "crypto-ed25519-spec", path: "/" },
  { name: "ed25519-legacy-verify", fixture: "crypto-ed25519-legacy", path: "/" },
  // Workers AI binding: workerd's cloudflare-internal:ai-api wrapped over a
  // self service binding vs Cello's config `ai` binding over its service.
  { name: "ai-validation", fixture: "ai-binding", path: "/validation" },
  { name: "ai-responses", fixture: "ai-binding", path: "/responses" },
  { name: "ai-errors", fixture: "ai-binding", path: "/errors" },
];
