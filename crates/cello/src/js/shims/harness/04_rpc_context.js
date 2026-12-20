// ---- request-context confinement -------------------------------
// Workerd ties I/O objects to the IoContext of the event that made
// them. Cells' equivalent: each dispatched event enters an
// async-context frame (the same CPED the ALS rides, so it survives
// awaits) carrying a context id. Stubs remember their owning
// context and refuse to serialize elsewhere; pipeline nodes refuse
// foreign awaits and calls -- each with Workerd's exact error.
let __nextCtxId = 1;
const __ctxKey = Symbol("cello.ctx");
// The innermost `__ctxRun` id for synchronous execution. V8 snapshots
// CPED when a promise reaction is registered and restores it while the
// reaction runs -- but synchronous execution runs under no reaction, so
// the frame reads undefined there (e.g. an argument lift in a handler's
// sync prefix, before its first await). `__ctxRun` therefore also
// records its id here for the sync span; continuations keep using the
// CPED frame, which wins whenever it is defined.
let __ctxSync = undefined;
const __ctxNow = () => {
  const frame = __als_get();
  if (frame !== undefined) {
    const id = frame.get(__ctxKey);
    if (id !== undefined) return id;
  }
  return __ctxSync;
};
// Run `fn` under context `id` (undefined = a fresh one). An async
// fn started inside keeps the frame across its awaits. The prior
// frame is cloned so user AsyncLocalStorage stores still flow into
// same-isolate callees, as they did before contexts existed.
const __ctxRun = (id, fn) => {
  const prior = __als_get();
  const syncPrior = __ctxSync;
  const frame = new Map(prior);
  const ctxId = id ?? __nextCtxId++;
  frame.set(__ctxKey, ctxId);
  __als_set(frame);
  __ctxSync = ctxId;
  try {
    return fn();
  } finally {
    __als_set(prior);
    __ctxSync = syncPrior;
  }
};
const __ctxError = (kind) => new Error(
  "Cannot perform I/O on behalf of a different request. I/O " +
  "objects (such as streams, request/response bodies, and others) " +
  "created in the context of one request handler cannot be " +
  "accessed from a different request's handler. This is a " +
  "limitation of Cloudflare Workers which allows us to improve " +
  "overall performance. (I/O type: " + kind + ")");
// ---- abortable request contexts --------------------------------
// Workerd's ctx.abort(reason) on an entrypoint aborts the request's
// IoContext: the in-flight call rejects with the reason, and stubs
// the context holds are disposed (their disposal callbacks fire).
// State is allocated only when a context first holds a stub handle
// or aborts, so plain-data dispatch pays nothing; call paths gate
// every abort lookup on `__abortedCtxs.size` (one field read).
// Aborted ids stay recorded: a stub rooted in a dead context must
// keep rejecting with the reason.
const __abortedCtxs = new Map();
// An actor-flavored abort reason: in-flight ops reject with the
// wrapped reason, later ops with Workerd's post-abort message
// (upstream TODO(bug): should propagate the reason, but doesn't).
class __ActorAbort { constructor(reason) { this.reason = reason; } }
const __postAbortError = (aborted) => aborted instanceof __ActorAbort
  ? new Error("The execution context which hosts this callback " +
      "is no longer running.")
  : aborted;
// ctx id -> Set of live stub handles (metas) the context holds.
const __ctxStubs = new Map();
// Live invocation contexts: every dispatch site mints its id through
// __ctxNext (count 1), and __ctxEnd drops it. A drive on a stub rooted
// in an ended context runs under a fresh per-drive rescue id instead,
// so nested revives land in a live context again and each drive's end
// disposes exactly what that drive registered -- concurrent drives
// never dispose each other's handles. Revives landing with no live
// context -- a floating call settling after response end, a dup() or
// an upload pump in post-end work -- take the dead path instead of
// registering: host holds release immediately, same-isolate handles
// stay usable but unowned. `__ctxRun(undefined)` fresh ids are op
// scopes, never invocations, and are intentionally not live.
const __ctxLive = new Map();
// Mint one invocation context id and mark it live.
const __ctxNext = () => {
  const id = __nextCtxId++;
  __ctxLive.set(id, 1);
  return id;
};
// The context a revive/dup/pump registers into: the current frame's id
// when that invocation is live, else undefined (the dead path). A dead id
// never re-registers.
const __ctxAdopt = () => {
  const now = __ctxNow();
  return now !== undefined && __ctxLive.has(now) ? now : undefined;
};
// ctx id -> Set of cancellation callbacks for timers and other JS-owned
// pending I/O created in that context. Running them on abort stops the
// native operation and leaves its awaiting continuation suspended, so a
// disposed local loopback or scheduled event cannot leak side effects.
const __ctxCancelHooks = new Map();
const __ctxHookAbort = (fn) => {
  const id = __ctxNow();
  if (id === undefined) return null;
  let hooks = __ctxCancelHooks.get(id);
  if (hooks === undefined) __ctxCancelHooks.set(id, hooks = new Set());
  hooks.add(fn);
  return () => {
    const live = __ctxCancelHooks.get(id);
    if (live === undefined) return;
    live.delete(fn);
    if (live.size === 0) __ctxCancelHooks.delete(id);
  };
};
// ctx id -> Set of reject callbacks for stub ops in flight against
// that context. A hung callee never settles, so a context abort
// must reject its pending callers directly.
const __ctxPendingOps = new Map();
const __opTrack = (ctx, reject) => {
  let set = __ctxPendingOps.get(ctx);
  if (set === undefined) __ctxPendingOps.set(ctx, set = new Set());
  set.add(reject);
  return () => {
    set.delete(reject);
    if (set.size === 0) __ctxPendingOps.delete(ctx);
  };
};
const __ctxRegister = (meta) => {
  // Revive sites adopt a live context first; this stays total so a
  // direct caller can never re-create an ended context's set.
  if (meta.ctx === undefined || !__ctxLive.has(meta.ctx)) return;
  let set = __ctxStubs.get(meta.ctx);
  if (set === undefined) __ctxStubs.set(meta.ctx, set = new Set());
  set.add(meta);
};
const __ctxUnregister = (meta) => {
  const set = __ctxStubs.get(meta.ctx);
  if (set === undefined) return;
  set.delete(meta);
  if (set.size === 0) __ctxStubs.delete(meta.ctx);
};
// Tear down a context: drop it from the live set, stop every upload pump
// it owns and dispose every handle it still holds, so a dup() leaked
// into it reaches the sender's disposal callback. Runs at invocation end
// (fetch/RPC/alarm/queue), which is what makes a received stub owned by
// its request: the caller side dies with the call, and every release
// routes to the owner. A received stream with a live reader is spared:
// the reader holds the stream past its invocation, and closing it here
// would fire a carrier the sender never closed.
const __ctxEnd = (id) => {
  __ctxLive.delete(id);
  __ctxEndUploads(id);
  // Worker isolates never release cells, so entrypoint-ctx.abort records
  // would accumulate one per aborted ctx until heap retirement: prune
  // past a threshold. Steady-state cost is one field read.
  if (__abortedCtxs.size > 1024) __pruneAbortedCtxs();
  const set = __ctxStubs.get(id);
  if (set === undefined) return;
  __ctxStubs.delete(id);
  for (const meta of set) {
    if (!__streamHeld(meta)) __disposeStub(meta);
  }
};
// Drop abort records no live entry or handle references anymore. A stub
// rooted in a dead context must keep rejecting with its reason, but every
// check reads through a live entry or handle context: with none left,
// the record is unobservable.
const __pruneAbortedCtxs = () => {
  const live = new Set();
  for (const entry of __stubEntries.values()) live.add(entry.ctx);
  for (const id of __ctxStubs.keys()) live.add(id);
  for (const id of [...__abortedCtxs.keys()]) {
    if (!live.has(id)) __abortedCtxs.delete(id);
  }
};
const __ctxAbort = (id, reason) => {
  if (id === undefined || __abortedCtxs.has(id)) return;
  const stored = reason === undefined
    ? new Error("The execution context has been aborted.")
    : reason;
  __abortedCtxs.set(id, stored);
  __ctxEnd(id);
  const hooks = __ctxCancelHooks.get(id);
  if (hooks !== undefined) {
    __ctxCancelHooks.delete(id);
    for (const hook of [...hooks]) {
      try { hook(stored); } catch {}
    }
  }
  const pending = __ctxPendingOps.get(id);
  if (pending === undefined) return;
  __ctxPendingOps.delete(id);
  const live =
    stored instanceof __ActorAbort ? stored.reason : stored;
  for (const reject of pending) reject(live);
};
// The entrypoint ctx.abort. Instances are cached across calls, so
// the construction-time ctx cannot pin a request id (Workerd
// constructs per request); the current frame's id at abort() time
// is the request being served, which matches Workerd observably.
const __ctxAbortCurrent =
  (reason) => __ctxAbort(__ctxNow(), reason);
// A fetch response awaiting its read: the invocation context that produced
// it. The response reader ends the context once the body no longer needs
// it (immediately for bytes bodies, when the bridge pump settles for live
// ones), so received stubs die with the fetch that received them without
// breaking a body still streaming. A side table, not a property: the
// response object stays exactly what the handler returned.
const __fetchCtxs = new WeakMap();
// ctx id -> Set of live upload pumps (caller-pushed streams) the context
// owns. Context end/abort stops every pump: the reader cancels (the origin
// sees it) and the channel aborts (the receiver observes the disconnect),
// so an upload never outlives its sender's invocation.
const __ctxUploads = new Map();
// ctx id -> Set of every upload id the context created. A pump that
// already finished unregisters from __ctxUploads, but its host entry
// still needs the sender-gone terminal at context end: without this,
// the entry lingers with sender_alive until isolate retirement, and
// the channels do not drain with the request.
const __ctxUploadIds = new Map();
const __ctxEndUploads = (id) => {
  const pumps = __ctxUploads.get(id);
  if (pumps !== undefined) {
    __ctxUploads.delete(id);
    for (const pump of pumps) {
      try {
        pump.reader.cancel().catch(() => {});
      } catch {}
    }
  }
  const ids = __ctxUploadIds.get(id);
  if (ids === undefined) return;
  __ctxUploadIds.delete(id);
  for (const uid of ids) {
    try {
      __upload_abort(uid);
    } catch {}
  }
};
// ---- same-process RPC stubs ------------------------------------
// A stub entry owns a local target; `refs` counts live handles
// across dup()s. When the last handle is disposed the target's own
// Symbol.dispose runs (async, matching Workerd's disposal callback).
// Stubs cross same-isolate transports only (same-script entrypoint
// RPC and same-process routed dispatch); a marker revived elsewhere fails
// loudly on use instead of aliasing an unrelated local entry.
// `ctx` records the owning request context: the entry's for
// running its target, the handle's for the serialize-elsewhere
// check.
const __stubEntries = new Map();
const __stubMeta = new WeakMap();
// Cross-isolate RPC stubs: the owning isolate maps each host-routable id
// back to its local entry, and the inverse for release. The host table is
// authoritative for routing; these only find the entry to run.
const __hostStubs = new Map();
const __hostStubLocals = new Map();
// Durable Object stubs carry a host `v8::Private` brand (set by
// `__do_brand_stub` in `get()`), read only by host ops (`__do_is_stub`,
// `__do_lift_record`): no JS side table to pollute, and the brand
// snapshots the id and dispatch name at mint, so a later `stub.name =`
// cannot pollute the receiver's idNames.
let __nextStubId = 1;
let __stubIsolate = Math.random().toString(36).slice(2);
__cello.__setStubIsolate = (id) => { __stubIsolate = id; };
const __newEntry = (target) => {
  // `scope` records the actor event that minted the entry (top of
  // the event stack at lift time), so an actor breakage can find
  // and abort the contexts hosting its exported stubs, and an op on
  // the stub can queue on that cell's input gate. `section` is the
  // critical section running at lift time, if any -- an op on this
  // stub re-enters it rather than queueing behind it.
  const scope = __currentActorScope() || undefined;
  const entry = {
    id: __nextStubId++, target, refs: 1, ctx: __ctxNow(), scope,
    section: __cellBlocks.get(scope)?.holder ?? null,
  };
  __stubEntries.set(entry.id, entry);
  return entry;
};
// Actors broken in JS: scope -> reason. Workerd's DO ctx.abort
// rejects in-flight and future calls; when the abort fires under a
// same-isolate stub caller, terminate_execution would unwind that
// caller too (the routed dispatch re-enters the isolate), so the
// breakage is recorded here instead: contexts hosting the actor's
// exported stubs abort (in-flight ops reject with the reason,
// later ops with the post-abort message) and RPC dispatch to the
// scope rejects with the reason. Direct host-dispatched DO events
// keep the uncatchable terminate_execution path.
const __brokenActors = new Map();
const __actorBreak = (scope, reason) => {
  if (__brokenActors.has(scope)) return;
  __brokenActors.set(scope, reason);
  for (const entry of __stubEntries.values())
    if (entry.scope === scope)
      __ctxAbort(entry.ctx, new __ActorAbort(reason));
};
// Everything this isolate holds for one cell scope that belongs to the
// cell's residency rather than to the isolate, so a fresh instance
// inherits none of it. `adopt_cell` calls this on both edges: the
// give-back frees it, the take-in guarantees that no epoch spans.
// Storage is not here -- `stop_cell` closes it host-side -- and sockets
// live in the host registry, so a hibernated cell keeps them.
const __cellRelease = (scope) => {
  // A never-accepted socket holds the peer's frames for a residency that no
  // longer exists. Nothing can deliver them, so drop the backlogs (and the
  // ids they hold) before the instance goes; an accepted socket stays in the
  // host registry, as the comment below says.
  for (const [id, ws] of __sockets) {
    const state = __wsState(ws);
    if (state.scope === scope && state.beforeAccept) {
      __wsDropUnaccepted(ws);
      __sockets.delete(id);
    }
  }
  __cell.instances[scope]?.ctx?.facets?._release();
  delete __cell.instances[scope];
  delete __cell.idNames[scope];
  delete __cell.facetConfigs[scope];
  __brokenActors.delete(scope);
  // An abandoned block can never run `__blockLeave`. A normal eviction
  // cannot abandon a block because its event keeps the cell in flight. A
  // stop that waits for nobody can, so the release drops every block record
  // together with the other state for this residency.
  __cellBlocks.delete(scope);
  // An entry holds `target`, which can be an object the released
  // instance owns. Dropping it ends that reachability; `released` is
  // what an already-revived handle reads, since it holds its entry
  // directly and never looks in this map again.
  for (const entry of __stubEntries.values()) {
    if (entry.scope !== scope) continue;
    entry.released = true;
    __stubEntries.delete(entry.id);
    // Revoke every host id this residency exported for the entry, so
    // cross-isolate handles fail instead of reaching a new residency.
    // Synchronous: the isolate may be going away with the residency.
    const exported = __hostStubLocals.get(entry.id);
    if (exported !== undefined) {
      __hostStubLocals.delete(entry.id);
      for (const id of exported) {
        __hostStubs.delete(id);
        __stub_unexport(id);
      }
    }
    // Break in-flight ops as an abort would, but not through
    // `__actorBreak`: that records the scope broken for the life of the
    // isolate, which is the state this function drops.
    __ctxAbort(entry.ctx, new __ActorAbort(__releasedStubError()));
  }
  // Drop abort records no live handle references anymore, so aborted
  // ids do not grow by one per aborted context for the life of the
  // isolate. Context end prunes the same way past a threshold, which is
  // what bounds Worker isolates that never release cells.
  if (__abortedCtxs.size !== 0) __pruneAbortedCtxs();
};
const __releasedStubError = () => new Error(
  "The Durable Object that returned this RPC stub no longer runs on " +
  "this node.");
const __disposeStub = (meta) => {
  if (meta.disposed) return;
  meta.disposed = true;
  __ctxUnregister(meta);
  const entry = meta.entry;
  // Host-backed handles each own one host hold (revive, dup, unlift
  // restore), so every dispose drops exactly one. A host entry holds no
  // other local state: it is never in `__stubEntries` and carries no
  // upload or target, so only the shared refcount still ticks.
  if (entry.host !== undefined) {
    __stub_release(entry.host.id).catch(() => {});
    --entry.refs;
    return;
  }
  if (--entry.refs > 0) return;
  __stubEntries.delete(entry.id);
  // A received upload's dispose cancels it: the sender's pump stops and
  // the channel frees. Fire-and-forget, like the disposal below.
  if (entry.upload !== undefined) {
    try {
      __upload_cancel(entry.upload.id);
    } catch {}
    return;
  }
  const disposer = entry.target?.[Symbol.dispose];
  if (typeof disposer === "function")
    Promise.resolve().then(() => disposer.call(entry.target));
};
// Workerd's param-disposal rule: params received by the target are
// disposed when the op ends -- except a received stream with a live
// reader, which the receiver holds past the call.
const __disposeReceived = (received) => {
  for (const handle of received) {
    if (!__streamHeld(handle)) __disposeStub(handle);
  }
};
// A mint-cap refusal from `__stub_export`/`__upload_new`. Caps fail the
// call with a clear error; every other export throw falls back to an
// upload channel or a same-isolate marker.
const __isCapExceeded = (error) =>
  String(error?.message ?? error).startsWith("cello_cap_exceeded:");
const __capError = (error) =>
  new Error(String(error?.message ?? error).slice("cello_cap_exceeded:".length).trimStart());
// Mint one host-routable id for `scope`, or null when the scope has no
// live residency here (a stateless sender). A mint cap throws through.
const __exportHostScope = (scope, kind) => {
  try {
    return JSON.parse(__stub_export(scope, kind));
  } catch (error) {
    if (__isCapExceeded(error)) throw __capError(error);
    return null;
  }
};
// Record one minted id against its local entry.
const __recordHostStub = (entry, kind, coords) => {
  entry.hostKind = kind;
  __hostStubs.set(coords.id, entry.id);
  let locals = __hostStubLocals.get(entry.id);
  if (locals === undefined)
    __hostStubLocals.set(entry.id, locals = new Set());
  locals.add(coords.id);
  return coords;
};
// Export one local entry under a host-routable id, or null when the
// entry's scope has no live residency here (a Worker-owned entry); the
// lifter then pushes the value through an upload channel or keeps a
// same-isolate marker instead.
const __exportHostStub = (entry, kind) => {
  const coords = __exportHostScope(entry.scope ?? "", kind);
  if (coords === null) return null;
  return __recordHostStub(entry, kind, coords);
};
// Undo a host lift whose envelope never sent (a mint cap threw, or the
// marker tree failed to encode): restore moved handles to the sender
// (re-acquiring handed-off holds) and drop fresh entries (unexporting
// their host ids, cancelling fresh bridges whose origins never reached
// a receiver). A failed send keeps the sender's handles and leaks
// nothing on either side; without this a cap-hit would strand table
// entries toward the same cap it enforces.
const __unliftFailed = (collected) => {
  if (collected === null) return;
  for (const { entry, bridge } of collected.entries) {
    const exported = __hostStubLocals.get(entry.id);
    if (exported !== undefined) {
      __hostStubLocals.delete(entry.id);
      for (const id of exported) {
        __hostStubs.delete(id);
        try {
          __stub_unexport(id);
        } catch {}
      }
    }
    __stubEntries.delete(entry.id);
    if (bridge) {
      try {
        entry.target[Symbol.dispose]?.();
      } catch {}
    }
  }
  for (const meta of collected.handles) {
    meta.disposed = false;
    __ctxRegister(meta);
    if (meta.entry.host !== undefined) {
      try {
        __stub_acquire(meta.entry.host.id);
      } catch {}
    }
  }
};
// A revived host stub's local entry: not in `__stubEntries` (its id is the
// host id, meaningless here), but refcounted like one, so dup() shares the
// release and the last dispose frees it.
const __hostStubEntry = (id, marker) => ({
  id: "h:" + id,
  host: { id, scope: marker.scope, epoch: marker.epoch, gen: marker.gen },
  refs: 1,
});
const __stubDisposedError = () =>
  new Error("RPC stub used after being disposed.");
// Dispose host-backed handles revived into `ctx` since `before` (a snapshot
// Set of its handles, or null when it held none): a drive's nested revives
// that its reply did not move out. Same-isolate handles keep their
// lifetime; only what crosses isolates shortens. A nested stream with a
// live reader is spared like at context end; a dropped one frees when
// collected.
const __disposeNewHostHandles = (ctx, before) => {
  if (ctx === undefined) return;
  const set = __ctxStubs.get(ctx);
  if (set === undefined) return;
  for (const meta of [...set]) {
    if (before !== null && before.has(meta)) continue;
    if (meta.entry.host === undefined && meta.entry.upload === undefined)
      continue;
    if (!__streamHeld(meta)) __disposeStub(meta);
  }
};
// Shared brand value for RpcTarget instances; see the RpcTarget
// constructor.
const __rpcNoClone = () => {};
// Workerd method-visibility rules by target kind: an RpcTarget
// exposes inherited methods/accessors (never own instance state,
// never Object.prototype); a plain object or function exposes own
// properties only. Property reads go through normal [[Get]] so
// Proxy handlers participate, as in Workerd.
const __rpcNoSuchMethod = (prop) => new TypeError(
  'The RPC receiver does not implement the method "' + prop + '".');
// Bind through the intrinsic because a callable proxy can implement `.bind`
// as a remote property. Reading that property can turn a valid named RPC
// method into a non-function. Keep this rule shared by every RPC binding site.
const __rpcBindMethod = (value, receiver) =>
  Reflect.apply(Function.prototype.bind, value, [receiver]);
const __stubResolve = (target, prop) => {
  if (target instanceof __cf.RpcTarget) {
    if (Object.hasOwn(target, prop) || !(prop in target) ||
        prop in Object.prototype) throw __rpcNoSuchMethod(prop);
  } else if (!Object.hasOwn(target, prop)) {
    throw __rpcNoSuchMethod(prop);
  }
  const value = target[prop];
  // Keep cello's own stubs and pipeline nodes unwrapped because the wrapper
  // would lose their metadata.
  return typeof value === "function" && !__stubMeta.has(value) &&
      !(value instanceof __cf.RpcPromise) &&
      !(value instanceof __cf.RpcProperty)
    ? __rpcBindMethod(value, target) : value;
};
// ---- streams over RPC ------------------------------------------
// A live stream crosses as a handle in the caps table: the sender
// locks the origin (reader/writer acquired at lift) behind a
// bridge entry, and the receiver's endpoint is an ordinary
// ReadableStream/WritableStream whose pulls and writes are stub
// ops against the bridge -- one bounded reverse call per chunk,
// the clone being the one wire copy. Backpressure is the op in
// flight: hwm 0 pulls only on demand, and the writable carries
// one chunk per op. EOF, close, and errors cross as op results;
// teardown (param disposal, context end, context abort) runs the
// bridge disposer, which cancels or aborts an unfinished origin
// with Workerd's generic disconnect errors -- reasons do not
// propagate, matching Workerd's own TODOs (and its verbatim
// "endeded" typo).
const __wsDisconnect = () => new Error(
  "WritableStream received over RPC was disconnected because " +
  "the remote execution context has endeded.");
const __rsDisconnect = () => new Error(
  "ReadableStream received over RPC disconnected prematurely.");
// Receiver wrapper stream -> its handle meta, for forwarding.
const __rpcStreamMeta = new WeakMap();
// A stream received over RPC stays usable until the receiver releases
// it: an active reader holds the stream past the receiving call and
// its invocation, the way a ReadableStream sent over RPC stays open
// until its writer closes it. Collection -- not context end -- frees
// a wrapper the receiver dropped without closing. The held value is
// the meta, which points back at the wrapper only weakly (see
// `__reviveStream`), so the wrapper still collects; disposal is
// idempotent, so an explicit dispose first makes this a no-op.
const __rpcStreamFinalizer = new FinalizationRegistry((meta) => {
  try {
    __disposeStub(meta);
  } catch {}
});
// Whether an automatic disposal (param disposal, context end, drive
// end) must spare this handle: a received stream whose wrapper is
// still locked to a live reader. Anything else -- stubs, unlocked or
// collected wrappers -- disposes as before, so a dropped stream still
// frees its hold promptly at request end.
const __streamHeld = (meta) =>
  meta.wrapper !== undefined && meta.wrapper.deref()?.locked === true;
const __readableBridge = (reader) => {
  const bridge = {
    done: false,
    async read() {
      let result;
      try {
        result = await reader.read();
      } catch (error) {
        bridge.done = true;
        throw error;
      }
      if (result.done) bridge.done = true;
      return result;
    },
    cancel() {
      if (bridge.done) return;
      bridge.done = true;
      reader.cancel(__rsDisconnect()).catch(() => {});
    },
    [Symbol.dispose]() { bridge.cancel(); },
  };
  return bridge;
};
const __writableBridge = (writer) => {
  const bridge = {
    done: false,
    write: (chunk) => writer.write(chunk),
    close() {
      bridge.done = true;
      return writer.close();
    },
    abort() {
      bridge.done = true;
      return writer.abort(__wsDisconnect());
    },
    [Symbol.dispose]() {
      if (!bridge.done) bridge.abort().catch(() => {});
    },
  };
  return bridge;
};
const __liftStream = (v, host = false, collector = null) => {
  const readable = v instanceof ReadableStream;
  const key = readable ? "__cello$rs" : "__cello$ws";
  const meta = __rpcStreamMeta.get(v);
  if (meta !== undefined && !meta.disposed && !v.locked) {
    // Re-serializing a received, untouched stream forwards the
    // original handle: the reference moves (like a stub) and
    // the local wrapper is dead -- a round trip stays one hop.
    meta.disposed = true;
    __ctxUnregister(meta);
    if (collector !== null) collector.handles.push(meta);
    // A received host stream forwards its host id, so the round
    // trip stays one hop across isolates too. This isolate's hold
    // moves with the reference; the receiver acquires on revive.
    if (meta.entry.host !== undefined) {
      const coords = meta.entry.host;
      try {
        __stub_handoff(coords.id);
      } catch {}
      return { [key]: coords.id, t: __stubIsolate, h: 1,
               scope: coords.scope, epoch: coords.epoch, gen: coords.gen };
    }
    // A received upload forwards its channel id the same way. Uploads
    // track no reader holds, so nothing else moves.
    if (meta.entry.upload !== undefined) {
      return { [key]: meta.entry.upload.id, t: __stubIsolate, h: 2 };
    }
    return { [key]: meta.entry.id, t: __stubIsolate };
  }
  if (v.locked)
    throw new TypeError(readable
      ? "The ReadableStream has been locked to a reader."
      : "The WritableStream has been locked to a writer.");
  const kind = readable ? "readable" : "writable";
  if (host) {
    // A cell-owned stream mints a routed id; a stream no cell owns (a
    // stateless sender lifting call arguments) pushes a readable through
    // an upload channel instead. The mint runs before any lock: the
    // bridge locks the origin, and an upload pumps the origin directly.
    // A caller-owned writable has no reverse path: it keeps a
    // same-isolate marker and fails on use across isolates, as before.
    const coords = __exportHostScope(__currentActorScope() || "", kind);
    if (coords !== null) {
      const entry = __newEntry(readable
        ? __readableBridge(v.getReader())
        : __writableBridge(v.getWriter()));
      __recordHostStub(entry, kind, coords);
      if (collector !== null) collector.entries.push({ entry, bridge: true });
      return { [key]: coords.id, t: __stubIsolate, h: 1,
               scope: coords.scope, epoch: coords.epoch,
               gen: coords.generation };
    }
    if (readable) {
      const upload = __exportUpload(v);
      if (upload !== null)
        return { [key]: upload, t: __stubIsolate, h: 2 };
    }
  }
  const bridge = readable
    ? __readableBridge(v.getReader())
    : __writableBridge(v.getWriter());
  const entry = __newEntry(bridge);
  if (collector !== null) collector.entries.push({ entry, bridge: true });
  return { [key]: entry.id, t: __stubIsolate };
};
// A received upload's local entry: not in `__stubEntries` (its id is the
// channel id, meaningless here). Disposing it cancels the channel; the
// sender's pump stops and the channel frees.
const __uploadEntry = (id) => ({
  id: "u:" + id,
  upload: { id },
  refs: 1,
});
// Open an upload channel for a caller-owned readable and start its pump:
// the sender reads the origin and pushes each chunk host-side, where the
// receiver pulls. Returns the upload id, or null when no sender context
// can own it (the caller keeps a same-isolate marker). A mint cap throws
// through: caps fail the call with a clear error. Only byte chunks cross:
// a non-bytes chunk fails the stream rather than mangling it.
const __exportUpload = (v) => {
  // No live sender context owns the pump (or none at all): refuse, so the
  // caller keeps a same-isolate marker instead of a channel no context
  // end will ever abort.
  const ctx = __ctxAdopt();
  if (ctx === undefined) return null;
  let id;
  try {
    id = JSON.parse(__upload_new()).id;
  } catch (error) {
    if (__isCapExceeded(error)) throw __capError(error);
    return null;
  }
  const reader = v.getReader();
  let pumps = __ctxUploads.get(ctx);
  if (pumps === undefined) __ctxUploads.set(ctx, pumps = new Set());
  const pump = { id, reader };
  pumps.add(pump);
  let ids = __ctxUploadIds.get(ctx);
  if (ids === undefined) __ctxUploadIds.set(ctx, ids = new Set());
  ids.add(id);
  // The pump is floating work: each push awaits buffer room (the receiver
  // pulls), so a fast producer cannot outrun a slow consumer. Context end
  // cancels the reader and aborts the channel, which rejects a parked
  // push; receiver cancel rejects the next push, which cancels the
  // origin. Every exit unregisters the pump, and every unclean exit
  // cancels the origin: a finished origin completed, but anything else
  // must observe the teardown (like a bridge disposer).
  (async () => {
    let clean = false;
    try {
      for (;;) {
        const next = await reader.read();
        if (next.done) {
          __upload_close(id);
          clean = true;
          return;
        }
        const value = next.value;
        const kind = __bodyChunkKind(value);
        if (kind !== __BODY_CHUNK_TYPED && kind !== __BODY_CHUNK_DATA_VIEW) {
          __upload_fail(id);
          return;
        }
        // Throws on a forged view; the catch below fails the upload rather
        // than pushing a window the guest only claimed.
        const bytes = __hostChunk(value, "an upload body must yield bytes");
        for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
          await __upload_push(id, bytes.subarray(offset, offset + 64 * 1024));
        }
        if (bytes.byteLength === 0) await __upload_push(id, bytes);
      }
    } catch {
      // Cancelled by context end, rejected at a terminal, or unreadable:
      // the channel already carries (or, for a bare read error, now gets)
      // the terminal state the receiver observes.
      try {
        __upload_fail(id);
      } catch {}
    } finally {
      pumps.delete(pump);
      if (!clean) {
        try {
          await reader.cancel();
        } catch {}
      }
      try {
        reader.releaseLock();
      } catch {}
    }
  })();
  return id;
};
// A signal is not a snapshot on the RPC wire. The marker carries a
// process-wide identity, and the host forwards the source's single state
// transition to every receiving isolate. A received signal keeps that
// identity when an RPC forwards it again, so a chain does not add relays.
const __rpcSignalMeta = new WeakMap();
const __rpcSignalReceivers = new Map();
const __rpcSignalSourceFinalizer = new FinalizationRegistry(
  (id) => __rpc_signal_release(id));
const __rpcSignalReceiverFinalizer = new FinalizationRegistry(
  ({ id, subscription }) =>
    __rpc_signal_unsubscribe(id, subscription));
const __rpcSignalReasonOut = (reason) => {
  if (reason instanceof DOMException)
    return __scEncodeStrict({ d: true, n: reason.name, m: reason.message });
  try {
    return __scEncodeStrict({ v: reason });
  } catch {
    return __scEncodeStrict({ v: new Error(String(reason)) });
  }
};
const __rpcSignalReasonIn = (bytes) => {
  const reason = __sc_decode(bytes);
  return reason.d
    ? new DOMException(reason.m, reason.n)
    : reason.v;
};
const __rpcSignalSubscribe = (receiver) => {
  const signal = receiver.signal.deref();
  if (signal === undefined) return false;
  const pending = __rpc_signal_wait(receiver.id);
  receiver.subscription = pending.__celloRpcSignalSubscription;
  // A reason the isolate's budget cannot pay for rejects with a RangeError
  // (see __rpcSignalRefresh): the abort is real, only its payload is
  // unreadable, so deliver the standard AbortError instead of dropping it.
  pending.then((reason) => {
    const target = receiver.signal.deref();
    if (target !== undefined && reason.byteLength !== 0)
      __abortSignal(target, __rpcSignalReasonIn(reason));
  }, (error) => {
    if (!(error instanceof RangeError)) throw error;
    const target = receiver.signal.deref();
    if (target !== undefined)
      __abortSignal(target,
        new DOMException("The operation was aborted", "AbortError"));
  });
  // A wait belongs to the request that installed it. A retained signal needs
  // a fresh wait in each later request, and its finalizer must unsubscribe the
  // newest one rather than the dead request's subscription.
  __rpcSignalReceiverFinalizer.unregister(receiver);
  __rpcSignalReceiverFinalizer.register(signal, receiver, receiver);
  return true;
};
const __liftSignal = (signal) => {
  let meta = __rpcSignalMeta.get(signal);
  if (meta === undefined) {
    const id = __rpc_signal_new();
    meta = { id };
    __rpcSignalMeta.set(signal, meta);
    __rpcSignalSourceFinalizer.register(signal, id);
    if (signal.aborted) {
      __rpc_signal_abort(id, __rpcSignalReasonOut(signal.reason));
    } else {
      signal.addEventListener("abort", (event) => {
        __rpc_signal_abort(id,
          __rpcSignalReasonOut(event.target.reason));
      }, { once: true });
    }
  }
  const marker = { "__cello$sig": meta.id, a: signal.aborted };
  if (signal.aborted) marker.r = __rpcSignalReasonOut(signal.reason);
  return marker;
};
const __rpcSignalRefresh = () => {
  for (const [id, receivers] of __rpcSignalReceivers) {
    // A poll answers the encoded abort reason (a Uint8Array), null when the
    // source is gone, or undefined while it is still live. A reason the
    // isolate's budget cannot pay for throws a RangeError instead: the abort
    // is real, only its payload is unreadable. Deliver an AbortError with the
    // standard message and drop the record -- failing here would fail an
    // unrelated request before its handler ran, and the next request would
    // fail the same way.
    let state;
    let unpayable = false;
    try {
      state = __rpc_signal_poll(id);
    } catch (error) {
      if (!(error instanceof RangeError)) throw error;
      unpayable = true;
    }
    const live = new Set();
    for (const receiver of receivers) {
      const signal = receiver.signal.deref();
      if (signal === undefined) continue;
      if (state instanceof Uint8Array)
        __abortSignal(signal, __rpcSignalReasonIn(state));
      else if (unpayable)
        __abortSignal(signal,
          new DOMException("The operation was aborted", "AbortError"));
      else if (state !== null && __rpcSignalSubscribe(receiver))
        live.add(receiver);
    }
    if (unpayable || live.size === 0 || state === null || state instanceof Uint8Array)
      __rpcSignalReceivers.delete(id);
    else
      __rpcSignalReceivers.set(id, live);
  }
};
// ---- retained waits --------------------------------------------
// A stable promise across native-event retirements for a value a
// host-side waiter produces (a container exec's exit code). The backing
// subscription is unrefed: it belongs to the subscribing event and
// dies with it, so a promise held across events needs a fresh
// subscription in each later event -- the same rule retained RPC
// signals follow above. A waiter that kept its first subscription
// would hang every later await: the op's resolver is purged with its
// event and the promise never settles. Each refresh subscribes at
// most once per native event; the first settlement wins and
// unregisters, and a collected promise unregisters through the
// finalizer, so an un-awaited waiter retains only its record.
const __retainedWaits = new Map();
let __nextRetainedWaitId = 1;
const __retainedWaitFinalizer = new FinalizationRegistry((record) => {
  if (__retainedWaits.get(record.id) === record)
    __retainedWaits.delete(record.id);
});
const __settleRetainedWait = (record, ok, value) => {
  if (record.settled) return;
  record.settled = true;
  if (__retainedWaits.get(record.id) === record)
    __retainedWaits.delete(record.id);
  __retainedWaitFinalizer.unregister(record);
  if (ok) record.resolve(value);
  else record.reject(value);
};
const __subscribeRetainedWait = (record) => {
  let sub;
  try {
    sub = record.subscribe();
  } catch (error) {
    __settleRetainedWait(record, false, error);
    return;
  }
  sub.then(
    (value) => __settleRetainedWait(record, true, value),
    (error) => __settleRetainedWait(record, false, error),
  );
};
// `subscribe` issues one backing wait for the current event and answers
// its promise. Subscribes eagerly: the creating event is live, so an
// await in the same event resolves through its own subscription. The
// record keeps the owning cell scope: a refresh from another cell's
// event must not re-subscribe it, or the owner check fails and settles
// the wait with a refusal that has nothing to do with the waiter.
const __retainedWait = (subscribe) => {
  const record = {
    id: __nextRetainedWaitId++,
    subscribe,
    settled: false,
    ctx: String(__io_context_id()),
    scope: __currentActorScope(),
  };
  const promise = new Promise((resolve, reject) => {
    record.resolve = resolve;
    record.reject = reject;
  });
  __retainedWaits.set(record.id, record);
  __retainedWaitFinalizer.register(promise, record, record);
  __subscribeRetainedWait(record);
  return promise;
};
const __refreshRetainedWaits = (scope) => {
  if (__retainedWaits.size === 0) return;
  const ctx = String(__io_context_id());
  for (const record of __retainedWaits.values()) {
    if (record.settled || record.ctx === ctx) continue;
    if (record.scope !== scope) continue;
    record.ctx = ctx;
    __subscribeRetainedWait(record);
  }
};
// One exec output chunk that survives its subscribing event: the
// backing read is unrefed (it dies with its subscribing event), so
// the stable promise re-subscribes in each later event -- the same
// rule retained waits follow above. Subscriptions chain: each names
// the previous one, so a re-subscription after a dropped op takes
// the consumed bytes from the pipe stash instead of reading ahead,
// and a late pile-up comes back superseded (swallowed below: another
// subscription owns the read) instead of settling.
const __EXEC_READ_SUPERSEDED = "exec read superseded by a newer subscription";
const __execReadNever = new Promise(() => {});
const __retainedExecRead = (id, which) => {
  const lease = __exec_read_seq();
  let prev = 0;
  return __retainedWait(() => {
    const my = __exec_read_seq();
    const take = prev;
    prev = my;
    return __container_exec_read(id, which, lease, take, my).then(
      (bytes) => bytes,
      (error) => {
        if (String((error && error.message) || error) === __EXEC_READ_SUPERSEDED)
          return __execReadNever;
        throw error;
      });
  });
};
// A revived Durable Object stub holds one grant reference on its scope;
// collection drops it, so the grant set tracks live stubs instead of
// every scope ever received. Never throws: the release op is a no-op
// for unknown scopes.
const __doGrantFinalizer = typeof FinalizationRegistry === "function"
  ? new FinalizationRegistry((cell) => {
      try {
        __do_release(cell);
      } catch {}
    })
  : null;
// Build a live stub for a side-table entry and grant its scope. The
// entry's scope is what the lift checked before recording it, so the
// grant mints only for host-checked scopes. A cross-script entry names
// a class this isolate never declared; it revives with a placeholder
// key (get() routes by the id value alone and never reads the key),
// so a legitimately received stub survives the round trip.
const __makeDoStubFromTable = (entry) => {
  const doClass = entry.c;
  let namespace;
  try {
    namespace = __cell.makeNamespace(doClass);
  } catch {
    namespace = new DurableObjectNamespace(doClass, "foreign");
  }
  const stub = namespace.get(
    new DurableObjectId(doClass, entry.v, entry.n ?? undefined));
  const cell = doClass + ":" + entry.v;
  __do_grant(cell);
  if (__doGrantFinalizer) __doGrantFinalizer.register(stub, cell);
  return stub;
};
// Install side-table stubs into a decoded tree. Each entry names an
// absolute path from the envelope root; only listed paths become stubs,
// and any marker-shaped object in the payload stays inert data. The path
// is validated before the grant mints (H5): a broken path -- which a
// host-built envelope never produces -- installs nothing and grants
// nothing, so no refcount leaks.
const __installDoTable = (root, table) => {
  if (!__primArrayIsArray(table) || table.length === 0) return root;
  let out = root;
  for (let t = 0; t < table.length; t++) {
    const entry = table[t];
    if (entry === null || typeof entry !== "object") continue;
    const path = entry.p;
    if (!__primArrayIsArray(path)) continue;
    if (typeof entry.c !== "string" || typeof entry.v !== "string") continue;
    // Prototype-chain segments install nothing and grant nothing, as
    // defense in depth for rows written before the record-time check.
    let refused = false;
    for (let r = 0; r < path.length; r++) {
      const seg = path[r];
      if (seg === "__proto__" ||
          seg === "constructor" || seg === "prototype") {
        refused = true;
        break;
      }
    }
    if (refused) continue;
    if (path.length === 0) {
      out = __makeDoStubFromTable(entry);
      continue;
    }
    let node = out;
    let ok = true;
    for (let i = 0; i < path.length - 1; i++) {
      if (node === null || typeof node !== "object") {
        ok = false;
        break;
      }
      // Own-property walk only: a forged intermediate has no own
      // property here (a `__proto__` placeholder is lost in the clone),
      // so the entry installs nothing and grants nothing.
      if (!__primHasOwn(node, path[i])) {
        ok = false;
        break;
      }
      node = node[path[i]];
    }
    if (!ok || node === null || typeof node !== "object") continue;
    const last = path[path.length - 1];
    if (!__primHasOwn(node, last)) continue;
    // Own-property write through the captured primordial, never a plain
    // assignment through a possibly-inherited setter.
    __primDefineProp(node, last, {
      value: __makeDoStubFromTable(entry),
      writable: true, enumerable: true, configurable: true,
    });
  }
  return out;
};
// Replace stub-able values with wire markers. Runs only after a
// plain clone failed, so plain-data serialization never pays for
// it. Passing an existing stub transfers its reference: the
// sender's handle is disposed (dup() first to keep one) and the
// receiver adopts it. Returns null when nothing was liftable.
// `allowCapabilities` is also the lift mode: truthy lifts, and
// "host" mints host-routable ids for entries a cell owns (Durable
// Object RPC across isolates), falling back to same-isolate markers
// for values no cell owns. "do" is the cross-isolate
// service-binding mode: only Durable Object stubs cross (by value,
// no caps), every other capability stays a DataCloneError as with
// false.
//
// Durable Object stubs do not mint shape markers in the tree. The lift
// records each host-checked scope in a host-side table outside the tenant
// payload and leaves an inert placeholder behind; revive installs stubs
// only for listed paths, so a marker-shaped object a tenant smuggles
// into the payload -- through a class instance the lift leaves to the
// clone, or any future opaque type -- revives as data and grants nothing.
// The table lives host-side under `token` (no JS array to inject into),
// and the envelope tag is written host-side at finish.
const __stubLift = (value, allowCapabilities = true, originals, collector = null) => {
  let lifted = false;
  // Capabilities (stubs, disposers) root the callee context;
  // by-value host types do not -- they pick the bare envelope.
  let caps = false;
  const seen = new __primMap();
  const token = __do_lift_begin();
  let hasDo = false;
  const ctx = __ctxNow();
  const doOnly = allowCapabilities === "do";
  const allowAll = allowCapabilities === true;
  const host = allowCapabilities === "host";
  // A buffered body crosses as its bytes; a live-stream body
  // crosses as a stream handle (a capability, so the reply
  // roots its callee context and the pulls keep working).
  const liftBody = (v) => {
    // Owner-aware: `#s` is a distinct private brand on Request and Response,
    // so a Request's body state must be read through its own class.
    const state = __bodyOwnerState(v);
    if (state.bytes !== null) return state.bytes;
    caps = true;
    return __liftStream(v.body, host, collector);
  };
  const lift = (v, path) => {
    if (v === null ||
        (typeof v !== "object" && typeof v !== "function")) return v;
    const cached = __mapGet(seen, v);
    if (cached !== undefined) {
      // The same stub at a second path needs its own host-table entry.
      if (cached === null) {
        try {
          __do_lift_record(token, v, __arrSlice(path));
        } catch (error) {
          throw new DOMException(
            String((error && error.message) || error), "DataCloneError");
        }
      }
      return cached;
    }
    // Host-branded stubs record first, before any WeakMap brand check a
    // tenant could pollute. The host reads the brand (no JS), refuses
    // what the sender could not dispatch to, and records host-side.
    if (__do_is_stub(v)) {
      if (!allowAll && !doOnly && !host) return v;
      try {
        __do_lift_record(token, v, __arrSlice(path));
      } catch (error) {
        throw new DOMException(
          String((error && error.message) || error), "DataCloneError");
      }
      lifted = true;
      if (allowAll || host) caps = true;
      hasDo = true;
      __mapSet(seen, v, null);
      return null;
    }
    const meta = __weakGet(__stubMeta, v);
    if (meta) {
      if (!allowAll && !host) return v;
      lifted = true;
      caps = true;
      if (meta.disposed) throw __stubDisposedError();
      // A stub belongs to the request that received it; another
      // request cannot serialize it (Workerd's IoContext rule).
      if (meta.ctx !== ctx) throw __ctxError("Client");
      meta.disposed = true; // the ref moves to the receiver
      __ctxUnregister(meta);
      if (collector !== null) __arrPush(collector.handles, meta);
      // A received host stub forwards its host id: the reference moves
      // and the round trip stays one hop. This isolate's hold moves with
      // it; the receiver acquires on revive.
      if (meta.entry.host !== undefined) {
        const coords = meta.entry.host;
        try {
          __stub_handoff(coords.id);
        } catch {}
        const marker = { "__cello$stub": coords.id,
                         t: __stubIsolate, h: 1,
                         scope: coords.scope, epoch: coords.epoch,
                         gen: coords.gen, c: meta.callable };
        __mapSet(seen, v, marker);
        return marker;
      }
      if (host) {
        const coords = __exportHostStub(meta.entry, "target");
        if (coords !== null) {
          const marker = { "__cello$stub": coords.id,
                           t: __stubIsolate, h: 1,
                           scope: coords.scope, epoch: coords.epoch,
                           gen: coords.generation, c: meta.callable };
          __mapSet(seen, v, marker);
          return marker;
        }
      }
      const marker = { "__cello$stub": meta.entry.id,
                       t: __stubIsolate, c: meta.callable };
      __mapSet(seen, v, marker);
      return marker;
    }
    const svc = __weakGet(__svcMeta, v);
    if (svc !== undefined) {
      if (!allowAll && !host) return v;
      // A loopback service stub (ctx.exports): name + props cross
      // as plain data and revive as a fresh loopback stub. Props
      // are lifted too -- they may nest further stubs (Workerd's
      // nested channel tokens).
      lifted = true;
      caps = true;
      const marker = { "__cello$svc": svc.name, t: __stubIsolate };
      __mapSet(seen, v, marker);
      if (svc.props !== undefined) marker.p = lift(svc.props, __arrConcat(path, "p"));
      return marker;
    }
    // Workerd refuses to serialize its promise/property handles.
    if (v instanceof __cf.RpcPromise || v instanceof __cf.RpcProperty)
      throw new DOMException(
        'Could not serialize object of type "' +
        (v instanceof __cf.RpcPromise ? "RpcPromise" : "RpcProperty") +
        '". This type does not support serialization.',
        "DataCloneError");
    if (typeof v === "function" || v instanceof __cf.RpcTarget) {
      if (!allowAll && !host) return v;
      lifted = true;
      caps = true;
      const entry = __newEntry(v);
      if (collector !== null) __arrPush(collector.entries, { entry, bridge: false });
      const callable = typeof v === "function";
      if (host) {
        const coords = __exportHostStub(entry, "target");
        if (coords !== null) {
          const marker = { "__cello$stub": coords.id,
                           t: __stubIsolate, h: 1,
                           scope: coords.scope, epoch: coords.epoch,
                           gen: coords.generation, c: callable };
          __mapSet(seen, v, marker);
          return marker;
        }
      }
      const marker = { "__cello$stub": entry.id,
                       t: __stubIsolate,
                       c: callable };
      __mapSet(seen, v, marker);
      return marker;
    }
    // HTTP host types cross by value, as in Workerd's RPC
    // serialization: entry lists for Headers, the buffered bytes
    // for bodies (the marker aliases the live buffer; the clone
    // is the one wire copy), and no signal -- the receiver mints
    // a fresh one. A live stream body cannot cross yet.
    let marker;
    if (v instanceof Headers) {
      if (!allowAll && !host) return v;
      marker = { "__cello$hdr": [...v] };
    } else if (v instanceof Blob) {
      if (!allowAll && !host) return v;
      marker = { "__cello$blob": __cello.$$blobBytes(v), y: v.type };
      if (v instanceof File) {
        marker.n = v.name;
        marker.m = v.lastModified;
      }
    } else if (v instanceof Request) {
      if (!allowAll && !host) return v;
      marker = { "__cello$req": v.url, m: v.method,
                 h: [...v.headers], r: v.redirect, c: v.cf,
                 hb: __requestState(v).hasBody === true, b: liftBody(v) };
    } else if (v instanceof Response) {
      if (!allowAll && !host) return v;
      marker = { "__cello$res": v.status,
                 t: v.statusText ||
                    __STATUS_TEXT[v.status] || "",
                 h: [...v.headers], c: v.cf,
                 e: v.type === "error",
                 b: v.body === null ? null : liftBody(v) };
    } else if (v instanceof ReadableStream ||
               v instanceof WritableStream) {
      if (!allowAll && !host) return v;
      caps = true;
      marker = __liftStream(v, host, collector);
    } else if (v instanceof AbortSignal) {
      marker = __liftSignal(v);
    }
    if (marker !== undefined) {
      lifted = true;
      __mapSet(seen, v, marker);
      return marker;
    }
    const proto = __primGetProto(v);
    if (!__primArrayIsArray(v) &&
        proto !== Object.prototype && proto !== null) {
      // A Proxy emulating neither a plain object nor an RpcTarget
      // is Workerd's canonical proxy serialization error.
      if (__util_proxy_details(v) !== undefined)
        throw new DOMException(
          "Proxy could not be serialized because it is not a " +
          "valid RPC receiver type. The Proxy must emulate either " +
          "a plain object or an RpcTarget, as indicated by the " +
          "Proxy's prototype chain.", "DataCloneError");
      return v; // host/other: leave to the clone
    }
    const out = __primArrayIsArray(v) ? [] : {};
    __mapSet(seen, v, out);
    const keys = __primObjectKeys(v);
    for (let ki = 0; ki < keys.length; ki++) {
      const key = keys[ki];
      // A user value shaped like a wire marker would revive as a live
      // handle. Refuse it on every lift path, including lift=false and
      // storage, so only harness-minted markers (from stubs the sender
      // could already dispatch to -- the lift checks) ever reach the
      // revive path. Durable Object stubs additionally record in the
      // host-side table, so even a shape that reaches the tree grants
      // nothing.
      if (__startsWith(key, "__cello$"))
        throw new DOMException(
          'Could not serialize object with reserved key "' + key + '".',
          "DataCloneError");
      out[key] = lift(v[key], __arrConcat(path, key));
    }
    const orig = originals == null ? undefined : __weakGet(originals, v);
    const disposerSource = orig ?? v;
    const disposer = disposerSource[Symbol.dispose];
    if ((allowAll || host) && !__primArrayIsArray(v) &&
        typeof disposer === "function") {
      lifted = true;
      caps = true;
      const entry =
        __newEntry(__rpcBindMethod(disposer, disposerSource));
      if (collector !== null) __arrPush(collector.entries, { entry, bridge: false });
      // A host disposer crosses as its coordinates; an old reader looks
      // a bare id up and drops a shape it cannot use (fail-closed).
      if (host) {
        const coords = __exportHostStub(entry, "disposer");
        out["__cello$disp"] = coords === null ? entry.id
          : { h: 1, id: coords.id,
              scope: coords.scope, epoch: coords.epoch,
              gen: coords.generation };
      } else {
        out["__cello$disp"] = entry.id;
      }
    }
    return out;
  };
  let tree;
  try {
    tree = lift(value, []);
  } catch (error) {
    __do_lift_abort(token);
    throw error;
  }
  if (!lifted) {
    __do_lift_abort(token);
    return null;
  }
  return { tree, caps, token, hasDo };
};
// Revive host-type markers into real instances, adopting the wire
// bytes directly -- no copy beyond the clone's own.
const __reviveBlob = (marker, bytes) => {
  const blob = marker.n !== undefined
    ? new File([], marker.n,
        { type: marker.y, lastModified: marker.m })
    : new Blob([], { type: marker.y });
  __cello.$$setBlobBytes(blob, bytes);
  return blob;
};
const __adoptBody = (target, bytes) => {
  const state = __bodyOwnerState(target);
  state.bytes = bytes;
  state.text = undefined; // decoded lazily on the first text()/json()
  // A revived Request is built with no `init.body`, so its constructor left
  // `body === null`; presence arrives separately in the marker. Install the
  // coupled stream here when the marker says the body exists (#142).
  if (state.body === null && state.hasBody === true)
    state.body = new CelloBodyStream(target);
  if (state.body !== null) {
    const streamState = __cello.$$bodyStream(state.body);
    streamState.st.bytes = bytes;
    streamState.bytes = bytes;
    __cello.$$readableState(state.body).expectedLength = bytes.byteLength;
  }
};
// A non-bytes `b` is a live-stream body marker: revive it and
// let the constructor adopt it as a streaming body. The body arrives from
// the wire, not from script, so it is exempt from the GET/HEAD body rule an
// incoming GET's body stream would otherwise trip.
const __reviveRequest = (marker, url, revive) => {
  if (!(marker.b instanceof __primUint8Array))
    return new Request(url, { method: marker.m,
      headers: marker.h, redirect: marker.r, cf: marker.c,
      [__PRIOR_BODY]: true,
      body: revive(marker.b) });
  const req = new Request(url, { method: marker.m,
    headers: marker.h, redirect: marker.r, cf: marker.c });
  // The marker carries body presence: an unframed bodyless GET or POST
  // revives with `body === null`, and a Content-Length: 0 request revives
  // with an empty stream. A fetch on the former consumes nothing (#127,
  // #142).
  const reqState = __requestState(req);
  reqState.hasBody = marker.hb === true;
  if (reqState.hasBody) __adoptBody(req, marker.b);
  return req;
};
const __reviveResponse = (marker, revive) => {
  const bytes = marker.b instanceof __primUint8Array;
  // A network-error response carries status 0, which the constructor
  // refuses; revive it at 200 and put the error status back.
  const error = marker.e === true;
  const res = new Response(
    marker.b === null ? null : bytes ? "" : revive(marker.b), {
      status: error ? 200 : marker["__cello$res"], statusText: marker.t,
      headers: marker.h, cf: marker.c });
  if (error) {
    const state = __responseState(res);
    state.status = 0;
    state.ok = false;
    state.type = "error";
  }
  if (bytes) __adoptBody(res, marker.b);
  return res;
};
// Wire a received stream handle to a local endpoint built with
// the ordinary constructors -- nothing new threads through the
// stream hot paths. Read errors surface as Workerd's generic
// premature-disconnect; write errors propagate (Workerd sends
// real errors back through the write loop).
const __foreignStreamOp = () => Promise.reject(new Error(
  "RPC streams cannot cross isolate boundaries yet."));
const __reviveStream = (marker, id, readable, handles) => {
  // A host marker revives over the stub channel, whichever isolate this
  // is -- including the minting one. Same wrappers as below, same
  // disconnect errors, one bounded op per chunk. The revive acquires
  // this isolate's hold; dispose, handoff, and context end drop it,
  // except a stream with a live reader, which the receiver holds past
  // its call. A finished stream drops its hold at once (EOF, cancel,
  // close, abort, or a failed read); a dropped one frees when collected.
  if (marker.h === 1) {
    // The sender moved its hold with the reference, so the revive
    // acquires first; a revive after its invocation ended releases
    // immediately and arrives disposed instead of registering.
    const rctx = __ctxAdopt();
    try {
      __stub_acquire(id);
    } catch {}
    const meta = {
      entry: __hostStubEntry(id, marker),
      disposed: rctx === undefined, ctx: rctx,
    };
    if (rctx === undefined) __stub_release(id).catch(() => {});
    else __ctxRegister(meta);
    handles.push(meta);
    const stream = readable
      ? new ReadableStream({
          async pull(controller) {
            let result;
            try {
              result = await __hostStubOp(meta, ["read"], []);
            } catch {
              __disposeStub(meta);
              throw __rsDisconnect();
            }
            if (result.done) {
              controller.close();
              __disposeStub(meta);
            } else controller.enqueue(result.value);
          },
          // The hold drops once the cancel lands, like close below:
          // releasing first races the owner dropping its entry, and the
          // cancel then never reaches the producer.
          cancel: () => __hostStubOp(meta, ["cancel"], [])
            .catch(() => {})
            .finally(() => __disposeStub(meta)),
        }, { highWaterMark: 0 })
      : new WritableStream({
          write: (chunk) => __hostStubOp(meta, ["write"], [chunk]),
          // The hold drops once the close or abort lands: releasing
          // first could dispose the owner's entry before the op
          // validates.
          close: () => __hostStubOp(meta, ["close"], [])
            .finally(() => __disposeStub(meta)),
          abort: () => __hostStubOp(meta, ["abort"], [])
            .catch(() => {})
            .finally(() => __disposeStub(meta)),
        });
    __rpcStreamMeta.set(stream, meta);
    if (rctx !== undefined) {
      meta.wrapper = new WeakRef(stream);
      __rpcStreamFinalizer.register(stream, meta);
    }
    return stream;
  }
  // A caller-pushed upload revives as a pull reader over the sender's
  // host channel, whichever isolate this is. Same disconnect errors,
  // one bounded op per chunk. Old readers see no `h: 1` and fail
  // closed as foreign, as before.
  if (marker.h === 2 && readable) {
    // A revive after its invocation ended cancels the channel (the
    // sender's pump stops) and arrives disposed, reading EOF. A live
    // revive records this isolate as the holder for the retirement
    // backstop, and holds the channel past its call while a reader is
    // live; a finished read drops it at once, a dropped wrapper when
    // collected.
    const rctx = __ctxAdopt();
    const meta = {
      entry: __uploadEntry(id),
      disposed: rctx === undefined, ctx: rctx,
    };
    if (rctx === undefined) {
      try {
        __upload_cancel(id);
      } catch {}
    } else {
      try {
        __upload_acquire(id);
      } catch {}
      __ctxRegister(meta);
    }
    handles.push(meta);
    const stream = new ReadableStream({
      async pull(controller) {
        let bytes;
        try {
          bytes = await __upload_pull(id);
        } catch {
          __disposeStub(meta);
          throw __rsDisconnect();
        }
        if (bytes[0] === 1) {
          controller.close();
          __disposeStub(meta);
        } else controller.enqueue(bytes.subarray(1));
      },
      cancel: () => {
        try {
          __upload_cancel(id);
        } catch {}
        __disposeStub(meta);
      },
    }, { highWaterMark: 0 });
    __rpcStreamMeta.set(stream, meta);
    if (rctx !== undefined) {
      meta.wrapper = new WeakRef(stream);
      __rpcStreamFinalizer.register(stream, meta);
    }
    return stream;
  }
  const entry = marker.t === __stubIsolate
    ? __stubEntries.get(id) : undefined;
  if (entry === undefined)
    return readable
      ? new ReadableStream({ pull: __foreignStreamOp })
      : new WritableStream({ write: __foreignStreamOp,
          close: __foreignStreamOp, abort: __foreignStreamOp });
  const meta = { entry, disposed: false, ctx: __ctxAdopt() };
  __ctxRegister(meta);
  handles.push(meta);
  const stream = readable
    ? new ReadableStream({
        async pull(controller) {
          let result;
          try {
            result = await __stubOp(meta, ["read"], []);
          } catch {
            __disposeStub(meta);
            throw __rsDisconnect();
          }
          if (result.done) {
            controller.close();
            __disposeStub(meta);
          } else controller.enqueue(result.value);
        },
        // The entry drops once the cancel lands, like close below:
        // disposing first could abort the origin before the cancel walk
        // runs.
        cancel: () => __stubOp(meta, ["cancel"], [])
          .catch(() => {})
          .finally(() => __disposeStub(meta)),
      }, { highWaterMark: 0 })
    : new WritableStream({
        write: (chunk) => __stubOp(meta, ["write"], [chunk]),
        // The entry drops once the close or abort lands: disposing first
        // could abort the origin before the walk runs.
        close: () => __stubOp(meta, ["close"], [])
          .finally(() => __disposeStub(meta)),
        abort: () => __stubOp(meta, ["abort"], [])
          .catch(() => {})
          .finally(() => __disposeStub(meta)),
      });
  __rpcStreamMeta.set(stream, meta);
  meta.wrapper = new WeakRef(stream);
  __rpcStreamFinalizer.register(stream, meta);
  return stream;
};
const __reviveSignal = (marker, id) => {
  const controller = new AbortController();
  const signal = controller.signal;
  __rpcSignalMeta.set(signal, { id });
  if (marker.a) {
    controller.abort(__rpcSignalReasonIn(marker.r));
    return controller.signal;
  }
  let receivers = __rpcSignalReceivers.get(id);
  if (receivers === undefined) {
    receivers = new Set();
    __rpcSignalReceivers.set(id, receivers);
  }
  const receiver = { id, signal: new WeakRef(signal), subscription: null };
  receivers.add(receiver);
  __rpcSignalSubscribe(receiver);
  return signal;
};
// The inverse: markers become live handles. `handles` collects the
// revived stubs (for call-end param disposal or result-tree
// disposal); `disposers` collects remote Symbol.dispose entries.
// `doTable` is the lift's side table: Durable Object stubs install only
// from listed paths before shape revival runs. A `__cello$do`-shaped
// object in the payload is inert data in every path -- including legacy
// envelopes from unpatched senders, which grant nothing.
const __stubRevive = (value, doTable) => {
  const handles = [];
  const disposers = [];
  const seen = new __primSet();
  value = __installDoTable(value, doTable);
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    // Side-table stubs installed above are live handles, not markers:
    // reading a marker key on one would invoke its proxy trap.
    if (__do_is_stub(v) || __weakHas(__stubMeta, v)) return v;
    // Own-property shape reads only: an inherited marker (smuggled via
    // the shared prototype) must not revive -- plain data falls through.
    const stubId =
      __primHasOwn(v, "__cello$stub") ? v["__cello$stub"] : undefined;
    if (stubId !== undefined) {
      // A host marker revives over the stub channel, whichever isolate
      // this is -- including the minting one. The revive acquires this
      // isolate's hold; dispose, handoff, and context end drop it.
      if (v.h === 1) {
        // Like the host stream revive above: acquire the moved hold, but
        // a revive after its invocation ended releases immediately and
        // arrives disposed instead of registering.
        const rctx = __ctxAdopt();
        try {
          __stub_acquire(stubId);
        } catch {}
        const stub = __makeStub(__hostStubEntry(stubId, v), v.c, rctx);
        const meta = __weakGet(__stubMeta, stub);
        if (meta) {
          if (rctx === undefined) {
            meta.disposed = true;
            __stub_release(stubId).catch(() => {});
          }
          __arrPush(handles, meta);
        }
        return stub;
      }
      const entry = v.t === __stubIsolate
        ? __stubEntries.get(stubId) : undefined;
      const stub = entry === undefined
        ? __foreignStub()
        : __makeStub(entry, v.c);
      const meta = __weakGet(__stubMeta, stub);
      if (meta) __arrPush(handles, meta);
      return stub;
    }
    const svcName =
      __primHasOwn(v, "__cello$svc") ? v["__cello$svc"] : undefined;
    if (svcName !== undefined)
      return v.t === __stubIsolate
        ? __entrypointStub(svcName, revive(v.p))
        : __foreignStub();
    // No `__cello$do` shape branch: Durable Object stubs install only
    // from the side table above. Marker-shaped payload objects fall
    // through to plain-data revival and grant nothing.
    const hdr =
      __primHasOwn(v, "__cello$hdr") ? v["__cello$hdr"] : undefined;
    if (hdr !== undefined) return new Headers(hdr);
    const blobBytes =
      __primHasOwn(v, "__cello$blob") ? v["__cello$blob"] : undefined;
    if (blobBytes !== undefined) return __reviveBlob(v, blobBytes);
    const reqUrl =
      __primHasOwn(v, "__cello$req") ? v["__cello$req"] : undefined;
    if (reqUrl !== undefined)
      return __reviveRequest(v, reqUrl, revive);
    const resMarker =
      __primHasOwn(v, "__cello$res") ? v["__cello$res"] : undefined;
    if (resMarker !== undefined)
      return __reviveResponse(v, revive);
    const rsId =
      __primHasOwn(v, "__cello$rs") ? v["__cello$rs"] : undefined;
    if (rsId !== undefined)
      return __reviveStream(v, rsId, true, handles);
    const wsId =
      __primHasOwn(v, "__cello$ws") ? v["__cello$ws"] : undefined;
    if (wsId !== undefined)
      return __reviveStream(v, wsId, false, handles);
    const sigId =
      __primHasOwn(v, "__cello$sig") ? v["__cello$sig"] : undefined;
    if (sigId !== undefined) return __reviveSignal(v, sigId);
    if (__setHas(seen, v)) return v;
    __setAdd(seen, v);
    if (__primArrayIsArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = revive(v[i]);
      return v;
    }
    const proto = __primGetProto(v);
    if (proto !== Object.prototype && proto !== null) return v;
    const keys = __primObjectKeys(v);
    for (let ki = 0; ki < keys.length; ki++) {
      const key = keys[ki];
      if (key === "__cello$disp") {
        const disp = v[key];
        // A host disposer crosses as its coordinates; invoking it is a
        // stub op with an empty path, then a release. The revive
        // acquires the hold the release drops.
        if (disp !== null && typeof disp === "object" && disp.h === 1) {
          // A post-end revive cannot own the disposer: acquire the moved
          // hold and release it immediately, so the handoff completes
          // and the owner entry frees without running anything.
          const rctx = __ctxAdopt();
          try {
            __stub_acquire(disp.id);
          } catch {}
          if (rctx === undefined) __stub_release(disp.id).catch(() => {});
          else __arrPush(disposers, __hostStubEntry(disp.id, disp));
        } else {
          const entry = __stubEntries.get(disp);
          if (entry) __arrPush(disposers, entry);
        }
        delete v[key];
        continue;
      }
      v[key] = revive(v[key]);
    }
    return v;
  };
  return { value: revive(value), handles, disposers };
};
// A marker that crossed an isolate boundary: fail on use, loudly.
const __foreignStub = () => new Proxy(function () {}, {
  get: (_b, prop) => {
    if (prop === "then" || typeof prop !== "string") return undefined;
    return () => Promise.reject(new Error(
      "RPC stubs cannot cross isolate boundaries yet."));
  },
  apply: () => Promise.reject(new Error(
    "RPC stubs cannot cross isolate boundaries yet.")),
});
// Workerd's entrypoint method-visibility rules (worker-rpc.c++):
// reserved lifecycle names are refused outright; only prototype
// methods and accessors are visible -- never own instance state
// (env/ctx live there) and never Object.prototype.
const __entrypointReserved = new Set([
  "constructor", "fetch", "connect", "alarm", "scheduled",
  "webSocketMessage", "webSocketClose", "webSocketError", "dup",
]);
const __entrypointResolve = (inst, prop) => {
  if (__entrypointReserved.has(prop))
    throw new TypeError("'" + prop +
      "' is a reserved method and cannot be called over RPC.");
  if (Object.hasOwn(inst, prop) || !(prop in inst) ||
      prop in Object.prototype)
    throw __rpcNoSuchMethod(prop);
  const value = inst[prop];
  return typeof value === "function" && !__stubMeta.has(value) &&
      !(value instanceof __cf.RpcPromise) &&
      !(value instanceof __cf.RpcProperty)
    ? __rpcBindMethod(value, inst) : value;
};
// A pipeline hop may continue only through plain data, functions,
// RpcTargets, and stubs -- never through an RPC promise/property
// handle or a class instance (Workerd's receiver rules).
const __walkable = (v) =>
  v instanceof __cf.RpcPromise || v instanceof __cf.RpcProperty
    ? false
    : typeof v === "function" || v instanceof __cf.RpcTarget ||
      (typeof v === "object" && v !== null &&
        (Object.getPrototypeOf(v) === Object.prototype ||
          Array.isArray(v)));
// Receiver-side pipeline walk: resolve `path` from `root`, then
// GET the final member (`args` null) or CALL it. Errors name the
// path walked so far, as Workerd's do. A stub mid-walk continues
// against its own target, in the stub's owning context.
const __rpcWalk = async (root, path, args, entrypointRoot) => {
  let value = root;
  for (let i = 0; i < path.length; i++) {
    const meta = __stubMeta.get(value);
    if (meta) {
      if (meta.disposed) throw __stubDisposedError();
      // A host stub mid-walk continues over the stub channel.
      if (meta.entry.host !== undefined)
        return await __hostStubOp(meta, path.slice(i), args);
      const rest = path.slice(i);
      // A mid-walk stub rooted in an ended context continues in the
      // ambient (drive) context instead: reviving under the dead id would
      // take the dead path and break a nested capability the walk returns
      // for the drive's reply lift.
      const mid = meta.entry.ctx;
      const runCtx = mid !== undefined && __ctxLive.has(mid) ? mid : __ctxNow();
      return await __ctxRun(runCtx,
        () => __rpcWalk(meta.entry.target, rest, args, false));
    }
    if (i > 0 && !__walkable(value))
      throw __rpcNoSuchMethod(path[i - 1]);
    const prop = path[i];
    const next = entrypointRoot && i === 0
      ? __entrypointResolve(value, prop)
      : __stubResolve(value, prop);
    if (i === path.length - 1) {
      if (args === null) return next;
      if (typeof next !== "function")
        throw new TypeError(
          '"' + path.join(".") + '" is not a function.');
      return next(...args);
    }
    if (next instanceof __cf.RpcPromise ||
        next instanceof __cf.RpcProperty)
      throw __rpcNoSuchMethod(prop);
    value = next;
  }
  // An empty path applies the root itself (a callable stub).
  if (args === null) return value;
  if (typeof value !== "function")
    throw new TypeError("The RPC stub is not callable.");
  return value(...args);
};
// One stub-mediated op: clone through the RPC envelope both ways,
// so nested stubs, errors, and uncloneables behave exactly as a
// dispatched call. Args serialize in the caller's context (its
// stubs must be its own to transfer); the decode, the walk, and
// the reply serialization run in the stub's owning context, so
// stubs minted by the target belong to the target's context.
// Params received by the target are disposed when the op ends
// (Workerd's param-disposal rule), except a received stream with a
// live reader, which the receiver holds past the call.
const __stubOp = (meta, path, args, token = 0) => {
  if (meta.disposed) return Promise.reject(__stubDisposedError());
  const entry = meta.entry;
  // The cell that minted this stub left residency, so `entry.target`
  // belongs to an instance this node released. The stub fails here
  // rather than calling into it.
  if (entry.released) return Promise.reject(__releasedStubError());
  // A stub rooted in an aborted context is broken: reject with the
  // abort reason, before and after the dispatch (the target may
  // abort its own context mid-call). Gated on one field read.
  if (__abortedCtxs.size !== 0) {
    const aborted = __abortedCtxs.get(entry.ctx);
    if (aborted !== undefined)
      return Promise.reject(__postAbortError(aborted));
  }
  const argsSc = args === null ? null : __rpcOut(args, true);
  // An entry outlives its minting invocation, so a drive usually runs
  // under an ended context: run it under a fresh per-drive rescue
  // instead, so nested revives register again and concurrent drives
  // never dispose each other's handles at their ends. A drive under a
  // still-live entry context shares that invocation (its owner). The
  // drive ends its rescue after its reply lift; abort tracking below
  // still keys on the entry's own context, exactly as before.
  const entryCtx = entry.ctx;
  const rescue = entryCtx === undefined || !__ctxLive.has(entryCtx)
    ? __nextCtxId++ : null;
  if (rescue !== null) __ctxLive.set(rescue, 1);
  const runCtx = rescue ?? entryCtx;
  const dispatch = (async () => {
    try {
    // Workerd delivers RPC asynchronously: the callee must not run
    // before the caller's synchronous code. A call made just after
    // a not-yet-delivered ctx.abort counts as in flight (rejects
    // with the reason, not the post-abort message). Bodies queue
    // in call order, so e-order holds.
    await null;
    // The cell that minted this stub gates it like any other event.
    // The op is dispatched inside the isolate and never becomes a
    // drive, so it is the one delivery point that has to ask here
    // rather than in Rust. A stub carrying the running critical
    // section re-enters it; everything else queues, and a section
    // that failed refuses what queued.
    const cell = entry.scope;
    if (cell !== undefined) {
      const block = __cellBlocks.get(cell);
      if (block !== undefined && (entry.section === null ||
          entry.section !== block.holder))
        await __gate_wait(cell);
    }
    const reply = await __ctxRun(runCtx,
      () => __rpcRun(async () => {
        const decoded =
          argsSc === null ? null : __rpcDesArgs(argsSc);
        try {
          return await __rpcWalk(entry.target, path,
            decoded === null ? null : decoded.args, false);
        } finally {
          if (decoded !== null) __disposeReceived(decoded.received);
        }
      }, true));
    if (__abortedCtxs.size !== 0) {
      const aborted = __abortedCtxs.get(entry.ctx);
      if (aborted !== undefined)
        throw aborted instanceof __ActorAbort
          ? aborted.reason : aborted;
    }
    return __rpcDes(reply);
    } finally {
      if (rescue !== null) __ctxEnd(rescue);
    }
  })();
  if (entry.ctx === undefined) return dispatch;
  // Race the op against its hosting context's abort: a hung callee
  // never settles, so the settlement check above cannot reach it.
  // A late settlement lands on an already-settled promise (no-op).
  return new Promise((resolve, reject) => {
    const untrack = __opTrack(entry.ctx, reject);
    dispatch.then(
      (value) => { untrack(); resolve(value); },
      (error) => { untrack(); reject(error); });
  });
};
// One stub-mediated op against another isolate: the caller's half of
// `__dispatchStubOp`. Args serialize with host lift (a Durable Object
// caller mints host ids back; a Worker-owned value keeps a same-isolate
// marker and fails on use, as before); the reply decodes like any RPC
// reply, so nested capabilities revive. Races the caller's context abort
// the way `__stubOp` races its hosting context.
const __hostStubOp = (meta, path, args, token = 0) => {
  if (meta.disposed) return Promise.reject(__stubDisposedError());
  const host = meta.entry.host;
  if (__abortedCtxs.size !== 0 && meta.ctx !== undefined) {
    const aborted = __abortedCtxs.get(meta.ctx);
    if (aborted !== undefined)
      return Promise.reject(__postAbortError(aborted));
  }
  const argsSc = args === null ? null : __rpcOut(args, "host");
  const dispatch = (async () =>
    __rpcDes(await __stub_call(
      host.id, host.scope, JSON.stringify(path), argsSc,
      token || undefined)))();
  if (meta.ctx === undefined) return dispatch;
  return new Promise((resolve, reject) => {
    const untrack = __opTrack(meta.ctx, reject);
    dispatch.then(
      (value) => { untrack(); resolve(value); },
      (error) => { untrack(); reject(error); });
  });
};
// Resolve a path against a local, already-revived value. A hop
// landing on a same-isolate stub delegates the rest of the path
// to the stub's target; everything else is a plain [[Get]] so
// Durable Object stubs and Proxies participate.
const __walkLocal = (parent, path, args) => {
  for (let i = 0; i < path.length; i++) {
    const meta = __stubMeta.get(parent);
    if (meta) {
      if (meta.entry.host !== undefined)
        return __hostStubOp(meta, path.slice(i), args);
      return __stubOp(meta, path.slice(i), args);
    }
    const prop = path[i];
    const member = parent == null ? undefined : parent[prop];
    if (i < path.length - 1) {
      parent = member;
      continue;
    }
    if (args === null) return member;
    if (typeof member !== "function") {
      if (member === undefined) throw __rpcNoSuchMethod(prop);
      throw new TypeError('"' + prop + '" is not a function.');
    }
    // [[Call]] directly: `.apply` on a stub proxy would be a
    // remote property access, not an invocation.
    return Reflect.apply(member, parent, args);
  }
  if (args === null) return parent;
  const meta = __stubMeta.get(parent);
  if (meta) {
    if (meta.entry.host !== undefined)
      return __hostStubOp(meta, [], args);
    return __stubOp(meta, [], args);
  }
  if (typeof parent !== "function")
    throw new TypeError("The RPC value is not callable.");
  return parent(...args);
};
// `rpc_dispose_cancels_call`: a JS RPC call's promise is disposable. With
// the flag disposing it while in flight cancels the call and rejects with an
// AbortError; without it disposal waits for the call and disposes its result
// when it arrives, as workerd's JsRpcPromise does (`worker-rpc.c++`).
const __rpcDisposeCancelsCall = () => __cell.compat.rpcDisposeCancelsCall === true;
const __rpcNewCancelToken = () =>
  __rpcDisposeCancelsCall() ? Number(__op_cancel_token()) : 0;
const __rpcDisposedError = () => new DOMException(
  "The RPC call was canceled because its promise was disposed.",
  "AbortError",
);
const __tryRpcDispose = (value) => {
  if (value === null || (typeof value !== "object" && typeof value !== "function"))
    return;
  const dispose = value[Symbol.dispose];
  if (typeof dispose === "function") dispose.call(value);
};
// Wrap a call's raw promise with a disposal-aware promise. `cancel` reaches
// the host operation when the flag enables cancellation; without it disposal
// still disposes the result once the call completes.
const __decorateRpcCall = (raw, cancel) => {
  const cancels = __rpcDisposeCancelsCall();
  let state = 0; // 0 pending, 1 fulfilled, 2 rejected
  let result;
  let disposed = false;
  let resolveOuter;
  let rejectOuter;
  const outer = new Promise((resolve, reject) => {
    resolveOuter = resolve;
    rejectOuter = reject;
  });
  raw.then(
    (value) => {
      state = 1;
      result = value;
      if (disposed) {
        try { __tryRpcDispose(value); } catch {}
        if (cancels) return;
        resolveOuter(value);
        return;
      }
      resolveOuter(value);
    },
    (error) => {
      state = 2;
      if (disposed && cancels) return;
      rejectOuter(error);
    },
  );
  const dispose = () => {
    if (disposed) return;
    disposed = true;
    if (state === 0) {
      if (cancels) {
        // `using` may leave without awaiting; report the cancellation only to
        // whoever later awaits, never as an unhandled rejection.
        outer.catch(() => {});
        if (cancel) {
          const cancelNow = cancel;
          cancel = null;
          try { cancelNow(); } catch {}
        }
        rejectOuter(__rpcDisposedError());
      }
      return;
    }
    if (state === 1) __tryRpcDispose(result);
  };
  if (typeof Symbol.dispose === "symbol") {
    Object.defineProperty(outer, Symbol.dispose, {
      value: dispose,
      configurable: true,
      writable: true,
    });
  }
  return outer;
};
// A session is one place pipeline ops resolve: the local value a
// call returned, a same-isolate stub's target, or a named
// entrypoint (whose paths resolve receiver-side in one op).
const __valueSession = (promise) => ({
  root: () => promise,
  get: (path) => promise.then((v) => __walkLocal(v, path, null)),
  call: (path, args) =>
    __decorateRpcCall(promise.then((v) => __walkLocal(v, path, args)), null),
});
const __stubCall = (meta, path, args) => {
  const token = __rpcNewCancelToken();
  const raw = meta.entry.host !== undefined
    ? __hostStubOp(meta, path, args, token)
    : __stubOp(meta, path, args, token);
  return __decorateRpcCall(raw, token ? () => __op_cancel(token) : null);
};
const __stubSession = (meta) => meta.entry.host !== undefined
  ? {
      get: (path) => __hostStubOp(meta, path, null),
      call: (path, args) => __stubCall(meta, path, args),
    }
  : {
      get: (path) => __stubOp(meta, path, null),
      call: (path, args) => __stubCall(meta, path, args),
    };
const __entrypointSession = (name, local, script, makeInst, propsSc) => ({
  get: (path) => local
    ? (async () => {
        __charge_subrequest();
        return __rpcDes(
          await __entrypointOp(name, path, null, true, makeInst));
      })()
    : (async () => __rpcDes(
        await __svc_rpc(
          script, name, JSON.stringify(path), null, propsSc)))()
  ,
  call: (path, args) => {
    const argsSc = __rpcOut(args, local ? true : "do");
    if (local) {
      __charge_subrequest();
      let cancelLocal = null;
      const raw = (async () => __rpcDes(await __entrypointOp(
        name, path, argsSc, true, makeInst, undefined,
        (cancelEntry) => { cancelLocal = cancelEntry; })))();
      return __decorateRpcCall(raw, () => cancelLocal?.());
    }
    const token = __rpcNewCancelToken();
    const raw = (async () => __rpcDes(
      await __svc_rpc(
        script, name, JSON.stringify(path), argsSc, propsSc,
        token || undefined)))();
    return __decorateRpcCall(raw, token ? () => __op_cancel(token) : null);
  },
});
// Workerd's JsRpcPromise/JsRpcProperty: awaitable, callable, and
// property access extends a path resolved at the far end, so
// intermediates obey Workerd's receiver rules. `ctx` is the node's
// owning request context -- null marks a context-free node (a
// property path rooted directly at a service binding, which
// starts a fresh session per await); a foreign context awaiting a
// property or calling through the node gets Workerd's
// cross-context error. Depth is capped like Workerd's
// MAX_PROPERTY_DEPTH.
const __makeNode = (session, path, ctx) => {
  let promise;
  const value = () => promise ??= (() => {
    if (path.length === 0) return session.root();
    if (ctx !== null && ctx !== __ctxNow())
      return Promise.reject(__ctxError("Pipeline"));
    return session.get(path);
  })();
  const brand =
    path.length === 0 ? __cf.RpcPromise : __cf.RpcProperty;
  return new Proxy(function () {}, {
    getPrototypeOf: () => brand.prototype,
    get: (_b, p) => {
      if (p === "then")
        return (onOk, onErr) => value().then(onOk, onErr);
      if (p === "catch") return (onErr) => value().catch(onErr);
      if (p === "finally")
        return (onDone) => value().finally(onDone);
      if (typeof Symbol.dispose === "symbol" && p === Symbol.dispose) {
        if (path.length !== 0) return undefined;
        return () => {
          const current = value();
          const dispose = current[Symbol.dispose];
          if (typeof dispose === "function") return dispose.call(current);
        };
      }
      if (typeof p !== "string") return undefined;
      if (path.length >= 5120)
        throw new TypeError(
          "RPC pipelined property chain is too deep.");
      return __makeNode(session, [...path, p], ctx);
    },
    apply: (_b, _this, args) => {
      let call;
      if (ctx !== null && ctx !== __ctxNow()) {
        call = Promise.reject(__ctxError("JsRpcPromise"));
        call.catch(() => {});
      } else {
        // Eager, so concurrent calls keep e-order.
        call = session.call(path, args);
      }
      return __makeNode(
        __valueSession(call), [], ctx ?? __ctxNow());
    },
  });
};
const __makeStub = (entry, callable, rctx = __ctxAdopt()) => {
  const meta =
    { entry, callable, disposed: false, ctx: rctx };
  __ctxRegister(meta);
  const stub = new Proxy(function () {}, {
    getPrototypeOf: () => __cf.RpcStub.prototype,
    get: (_b, prop) => {
      if (prop === "then") return undefined;
      if (prop === Symbol.dispose) return () => __disposeStub(meta);
      if (prop === "dup") return () => {
        if (meta.disposed) throw __stubDisposedError();
        const dupCtx = __ctxAdopt();
        // A dup after its invocation ended is already disposed (like a
        // post-end revive): it takes no hold and no ref, and fails on
        // use. Same-isolate dups keep today's behavior.
        if (dupCtx === undefined && entry.host !== undefined) {
          const dead = __makeStub(entry, callable, dupCtx);
          __stubMeta.get(dead).disposed = true;
          return dead;
        }
        entry.refs++;
        // A dup'd host handle is a second live handle: it acquires its
        // own hold, and each dispose drops one.
        if (entry.host !== undefined) {
          try {
            __stub_acquire(entry.host.id);
          } catch {}
        }
        return __makeStub(entry, callable, dupCtx);
      };
      if (typeof prop !== "string") return undefined;
      return __makeNode(__stubSession(meta), [prop], __ctxNow());
    },
    apply: (_b, _this, args) => __makeNode(
      __valueSession(__stubCall(meta, [], args)), [], __ctxNow()),
  });
  __stubMeta.set(stub, meta);
  return stub;
};
// workerd's service-stub members live on `ServiceStub.prototype` (tagged
// `[object Fetcher]`, with `fetch` and `connect`), and a loopback stub gets a
// `LoopbackServiceStub` level of its own above it. One WeakMap holds each
// stub's fetch, so the member a Worker reads off the prototype is the one
// that serves every stub kind, exactly as workerd's shared method does (#259).
const __serviceStubFetch = Object.defineProperty(function () {
  const fetch = __weakGet(__serviceStubFetchers, this);
  if (fetch === undefined) throw __illegalInvocation();
  return fetch(arguments[0], arguments[1]);
}, "name", { value: "fetch", configurable: true });
const __serviceStubConnect = Object.defineProperty(function () {
  // The receiver check comes first, as a native method's does: a detached
  // `connect` is not a capability either.
  if (!__weakHas(__serviceStubFetchers, this)) throw __illegalInvocation();
  // WebIDL refuses a missing argument before the union converts, and an
  // explicit `undefined` is the dictionary's required-members refusal, both
  // as `Fetcher.connect` reports them.
  if (arguments.length === 0)
    throw new TypeError(
      "Failed to execute 'connect' on 'Fetcher': parameter 1 is not of " +
        "type 'SocketAddress or string'.");
  __socketAddress(arguments[0]);
  __socketOptions(arguments[1]);
  throw new Error(
    "connect() is not implemented in cello: a service stub has no TCP " +
      "transport");
}, "name", { value: "connect", configurable: true });
// A loopback service stub for one of this worker's own entrypoints -- the
// ctx.exports surface. Calling the stub itself returns a new stub carrying
// per-instance props, delivered to the class constructor as ctx.props
// (Workerd's ctx.exports.Name({ props })).
const __svcMeta = new WeakMap();
const __entrypointStub = (name, props) => {
  let inst;
  const makeInst = props === undefined ? undefined : () => {
    if (inst !== undefined) return inst;
    const cls = __cell.entrypoints[name];
    if (typeof cls !== "function")
      throw new TypeError(
        "The entrypoint " + name + " cannot carry props.");
    // Construction gets its own event, like a top-level invocation, and hands
    // that event's drain to the enclosing one. This runs inside the event of
    // the first method call on the stub, so a ctx.waitUntil() call in the
    // constructor drains before that call replies.
    inst = __constructEntrypoint(cls, props);
    return inst;
  };
  const session = __entrypointSession(name, true, null, makeInst);
  const bare = () => {};
  // workerd's loopback handles carry no own `name`/`length`, and the service
  // stub's tag comes from its prototype level (#259).
  delete bare.name;
  delete bare.length;
  const stub = new Proxy(bare, {
    getPrototypeOf: () => __handleProto("service"),
    get: (_b, prop) => {
      if (prop === "then") return undefined;
      if (prop === "fetch") return __serviceStubFetch;
      if (prop === "connect") return __serviceStubConnect;
      // A symbol read still belongs to the interface: the tag is the level's.
      if (typeof prop !== "string") return __handleProto("service")[prop];
      if (prop === "getRpcMethodForTestOnly")
        return (n) => __makeNode(session, [String(n)], null);
      return __makeNode(session, [prop], null);
    },
    apply: (_b, _this, args) =>
      __entrypointStub(name, args[0]?.props),
  });
  // A Fetcher's fetch() is an HTTP request, as a service binding's is.
  __weakSet(__serviceStubFetchers, stub, (input, init) => __makeServiceBinding(
    __cell.script, name === "default" ? null : name,
    props === undefined ? undefined : __rpcOut(props, false),
  ).fetch(input, init));
  __weakSet(__svcMeta, stub, { name, props });
  __weakSet(__outboundMeta, stub, {
    script: __cell.script,
    entrypoint: name,
    props,
  });
  return stub;
};
// ---- stored stubs ----------------------------------------------
// Durable Object storage accepts only stubs with durable identity:
// loopback service stubs (entrypoint name + props re-mint a fresh
// stub on read) and Durable Object stubs (HMAC'd id + class revive
// in any isolate). A transient handle -- a received RPC stub, a
// function, an RpcTarget -- dies with its isolate; persisting its
// entry id would revive garbage after a restart, so it is refused.
// A stub-bearing row is written as 0x01 + clone(marker tree), off
// the plain-clone fast path (the lift runs only after the plain
// clone already threw, exactly like the RPC envelope). Reads hand
// tagged rows to JS as [sentinel, tree]; the sentinel never leaves
// this script and no user value can decode to it, so revival
// cannot be spoofed by data shaped like a marker.
const __storedSentinel = {};
const __storedLift = (value) => {
  let lifted = false;
  const seen = new __primMap();
  const token = __do_lift_begin();
  const lift = (v, path) => {
    if (v === null ||
        (typeof v !== "object" && typeof v !== "function")) return v;
    const cached = __mapGet(seen, v);
    if (cached !== undefined) {
      if (cached === null) {
        try {
          __do_lift_record(token, v, __arrSlice(path));
        } catch (error) {
          throw new DOMException(
            String((error && error.message) || error), "DataCloneError");
        }
      }
      return cached;
    }
    // Host-branded stubs record first, before any other brand check.
    if (__do_is_stub(v)) {
      try {
        __do_lift_record(token, v, __arrSlice(path));
      } catch (error) {
        throw new DOMException(
          String((error && error.message) || error), "DataCloneError");
      }
      lifted = true;
      __mapSet(seen, v, null);
      return null;
    }
    // Ordering mirrors __stubLift: identify proxies by their
    // side tables and brands before touching any property -- a
    // stub or pipeline proxy answers every property read with a
    // fresh RpcProperty node.
    if (__weakHas(__stubMeta, v) || v instanceof __cf.RpcTarget)
      throw new DOMException(
        "Durable Object storage can only store stubs with " +
        "durable identity: service stubs from ctx.exports and " +
        "Durable Object stubs. This value is a transient RPC " +
        "handle that would not survive a restart.",
        "DataCloneError");
    const svc = __weakGet(__svcMeta, v);
    if (svc !== undefined) {
      lifted = true;
      const marker = { "__cello$svc": svc.name };
      __mapSet(seen, v, marker);
      if (svc.props !== undefined) marker.p = lift(svc.props, __arrConcat(path, "p"));
      return marker;
    }
    if (v instanceof __cf.RpcPromise ||
        v instanceof __cf.RpcProperty)
      throw new DOMException(
        'Could not serialize object of type "' +
        (v instanceof __cf.RpcPromise ? "RpcPromise" : "RpcProperty") +
        '". This type does not support serialization.',
        "DataCloneError");
    if (typeof v === "function") return v; // leave to the clone
    if (__primArrayIsArray(v)) {
      const out = [];
      __mapSet(seen, v, out);
      // Indices copy below; extras are dropped, but a forged marker in an
      // extra must still be refused, not silently kept as inert data.
      const ekeys = __primObjectKeys(v);
      for (let ei = 0; ei < ekeys.length; ei++) {
        const key = ekeys[ei];
        if (__startsWith(key, "__cello$"))
          throw new DOMException(
            'Could not serialize object with reserved key "' + key + '".',
            "DataCloneError");
      }
      for (let i = 0; i < v.length; i++) out[i] = lift(v[i], __arrConcat(path, i));
      return out;
    }
    const proto = __primGetProto(v);
    if (proto !== Object.prototype && proto !== null)
      return v; // host/other: leave to the clone
    const out = {};
    __mapSet(seen, v, out);
    const keys = __primObjectKeys(v);
    for (let ki = 0; ki < keys.length; ki++) {
      const key = keys[ki];
      // As in __stubLift: a user value shaped like a wire marker would
      // revive as a live stub on read. Refuse it while lifting.
      if (__startsWith(key, "__cello$"))
        throw new DOMException(
          'Could not serialize object with reserved key "' + key + '".',
          "DataCloneError");
      out[key] = lift(v[key], __arrConcat(path, key));
    }
    return out;
  };
  let tree;
  try {
    tree = lift(value, []);
  } catch (error) {
    __do_lift_abort(token);
    throw error;
  }
  if (!lifted) {
    __do_lift_abort(token);
    return null;
  }
  return { tree, token };
};
// Encode one stub-bearing value for storage. Rethrows the original
// clone error when nothing was liftable, so plain uncloneables
// fail exactly as they always did. Tag 0x03 carries the host-table
// `[tree, sideTable]` envelope (table and tag written host-side);
// pre-host-table 0x01/0x02 rows read back as plain data with no revive.
const __storedBytes = (value, error) => {
  const lifted = __storedLift(value);
  if (lifted === null) throw error;
  try {
    return __do_lift_finish_stored(lifted.token, lifted.tree);
  } catch (error_) {
    throw new DOMException(
      String((error_ && error_.message) || error_), "DataCloneError");
  }
};
// Test-only: write a pre-gate 0x01 envelope with an arbitrary tree, so
// the upgrade path (old rows grant nothing) is exercisable. Defined only
// on nodes booted with CELLO_TEST_WAIT=1, like the other test-only
// globals; production isolates never define it (H4). Planting 0x01 is
// safe by construction -- those rows decode as plain data.
if (__test_wait_enabled())
  globalThis.__celloPlantStoredV1ForTestOnly = (scope, key, tree) => {
    __storage_put_serialized(String(scope), String(key),
      __bytes_tagged(1, __sc_encode(tree)));
  };
const __storedRevive = (pair) => {
  const seen = new __primSet();
  let value = __primArrayIsArray(pair) ? pair[0] : pair;
  const table = __primArrayIsArray(pair) ? pair[1] : undefined;
  value = __installDoTable(value, table);
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    if (__do_is_stub(v)) return v;
    const svcName =
      __primHasOwn(v, "__cello$svc") ? v["__cello$svc"] : undefined;
    if (svcName !== undefined)
      return __entrypointStub(svcName, revive(v.p));
    // No `__cello$do` shape branch: stored stubs install only from the
    // side table above. Marker-shaped payload objects -- including any
    // smuggled through a class instance -- stay inert data.
    if (__setHas(seen, v)) return v;
    __setAdd(seen, v);
    if (__primArrayIsArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = revive(v[i]);
      return v;
    }
    const proto = __primGetProto(v);
    if (proto !== Object.prototype && proto !== null) return v;
    const keys = __primObjectKeys(v);
    for (let ki = 0; ki < keys.length; ki++) {
      const key = keys[ki];
      v[key] = revive(v[key]);
    }
    return v;
  };
  return revive(value);
};
const __unwrapStored = (v) =>
  __primArrayIsArray(v) && v[0] === __storedSentinel
    ? __storedRevive(v[1]) : v;
// A map result is wrapped as a whole only when it holds at least
// one tagged row, so the per-entry walk never runs on plain data.
const __unwrapStoredMap = (v) => {
  if (!__primArrayIsArray(v) || v[0] !== __storedSentinel) return v;
  const map = v[1];
  for (const [key, value] of map)
    map.set(key, __unwrapStored(value));
  return map;
};
// ctx.exports, as workerd's server builds it: a loopback stub for
// `default` and each other entrypoint, a namespace for each exported
// Durable Object class with storage, and a class, for facets, for
// each other exported one. Built once, on first access -- ctx
// construction itself only carries the getter.
let __ctxExportsCache;
const __ctxExports = () => __ctxExportsCache ??= (() => {
  const out = {};
  for (const name of Object.keys(__cell.entrypoints))
    out[name] = __entrypointStub(name, undefined);
  for (const name of Object.keys(__cell.objectEntrypoints))
    out[name] = __entrypointStub(name, undefined);
  // Loader 0 is the script's own isolate: a facet of such a class runs
  // beside the object that holds it. A class with a namespace is its loopback
  // namespace handle; one without is a loopback class handle.
  const actor = (name) => Object.hasOwn(__cell.namespaceKeys, name)
    ? __makeLoopbackNamespace(name)
    : __makeLoopbackDurableObjectClass(name, "LoopbackDurableObjectClass");
  // A runtime-supplied class is never a Worker's export, whatever registered
  // it: the host injects the exact list -- `deploy::is_reserved_class`'s four
  // fleet classes plus this script's workflow alias, which nothing here could
  // name by shape without a second copy of that rule (#259).
  const reserved = (name) => __cell.reservedClasses.includes(name);
  for (const name of Object.keys(__cell.doExports)) {
    if (reserved(name)) continue;
    out[name] = actor(name);
  }
  // Every other export is one too: workerd treats a class that inherits no
  // entrypoint base as a Durable Object class (missingSuperclass), and a
  // plain function export is a handler, both of which reach `ctx.exports`
  // (#259).
  for (const name of Object.keys(__cell.classes)) {
    if (reserved(name) || Object.hasOwn(out, name)) continue;
    // A module export name cannot begin with a dot, so the reserved `.cron`
    // cell is the runtime's, never a handle.
    if (name.startsWith(".")) continue;
    out[name] = actor(name);
  }
  // A module's `WorkflowEntrypoint` classes are the Workflows it declares, and
  // workerd keys each one by its class name, not its binding name: the entry
  // is the workflow binding (`[object WrappedBinding]`), a distinct object over
  // the same instance store `env.<binding>` reaches (#266). A workflow class
  // never reaches `__cell.classes`, so no earlier loop has claimed the name.
  for (const workflow of Object.keys(__cell.workflows))
    out[__cell.workflows[workflow]] = __makeWorkflow(workflow);
  return out;
})();
// ---- RPC envelope ----------------------------------------------
// Serialize one payload. `lift` marks a transport where stub-able
// values may cross as markers: `true` mints same-isolate markers,
// "host" mints host-routable ids for entries a cell owns (Durable
// Object RPC across isolates), "do" is the cross-isolate
// service-binding mode (DO stubs plus signals only); elsewhere they
// stay a DataCloneError, exactly as before stubs existed.
//
// Tags 1/2 carry a bare marker tree with no Durable Object stubs. Tags
// 5/6 carry `[tree, hostTable]` with the host-side table; the tag, never
// the payload shape, tells the two apart, so a legacy tree that happens
// to look like a pair cannot smuggle a table. Legacy 3/4 (JS-built
// tables) revive the tree with no table and grant nothing. Every tag is
// written host-side, so a polluted `Uint8Array.prototype.set` cannot
// flip it (H3).
const __rpcOut = (value, lift) => {
  const projected = __rpcProject(value);
  try {
    if (projected.liftable) throw new TypeError("host value");
    return __sc_encode(projected.tree);
  } catch (error) {
    // A cross-isolate call lifts only a live signal (plus DO stubs in "do"
    // mode). A same-isolate call can also transfer the existing host values
    // and JS capability handles.
    // A host lift that throws (a mint cap) or whose marker tree fails to
    // encode restores what it moved and drops what it minted: a failed
    // send keeps the sender's handles and leaks nothing on either side.
    const collector =
      lift === "host" ? { entries: [], handles: [] } : null;
    let lifted;
    try {
      lifted =
        __stubLift(projected.tree, lift, projected.originals, collector);
    } catch (liftError) {
      __unliftFailed(collector);
      throw liftError;
    }
    if (lifted === null) throw __dataCloneError(error);
    try {
      if (lifted.hasDo) {
        return __do_lift_finish_rpc(lifted.token, lifted.tree, lifted.caps);
      }
      __do_lift_abort(lifted.token);
      return __rpc_encode_bare(lifted.tree, lifted.caps);
    } catch (error_) {
      __unliftFailed(collector);
      throw __dataCloneError(error_);
    }
  }
};
// A callee exception as tagged bytes: the Error crosses by value
// (V8 serializes Error natively), custom own properties beside it. The
// tag is written host-side with the other envelope tags.
const __rpcErrOut = (error) => {
  // Workerd rethrows the callee's value: an Error subclass keeps its class,
  // a DOMException stays one, a non-Error object stays an object, and a
  // primitive becomes an Error with its text. `name` rides in the props
  // because V8 only round-trips the standard Error subclass names.
  const isDom = error instanceof Error && error instanceof __primDOMException;
  let value = error;
  let meta;
  if (isDom) {
    meta = { kind: "dom" };
  } else if (error instanceof Error) {
    meta = { kind: "error" };
  } else if (error !== null && typeof error === "object") {
    meta = { kind: "object" };
  } else {
    value = new Error(String(error));
    meta = { kind: "primitive" };
  }
  const props = value instanceof Error
    ? { ...value, name: value.name } : {};
  let sc;
  try {
    sc = __sc_encode([value, props, meta]);
  } catch {
    const error_ = new Error(String(error?.message ?? error));
    sc = __sc_encode([
      error_, { name: String(error?.name ?? "Error") }, { kind: "primitive" },
    ]);
  }
  return __bytes_tagged(0, sc);
};
// The callee half of one RPC: run `body`, answer tagged bytes.
const __rpcRun = async (body, lift) => {
  try {
    return __rpcOut(await body(), lift);
  } catch (error) {
    return __rpcErrOut(error);
  }
};
const __rpcDesArgs = (bytes) => {
  const [tag, decoded] = __rpc_decode_bytes(bytes);
  if (tag === 0xff)
    return { args: decoded, received: [] };
  if (tag === 5 || tag === 6) {
    const revived = __stubRevive(decoded[0], decoded[1]);
    return { args: revived.value, received: revived.handles };
  }
  const revived = __stubRevive(decoded);
  return { args: revived.value, received: revived.handles };
};
// The caller half: decode a reply, rebuilding stubs and rethrowing
// callee exceptions as real Errors with the callee's own
// properties, `.remote`, and a local (caller-side) stack. The tag is
// checked and sliced host-side; legacy 3/4 arrive as the tree with no
// table and grant nothing.
// A plain object or array RPC result is disposable even when it carries no
// stubs: `using result = await service.method()` must work for pure data,
// as in workerd (upstream #260). Anything else that revives as an object --
// a stub, a Response, a stream -- keeps exactly the disposal it already had,
// so only the plain-data shapes matched here gain one. Attaching at the top
// result alone is enough: nested stubs are still collected into this
// result's handles and released together.
const __isPlainRpcResult = (v) =>
  __primArrayIsArray(v) ||
  ((proto) => proto === Object.prototype || proto === null)(
    __primGetProto(v));
const __rpcDes = (bytes) => {
  const [tag, decoded] = __rpc_decode_bytes(bytes);
  if (tag === 0) {
    const [value, props, meta] = decoded;
    let thrown = value;
    if (meta !== undefined && meta.kind === "dom") {
      // V8 clones the Error base, so the class comes back from the meta and
      // the DOMException name from the props.
      thrown = new __primDOMException(
        value?.message ?? "", props?.name ?? value?.name ?? "Error");
      Object.assign(thrown, props);
    } else if (value instanceof Error) {
      Object.assign(value, props);
    }
    if (thrown !== null && typeof thrown === "object") {
      thrown.remote = true;
      if (thrown instanceof Error) {
        thrown.stack = __remoteStackLine(thrown.name, thrown.message) +
          __callerFrames();
      }
    }
    throw thrown;
  }
  {
    // A pure-data reply crosses as a bare clone with no table to revive:
    // the value is fresh, so a no-op dispose makes it `using`-compatible
    // without touching the callee's object.
    if (tag === 0xff) {
      if (decoded !== null && typeof decoded === "object" &&
          __isPlainRpcResult(decoded)) {
        __primDefineProp(decoded, Symbol.dispose, {
          configurable: true,
          value: () => {},
        });
      }
      return decoded;
    }
    const { value, handles, disposers } =
      (tag === 5 || tag === 6)
        ? __stubRevive(decoded[0], decoded[1])
        : __stubRevive(decoded);
    if (value !== null && typeof value === "object" &&
        !__weakHas(__stubMeta, value) &&
        (handles.length > 0 || disposers.length > 0 ||
          __isPlainRpcResult(value))) {
      __primDefineProp(value, Symbol.dispose, {
        configurable: true,
        value: () => {
          for (const handle of handles) __disposeStub(handle);
          for (const entry of disposers) {
            // A host disposer runs remotely, then releases; the release
            // waits for the invocation so the id stays valid for it.
            if (entry.host !== undefined) {
              __hostStubOp(
                { entry, disposed: false, ctx: undefined }, [], [])
                .catch(() => {})
                .finally(() => {
                  __stub_release(entry.host.id).catch(() => {});
                });
              continue;
            }
            __stubEntries.delete(entry.id);
            Promise.resolve().then(() => entry.target());
          }
        },
      });
    }
    return value;
  }
};
// Deprecated Fetcher `get()`/`put()`/`delete()` HTTP helpers, kept by
// the fetcher_has_get_put_delete compat flag (Workerd http.c++):
// shortcuts for fetch() with the corresponding method.
const __fetcherStatus = (res, method) => {
  if (res.status >= 200 && res.status < 300) return;
  throw new Error("HTTP " + method + " request failed: " + res.status +
    " " + (res.statusText || __STATUS_TEXT[res.status] || ""));
};
const __fetcherHelper = (fetch, prop) => {
  if (prop === "get") return async (url, type) => {
    const res = await fetch(url, { method: "GET" });
    if (res.status === 404 || res.status === 410) return null;
    __fetcherStatus(res, "GET");
    if (type === "stream")
      return res.body ?? new ReadableStream({ start(c) { c.close(); } });
    if (type === "arrayBuffer") return res.arrayBuffer();
    if (type === "json") return res.json();
    return res.text();
  };
  if (prop === "put") return async (url, body, options) => {
    const { expiration, expirationTtl } = options ?? {};
    if (expiration !== undefined || expirationTtl !== undefined) {
      const url_ = new URL(url);
      if (expiration !== undefined)
        url_.searchParams.append("expiration", expiration);
      if (expirationTtl !== undefined)
        url_.searchParams.append("expiration_ttl", expirationTtl);
      url = url_.toString();
    }
    __fetcherStatus(await fetch(url, { method: "PUT", body }), "PUT");
  };
  return async (url) => {
    __fetcherStatus(await fetch(url, { method: "DELETE" }), "DELETE");
  };
};
function makeNamespace(className) {
  const namespaceKey = __cell.namespaceKeys[className];
  if (typeof namespaceKey !== "string")
    throw new Error("no Durable Object namespace key for " + className);
  return new DurableObjectNamespace(className, namespaceKey);
}
// A Durable Object stub's interface, as workerd reflects it: a `Fetcher` with
// `fetch` and `connect`, and a `DurableObject` level above it with no member of
// its own, whose instances carry `name` and `id` as own, enumerable data
// properties (#251). A method reads its stub's routing through a private slot
// and refuses any other receiver with the interface's own message, so a
// detached `fetch` is not a capability.
let __stubRoutes;
const __stubRoute = (receiver) => {
  const route = __weakGet(__stubRoutes, receiver);
  if (route === undefined) throw __illegalInvocation();
  return route;
};
// workerd's `Fetcher.connect(address)` opens a TCP socket the cell reads and
// writes, and its argument converts as workerd's `AnySocketAddress` union
// (`api/sockets.c++` `connectImpl`) before any transport is involved: an
// object is the `SocketAddress` dictionary (a required `uint16` port, an
// optional hostname), every primitive is a `host:port` string the standard
// URL parser splits, so IPv6 works, and the address must then be a valid host.
// Cello has no such transport, so only a fully converted address reaches the
// refusal below instead of routing a cell RPC that a class with a method
// named `connect` would answer by accident (#251).
const __addressError = (message) => new TypeError(message);
const __addressNotParsed = () =>
  __addressError("Specified address could not be parsed.");
const __addressMissingHostname = () =>
  __addressError("Specified address is missing hostname.");
const __addressMissingPort = () =>
  __addressError("Specified address is missing port.");
const __addressInvalid = () =>
  __addressError(
    "Specified address is empty string, contains unsupported characters or " +
      "is too long.");
// workerd's isValidHost: 1 to 255 octets of ASCII letters, digits and the
// punctuation a hostname or an IPv6 literal may carry. Only ASCII can pass,
// so a code unit above 127 is refused without computing a byte length.
const __validHost = (host) => {
  if (host.length === 0) return false;
  for (let i = 0; i < host.length; i++) {
    const c = host.charCodeAt(i);
    if ((c >= 97 && c <= 122) || (c >= 65 && c <= 90) || (c >= 48 && c <= 57) ||
        c === 45 || c === 46 || c === 95 || c === 91 || c === 93 || c === 58)
      continue;
    return false;
  }
  return host.length <= 255;
};
// The captured constructor: a guest that replaces `globalThis.URL` must not
// choose how an address is read.
const __primURL = URL;
const __socketAddress = (address) => {
  // The union dispatches on the value's type, as JSG's does: `null`,
  // `undefined` and every object (an array, a function, a Date) are the
  // dictionary, and a primitive is the string. `undefined` is here only for
  // an explicit argument; a missing one is the caller's WebIDL refusal.
  if (address === undefined || address === null)
    throw __addressError(
      "Cannot initialize SocketAddress with required members from an " +
        "undefined or null value.");
  if (typeof address === "object" || typeof address === "function") {
    // One read per member, in workerd's order, so a getter runs once.
    const rawHost = address.hostname;
    const hostname = rawHost === undefined ? "" : __jsString(rawHost);
    const raw = address.port;
    if (typeof raw === "bigint")
      throw new TypeError("Cannot convert a BigInt value to a number");
    const number = Number(raw);
    if (!Number.isFinite(number))
      throw __addressError(
        "The value cannot be converted because it is not an integer.");
    const port = Math.trunc(number);
    if (port < 0)
      throw __addressError(
        "The value cannot be converted because it is negative and this API " +
          "expects a positive number.");
    if (port > 65535)
      throw __addressError(
        "Value out of range. Must be less than or equal to 65535.");
    const converted = hostname + ":" + port;
    if (!__validHost(converted)) throw __addressInvalid();
    return converted;
  }
  const text = __jsString(address);
  let url;
  try {
    url = new __primURL("fake://" + text);
  } catch {
    throw __addressNotParsed();
  }
  if (url.hostname === "") throw __addressMissingHostname();
  if (url.port === "") throw __addressMissingPort();
  if (!__validHost(text)) throw __addressInvalid();
  return text;
};
// workerd's `SocketOptions` conversion: a primitive is the WebIDL refusal and
// `null` or an object is the dictionary, whose unknown members are ignored.
// Members are read and converted in workerd's order (`secureTransport`,
// `allowHalfOpen`, `highWaterMark`) before the transport checks
// `secureTransport`'s three names (#251).
const __socketOptions = (options) => {
  if (options === undefined) return;
  if (options === null)
    throw new TypeError(
      "Cannot initialize SocketOptions with required members from an " +
        "undefined or null value.");
  if (typeof options !== "object" && typeof options !== "function")
    throw new TypeError(
      "Failed to execute 'connect' on 'Fetcher': parameter 2 is not of " +
        "type 'SocketOptions'.");
  const secure = options.secureTransport;
  const name = secure === undefined ? undefined : __jsString(secure);
  void options.allowHalfOpen;
  const highWaterMark = options.highWaterMark;
  if (highWaterMark !== undefined) {
    // A `uint64_t`: a BigInt must fit losslessly, and any negative number,
    // a fraction above -1 included, is refused before truncation.
    if (typeof highWaterMark === "bigint") {
      if (highWaterMark < 0n || highWaterMark >= 2n ** 64n)
        throw new TypeError(
          "The value cannot be converted because it is either negative and " +
            "this API expects a positive bigint, or the value would be " +
            "truncated.");
    } else {
      const number = Number(highWaterMark);
      if (!Number.isFinite(number))
        throw new TypeError(
          "The value cannot be converted because it is not an integer.");
      if (number < 0)
        throw new TypeError(
          "The value cannot be converted because it is negative and this " +
            "API expects a positive bigint.");
      if (number >= 2 ** 64)
        throw new TypeError(
          "Value out of range. Must be less than or equal to " +
            "18446744073709551615.");
    }
  }
  if (name !== undefined && name !== "off" && name !== "starttls" &&
      name !== "on")
    throw new TypeError(
      "Unsupported value in secureTransport socket option: " + name);
};
