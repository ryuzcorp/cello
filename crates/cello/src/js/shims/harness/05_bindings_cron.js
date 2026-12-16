class Fetcher {
  static {
    // The captured constructor and primitives: a guest that pollutes
    // `WeakMap.prototype` must not see or steer the stub registry.
    __stubRoutes = new __primWeakMap();
  }
  fetch() {
    return __stubRoute(this).fetch(arguments[0], arguments[1]);
  }
  connect() {
    // The receiver check comes first, as a native method's does: a detached
    // `connect` is not a capability either.
    __stubRoute(this);
    // WebIDL refuses a missing argument before the union converts, and an
    // explicit `undefined` is the dictionary's required-members refusal.
    if (arguments.length === 0)
      throw new TypeError(
        "Failed to execute 'connect' on 'Fetcher': parameter 1 is not of " +
          "type 'SocketAddress or string'.");
    __socketAddress(arguments[0]);
    __socketOptions(arguments[1]);
    throw new Error(
      "connect() is not implemented in cello: a Durable Object stub has no " +
        "TCP transport");
  }
}
__webidlTag(Fetcher, "Fetcher");
__webidlPrototype(Fetcher);
class DurableObject extends Fetcher {}
__webidlTag(DurableObject, "DurableObject");
// A named class: SDKs sniff bindings by constructor name (workers-rs
// EnvBinding requires `constructor.name === "DurableObjectNamespace"`).
class DurableObjectNamespace {
  #className;
  #namespaceKey;
  constructor(className, namespaceKey) {
    this.#className = className;
    this.#namespaceKey = namespaceKey;
  }
  idFromName(name) {
    name = String(name);
    return new DurableObjectId(
      this.#className, __do_id(this.#namespaceKey, "name", name), name,
    );
  }
  idFromString(value) {
    return new DurableObjectId(
      this.#className, __do_id(this.#namespaceKey, "validate", String(value)),
    );
  }
  newUniqueId(options = {}) {
    const jurisdiction = options == null ? undefined : options.jurisdiction;
    if (jurisdiction != null)
      throw new Error("Jurisdiction restrictions are not implemented");
    return new DurableObjectId(
      this.#className, __do_id(this.#namespaceKey, "unique", ""),
    );
  }
  // workerd answers a fresh `[object DurableObjectNamespace]` object on every
  // call -- never the handle, never the binding -- scoped to the requested
  // jurisdiction over the same instance store, so an id minted either side
  // reads from the other. With no jurisdiction the scope is the namespace's
  // own. A named jurisdiction stays refused, as workerd refuses it locally.
  jurisdiction(value) {
    if (value == null)
      return new DurableObjectNamespace(this.#className, this.#namespaceKey);
    throw new Error("Jurisdiction restrictions are not implemented");
  }
  getByName(name, options) {
    return this.get(this.idFromName(name), options);
  }
  get(id, options = undefined) {
    const className = this.#className;
    if (!(id instanceof DurableObjectId) || __idClassName(id) !== className)
      throw new TypeError("Durable Object ID is not valid for this namespace");
    if (
      options !== undefined && options !== null &&
      typeof options !== "object" && typeof options !== "function"
    ) {
      throw new TypeError(
        "Failed to execute 'get' on 'DurableObjectNamespace': parameter 2 " +
          "is not of type 'GetDurableObjectOptions'.");
    }
    if (options !== undefined && options !== null) {
      const hint = options.locationHint;
      if (
        hint !== undefined && hint !== null &&
        `${hint}` === "offpeak" && !__cell.compat.offpeakLocationHint
      ) {
        throw new TypeError(
          'get called with an unsupported locationHint: "offpeak"');
      }
    }
    const scope = __idScope(id);
    // Emulate production: the actor recovers its name only when it is
    // <= 1024 UTF-8 bytes; longer names are dropped so ctx.id.name is
    // undefined. The full name still seeds the routing hash, so
    // dispatch is unchanged. Short names skip the byte count (< 256
    // chars is always <= 1020 bytes) to keep the hot path alloc-free.
    const nm = id.name;
    const dispatchName = nm === undefined ? undefined
      : nm.length < 256 || new TextEncoder().encode(nm).length <= 1024
        ? nm : undefined;
    if (dispatchName !== undefined) __cell.idNames[scope] = dispatchName;
    // Fetch and native RPC use the same host routing/activation seam.
    // Never expose `.then`: a DO stub is not itself a promise. `name` and `id`
    // are own, enumerable and read-only, as workerd's fields are (#251).
    const target = new DurableObject();
    __primDefineProp(target, "name", {
      value: dispatchName, enumerable: true, configurable: true, writable: false,
    });
    __primDefineProp(target, "id", {
      value: id, enumerable: true, configurable: true, writable: false,
    });
    const abortMarker = "__CELLO_ACTOR_ABORT__:";
    const processExitMarker = "__CELLO_PROCESS_EXIT__:";
    // The details of the abort a call observed, so every later call on this
    // handle replays the same class and message. The replay carries no
    // `remote` marker, and an RPC failure never does either -- that is what
    // workerd reports for both (#271 P2, P3).
    let brokenFailure = null;
    const invoke = async (operation) => {
      if (brokenFailure !== null) throw __cellHandlerReplay(brokenFailure);
      // Whose section this call belongs to: stub completions wait like the
      // enclosing body's timers while a deeper section is open, resolve or
      // reject -- workerd holds the failure until the section drains too
      // (#268).
      const hold = __captureNestedHold();
      try {
        const result = await operation();
        if (hold !== undefined) await __holdNestedSections(hold);
        return result;
      } catch (error) {
        if (hold !== undefined) await __holdNestedSections(hold);
        const routingError = __durableObjectRoutingError(error);
        if (routingError !== null) throw routingError;
        const message = String(error && error.message || error);
        const marker = [abortMarker, processExitMarker]
          .find((candidate) => message.includes(candidate));
        if (!marker) throw error;
        brokenFailure = {
          kind: "primitive",
          name: "Error",
          message: message.slice(message.indexOf(marker) + marker.length),
        };
        throw __cellHandlerReplay(brokenFailure);
      }
    };
    const doFetch = async (input, init) => {
        const { req, take } = __fetchRequest(input, init);
        take();
        const redirectState = req.redirect === "follow" ? __serviceRedirectState(req) : null;
        const fetchOnce = async (request) => {
          const signal = __requestState(request).signalForSubrequests;
          if (signal?.aborted) throw signal.reason;
          // A body already backed by a host stream is adopted into this
          // request's owned set -- the same seam `__subrequestBody` gives an
          // outbound fetch -- so a proxied upload to a cell on this node costs
          // a chunk rather than the whole body (#156), and a fetched
          // Response's body forwards instead of failing the ownership check.
          // A plain JavaScript stream uploads through `__streamingUpload`,
          // with backpressure from the receiver, instead of buffering without
          // a cap. A null body forwards as absent, not as an empty typed
          // array: the cell's revived request must also report `body === null`
          // (#142). A held body crosses as its bytes, as before.
          const adopted = await __subrequestBody(request, request.body === null);
          const body_ = adopted.body;
          const bodyStreamId = adopted.streamId;
          // Forward the request's headers to the cell as JSON. When they were
          // never materialized -- a Worker that only routes to a cell reads
          // none -- pass the raw header string straight through, so the whole
          // dispatch never builds a Headers object on either side.
          //
          // Both branches now carry the same shape. The raw string is the
          // wire list the host handed in, so the materialized branch must send
          // the header list too, not the iterator; see the note on the
          // outbound `fetch`. Reading `.headers` on a forwarded request used
          let headersJson = __requestState(request).headersJson !== undefined
            ? __requestState(request).headersJson
            : JSON.stringify(__cello.$$headerList(request.headers));
          // The host frames the cell-bound request itself, as workerd's does:
          // a stream that advertises its length travels with that
          // Content-Length, a held byte body with its byte length, and any
          // other stream uploads chunked. Only a framing the worker never set
          // is added, so an explicit worker header keeps whatever the forward
          // already carried.
          const frameCellBody = () => {
            const list = JSON.parse(headersJson);
            const has = (name) => list.some(([candidate]) => String(candidate).toLowerCase() === name);
            if (adopted.streamId !== undefined) {
              if (adopted.expectedLength !== undefined) {
                if (!has("content-length"))
                  list.push(["content-length", String(adopted.expectedLength)]);
              } else if (!has("content-length") && !has("transfer-encoding")) {
                list.push(["transfer-encoding", "chunked"]);
              }
            } else if (adopted.body !== undefined && !has("content-length")) {
              list.push(["content-length", String(adopted.body.byteLength)]);
            } else {
              return;
            }
            headersJson = JSON.stringify(list);
          };
          frameCellBody();
          let r;
          try {
            const rawDo = await invoke(() => {
              if (!signal) return __do_call(
                scope, dispatchName ?? null, request.url, request.method, body_,
                headersJson, bodyStreamId,
              );
              return __awaitCancellableDoCall(
                __do_call_cancellable(
                  scope, dispatchName ?? null, request.url, request.method, body_,
                  headersJson, bodyStreamId,
                ),
                signal,
              );
            });
            r = typeof rawDo === "string" ? JSON.parse(rawDo) : rawDo;
          } catch (error) {
            // A cell call that fails before taking the stream leaves the pump
            // parked on a write nobody reads: release the producer and entry.
            if (adopted.cancelUpload !== undefined) await adopted.cancelUpload();
            throw error;
          }
          // The host answers a handler exception with a marked body instead of
          // a failed transport, so the caller rejects with the handler's own
          // error (name and message) rather than a host-formatted string.
          if (r.__celloCellError !== undefined) {
            const failure = __cellHandlerThrow(r.__celloCellError);
            // An aborted object is not one that merely failed an event: workerd
            // keeps this handle broken and answers every later call with the
            // same class and message (but no `remote` marker), while a handler
            // exception leaves the next call working.
            if (r.__celloCellError.aborted === true)
              brokenFailure = r.__celloCellError;
            throw failure;
          }
          const body = __hostReplyBody(r.status, r, request.method);
          // An upgrade the cell answered with. The pair straddles two isolates,
          // so the client end cannot be the peer object itself -- it is a new
          // socket the host joins to the cell's on `accept()`. A caller that
          // returns this response instead of accepting keeps the direct route
          // `__wsTarget` already describes, and binds nothing.
          const response = new Response(body, {
            status: r.status,
            headers: r.headers,
            __wsTarget: r.wsTarget,
            webSocket: r.status === 101 && r.wsTarget
              ? new WebSocket(undefined, [], r.wsTarget)
              : undefined,
          });
          __cello.$$setResponseUrl(response, request.url);
          return response;
        };
        const response = await fetchOnce(req);
        if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) return response;
        return await __followServiceRedirect(response, req, redirectState,
          (url, nextInit) => fetchOnce(new Request(url, nextInit)));
    };
    const stub = new Proxy(target, { get: (_target, prop) => {
      if (prop === "then") return undefined;
      if (Reflect.has(_target, prop)) return Reflect.get(_target, prop);
      if (typeof prop !== "string") return undefined;
      // `JSON.stringify` asks for `toJSON` on anything it serializes, and a
      // stub answers it with the object it is (workerd's own interceptor gets
      // a serialization of `name`/`id` the same way); answering with an RPC
      // function would serialize the stub as `{}` (#251).
      if (prop === "toJSON") return undefined;
      if (__cell.compat.fetcherGetPutDelete &&
          (prop === "get" || prop === "put" || prop === "delete"))
        return __fetcherHelper(doFetch, prop);
      // Every cell RPC goes out through the host, whichever node owns the
      // target. Same-process dispatch re-enters this isolate, where the
      // abort and exit markers revive. Arguments lift with host ids where
      // a cell owns them; anything else keeps a same-isolate marker and
      // fails on use across isolates, as before.
      return (...args) => {
        const token = __rpcNewCancelToken();
        const raw = invoke(async () => {
        const reply = await __rpc_call(
          scope, dispatchName ?? null, prop, __rpcOut(args, "host"),
          token || undefined,
        );
        // The callee answers a handler failure as marked bytes instead of a
        // result, the same JSON the fetch path sends. It rebuilds to the
        // value the handler threw with no `remote` marker, and an abort
        // breaks this handle for later calls, exactly as workerd reports
        // both (#271 P2).
        const failure = __rpcFailure(reply);
        if (failure !== undefined) {
          if (failure.aborted === true) brokenFailure = failure;
          throw __cellHandlerReplay(failure);
        }
        return __rpcDes(reply);
      });
        return __decorateRpcCall(
          raw, token ? () => __op_cancel(token) : null);
      };
    }});
    const routes = { fetch: doFetch };
    __weakSet(__stubRoutes, target, routes);
    __weakSet(__stubRoutes, stub, routes);
    __do_brand_stub(stub, __idClassName(id), id.toString(), dispatchName ?? null);
    return stub;
  }
}
__webidlTag(DurableObjectNamespace, "DurableObjectNamespace");
// One set of six functions, shared by a real namespace and a loopback handle
// whose own level sits directly above this one -- which is what makes
// workerd's `namespace.get === exports.Name.get` true and lets either
// receiver call either method (#259). Each wrapper resolves the receiver to
// the namespace behind it, refusing anything else with the interface's own
// message before the class's own method -- and its private slots -- is
// reached. `idFromName` first, the class body's definition order, which the
// reflection a Worker reads keeps.
for (const name of ["idFromName", "idFromString", "newUniqueId",
  "jurisdiction", "getByName", "get"]) {
  const impl = DurableObjectNamespace.prototype[name];
  const wrapper = { [name]: function () {
    const namespace = __loopbackNamespace(this);
    const result = __primReflectApply(impl, namespace, arguments);
    // A method answering its own receiver (none does today; `jurisdiction()`
    // used to) hands a loopback handle's caller the handle back rather than
    // the namespace behind it.
    return result === namespace ? this : result;
  } }[name];
  Object.defineProperty(DurableObjectNamespace.prototype, name, {
    value: wrapper, enumerable: true, configurable: true, writable: true,
  });
}
const __attachResponseRequestCancellation = (
  response,
  requestController,
  wrapBody,
) => {
  if (!(response instanceof Response) ||
      __responseState(response).bytes !== null ||
      response.body === null) {
    return;
  }
  // The bookkeeping lives in the response's private state: an own field is
  // guest-visible, and `body` is a prototype accessor now (#206).
  const state = __responseState(response);
  let requestControllers = state.requestControllers;
  if (requestControllers === undefined) {
    requestControllers = state.requestControllers = [requestController];
  } else {
    requestControllers.push(requestController);
  }
  if (!wrapBody || state.cancellationWrapped === true) return;
  const reader = state.body.getReader();
  state.body = new ReadableStream({
    async pull(controller) {
      const result = await reader.read();
      if (result.done) controller.close();
      else controller.enqueue(result.value);
    },
    async cancel() {
      const reason = new Error("The client has disconnected");
      for (const controller of requestControllers) {
        if (!controller.signal.aborted) controller.abort(reason);
      }
      try {
        await reader.cancel(reason);
      } catch {}
    },
  }, { highWaterMark: 0 });
  state.cancellationWrapped = true;
};
// called on the owner node by the /__do/<scope> endpoint: run one object.
// Returns the Response; Rust's read_response unwraps it (don't double-wrap).
// A top-level (non-actor) request whose signal can be aborted by id, so a
// disconnected HTTP or service-binding caller reaches the target's
// `request.signal`.
// A large body, or a body of unknown length, arrives as a stream id and
// not as bytes. The handler then pulls the body off the socket as it
// reads, so the whole body is never resident. `request.body` is a stream
// in both cases.
__cello.__makeIncomingRequest = (
  url, method, body, headersJson, streamId,
) => __makeRequest(
  url, method,
  streamId === undefined ? body : new CelloHttpBodyStream(streamId),
  headersJson, undefined, true);
const __dispatchTo = __cello.__dispatchTo = async (
  scope, url, method, body, headersJson, requestId = null, bodyStreamId = null,
  operatorIngress = false,
) => {
  // A routed body that must not be collected crosses as a host stream id; the
  // handler here reads it in parts. A held body arrives as its bytes.
  if (bodyStreamId !== null) body = new CelloHttpBodyStream(bodyStreamId);
  // Request already allocates a default controller for an absent signal.
  // Retain that same allocation so a streamed response can report reader
  // cancellation after the handler has returned.
  const requestController = new AbortController();
  if (requestId !== null)
    __incomingRequestSignals.set(
      String(requestId), requestController.signal);
  const actorEvent = __beginActorEvent(scope);
  // A stub received by this invocation dies with it: the response reader
  // ends the context once the body no longer needs it. A non-Response
  // answer has no body, and a throw has no answer: end those here.
  const ctxId = __ctxNext();
  try {
    const dispatch = (async () => {
      const inst = await _readyInstance(scope);
      return await __ctxRun(ctxId, () => inst.fetch(
        __makeRequest(
          url,
          method,
          body,
          headersJson,
          requestController.signal,
          true,
          operatorIngress,
        )));
    })();
    // The caller's abandonment reaches the target through
    // __do_call_cancel/__abortIncomingRequest, which aborts the fresh incoming
    // signal made above; the host dispatcher passes no caller signal here.
    const response = await dispatch;
    // #267: an event is not finished when its handler answers. The answer
    // waits for the critical sections this event opened, so a block that
    // fails after the handler returned fails the event instead of leaving a
    // caller with a response the object no longer stands behind.
    await __awaitActorSections(actorEvent);
    // Not wrapped: the host holds this response and gates it, and the caller
    // that would cancel the body reaches it through the routed channel's own
    // controller rather than this one.
    __attachResponseRequestCancellation(response, requestController, false);
    if (response instanceof Response && response.status === 101 &&
        response.webSocket)
      __wsState(response.webSocket).released = true;
    if (response instanceof Response && response.status === 101 &&
        response.webSocket && !__wsState(response.webSocket).target) {
      const responseSocketState = __wsState(response.webSocket);
      const socket = responseSocketState.peer;
      const target = { id: responseSocketState.id, scope };
      responseSocketState.target = target;
      if (socket) {
        const socketState = __wsState(socket);
        socketState.target = target;
        __ws_policy(socketState.id, socketState.allowHalfOpen);
        if (!socketState.hibernatable)
          __ws_accept_regular(socketState.id, scope);
        // The response's 101 handoff registers this id with the host, which
        // owns its close notification from here; do not also release the
        // local pair pin when the worker end finishes its close.
        socketState.pinScope = "";
        __sockets.set(socketState.id, socket);
        __wsHooks.flushPending(socket);
      }
    }
    if (response instanceof Response) __fetchCtxs.set(response, ctxId);
    else __ctxEnd(ctxId);
    return response;
  } catch (error) {
    __ctxEnd(ctxId);
    throw error;
  } finally {
    if (requestId !== null)
      __incomingRequestSignals.delete(String(requestId));
    __endActorEvent(actorEvent);
  }
};
// What a Worker stub may invoke on a runtime-supplied cell, by class.
// Resolving any method name here used to expose operator-only and
// internal methods (__d1Migrate, __kvSweep, ...) to every stub holder,
// so runtime classes answer an allowlist while user classes keep open
// dispatch. The methods below are exactly the ones the binding clients
// call; `fetch` travels the doFetch path, not this one, and is
// unaffected.
// - D1: the database's private query/batch and `exec`. Export and migrate are
//   operator-only and enter over `fetch` with the operator-ingress marker.
// - KV: `get`/`getWithMetadata` (single and bulk) over `__kvGet`, `put`
//   over `__kvPut`, `delete` over `__kvDelete`, and `list`
//   (cursors included) over `__kvList`. `__kvSweep` runs inside the
//   cell's own alarm and `__kvMetrics` inside the marker-gated fetch
//   `info` branch.
// - Queue: `send`/`sendBatch` over `__queueSend` and `metrics()` over
//   `__queueMetrics`. The cell's own DLQ forward rides the
//   `__queue_dlq_forward` host op, so `__queueDlqAcceptBatch` resolves
//   without this allowlist and needs no entry; `_purge`, `_peek`,
//   `_setPaused`, and `_redrive` are operator-only over marker-gated
//   `fetch`, and delivery hands off over the `__queue_dispatch` host op.
// Any other method on these classes refuses as if it did not exist.
const __D1_RPC_METHODS = new Set(["__d1Query", "__d1Batch", "__d1Exec"]);
const __KV_RPC_METHODS = new Set(["__kvGet", "__kvPut", "__kvDelete", "__kvList"]);
const __QUEUE_RPC_METHODS = new Set(["__queueSend", "__queueMetrics"]);
const __WORKFLOW_RPC_METHODS = new Set([
  "__wfCreate",
  "__wfStatus",
  "__wfDelete",
  "__wfPause",
  "__wfResume",
  "__wfRestart",
  "__wfTerminate",
  "__wfSendEvent",
]);
const __NO_RPC_METHODS = new Set();
const __rpcMethodAllowlist = (className) => {
  switch (className) {
    case "__D1Database": return __D1_RPC_METHODS;
    case "__KvNamespace": return __KV_RPC_METHODS;
    case "__Queue": return __QUEUE_RPC_METHODS;
    case ".cron": return __NO_RPC_METHODS;
    default:
      if (className.startsWith("__Workflow.")) return __WORKFLOW_RPC_METHODS;
      return null;
  }
};
const __rpcResolveInstance = async (scope) => {
  const inst = await _readyInstance(scope);
  if (!inst.__celloState._rpcOk)
    throw new TypeError(
      "The receiving Durable Object does not support RPC, because " +
      "its class was not declared with `extends DurableObject`. In " +
      "order to enable RPC, make sure your class extends the " +
      "special class `DurableObject`, which can be imported from " +
      "the module \"cloudflare:workers\".");
  return inst;
};
const __rpcTargetMethod = async (scope, method) => {
  const inst = await __rpcResolveInstance(scope);
  const className = scope.slice(0, scope.indexOf(":"));
  const allowed = __rpcMethodAllowlist(className);
  if (allowed !== null && !allowed.has(method))
    throw new TypeError(method + " is not a function");
  const fn = inst[method];
  if (typeof fn !== "function")
    throw new TypeError(method + " is not a function");
  return [inst, fn];
};
// A call a harness host op built (today only the Queue DLQ forward):
// the same resolution without the tenant allowlist. The op is a
// harness parameter a bundle cannot name, and the host op authenticated
// its caller before the call routed, so reaching here passed the host
// gate already.
const __rpcTrustedTargetMethod = async (scope, method) => {
  // Pinned at the target as well as the caller: the sole trusted caller
  // (the Queue DLQ forward host op) targets only this method, and anything
  // else refuses here, so a future trusted caller, a header confusion, or a
  // bug cannot reach operator methods over trusted RPC.
  if (!scope.startsWith("__Queue:") || method !== "__queueDlqAcceptBatch")
    throw new TypeError(method + " is not a function");
  const inst = await __rpcResolveInstance(scope);
  const fn = inst[method];
  if (typeof fn !== "function")
    throw new TypeError(method + " is not a function");
  return [inst, fn];
};
// The byte path always lifts stub-able values into the reply, with
// host-routable ids: they revive over the stub channel in any isolate
// on this node, including this one. Callee exceptions cross in
// the error envelope on every flavor.
__cello.__dispatchRpc = async (scope, method, args, trusted) => {
  const resolve = (scope, method) =>
    trusted === true
      ? __rpcTrustedTargetMethod(scope, method)
      : __rpcTargetMethod(scope, method);
  const actorEvent = __beginActorEvent(scope);
  // A stub received by this invocation dies with it: the reply lift
  // already moved what the call returned, so ending the context only
  // disposes what the handler dropped. Every release routes to the
  // owner; a quiet-but-open handle never dies on a timer. A received
  // stream with a live reader is spared instead: the reader holds the
  // stream past its invocation.
  const ctxId = __ctxNext();
  try {
    try {
      // A string is the legacy JSON flavor; bytes are V8 structured clone.
      // Answer in kind.
      if (typeof args === "string") {
        const answer = await __ctxRun(ctxId, async () => {
          const [inst, fn] = await resolve(scope, method);
          const result = await fn.apply(inst, JSON.parse(args));
          return JSON.stringify(result) ?? "null";
        });
        await __awaitActorSections(actorEvent);
        return answer;
      }
      const answer = await __ctxRun(ctxId, () => (async () => {
        const decoded = __rpcDesArgs(args);
        try {
          return await __rpcRun(async () => {
            // A broken actor (JS-flavored ctx.abort) rejects every
            // later call with the reason. One gated field read.
            if (__brokenActors.size !== 0) {
              const broken = __brokenActors.get(scope);
              if (broken !== undefined) throw broken;
            }
            const [inst, fn] = await resolve(scope, method);
            return fn.apply(inst, decoded.args);
          }, "host");
        } finally {
          __disposeReceived(decoded.received);
        }
      })());
      await __awaitActorSections(actorEvent);
      return answer;
    } finally {
      __ctxEnd(ctxId);
    }
  } finally {
    __endActorEvent(actorEvent);
  }
};
// The owner half of one cross-isolate stub op: the `__stubOp` dispatch
// body as a drive. Looks the host id up, gates on the minting cell the
// way `__stubOp` does (the drive already joined the input gate), and runs
// the walk in the entry's context. Answers envelope bytes, never throws:
// errors cross in the 0x00 tag, so the caller decodes them like any RPC
// reply.
__cello.__dispatchStubOp = async (scope, hostId, path, args) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const local = __hostStubs.get(hostId);
    const entry = local === undefined ? undefined : __stubEntries.get(local);
    // The cell that minted this stub left residency, or the caller raced
    // a release: fail here rather than calling into a foreign instance.
    if (entry === undefined || entry.released)
      return __rpcErrOut(__releasedStubError());
    if (__abortedCtxs.size !== 0) {
      const aborted = __abortedCtxs.get(entry.ctx);
      if (aborted !== undefined)
        return __rpcErrOut(__postAbortError(aborted));
    }
    // Nested revives (an op whose target calls out and drops the result)
    // land in the drive's context; the reply lift moves what the op
    // returned, so ending the op disposes the host-backed rest. Without
    // this a dropped nested handle lingers for the entry's lifetime.
    // Every drive runs under a fresh per-drive rescue (like the
    // same-isolate drive), so concurrent drives never dispose each
    // other's handles -- sharing a still-live entry context would let
    // the first drive to end dispose revives a sibling registered
    // after its snapshot. Abort tracking below still keys on the
    // entry's own context, exactly as before.
    const rescue = __nextCtxId++;
    __ctxLive.set(rescue, 1);
    const runCtx = rescue;
    const run = async () => {
      const cell = entry.scope;
      if (cell !== undefined) {
        const block = __cellBlocks.get(cell);
        if (block !== undefined && (entry.section === null ||
            entry.section !== block.holder))
          await __gate_wait(cell);
      }
      const reply = await __ctxRun(runCtx,
        () => __rpcRun(async () => {
          const decoded = args === null ? null : __rpcDesArgs(args);
          try {
            if (__brokenActors.size !== 0) {
              const broken = __brokenActors.get(scope);
              if (broken !== undefined) throw broken;
            }
            return await __rpcWalk(entry.target, path,
              decoded === null ? null : decoded.args, false);
          } finally {
            if (decoded !== null) __disposeReceived(decoded.received);
          }
        }, "host"));
      if (__abortedCtxs.size !== 0) {
        const aborted = __abortedCtxs.get(entry.ctx);
        if (aborted !== undefined)
          return __rpcErrOut(aborted instanceof __ActorAbort
            ? aborted.reason : aborted);
      }
      await __awaitActorSections(actorEvent);
      return reply;
    };
    // Race the op against its hosting context's abort, as `__stubOp`
    // does: a hung callee never settles, so the settlement check above
    // cannot reach it. A late settlement lands on an already-settled
    // promise (no-op). Abort reasons and gate failures envelope like
    // any other error, so the caller decodes them like any RPC reply.
    try {
      if (entry.ctx === undefined) return await run();
      try {
        return await new Promise((resolve, reject) => {
          const untrack = __opTrack(entry.ctx, reject);
          run().then(
            (value) => { untrack(); resolve(value); },
            (error) => { untrack(); reject(error); });
        });
      } catch (error) {
        return __rpcErrOut(error);
      }
    } finally {
      __ctxEnd(rescue);
    }
  } finally {
    __endActorEvent(actorEvent);
  }
};
// The owner half of a cross-isolate stub release: forget the host id and
// dispose the local entry. A disposer entry is deleted without running its
// target -- the caller already invoked it remotely -- mirroring the local
// disposer path, which deletes the entry and calls the target directly.
__cello.__disposeHostStub = async (scope, hostId) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const local = __hostStubs.get(hostId);
    if (local === undefined) return;
    __hostStubs.delete(hostId);
    const exported = __hostStubLocals.get(local);
    if (exported !== undefined) {
      exported.delete(hostId);
      if (exported.size === 0) __hostStubLocals.delete(local);
    }
    const entry = __stubEntries.get(local);
    if (entry === undefined || entry.released) return;
    if (entry.hostKind === "disposer") {
      if (--entry.refs <= 0) __stubEntries.delete(entry.id);
      return;
    }
    __disposeStub({ entry, disposed: false, ctx: undefined });
  } finally {
    __endActorEvent(actorEvent);
  }
};
// Test-only observability for cross-isolate stub lifetime: counts of owner
// entries, host mappings, live caller handles, sender pumps, and live
// invocation contexts held by THIS isolate. Counts only -- ids never
// surface. The global exists only
// on nodes booted with CELLO_TEST_STUB_STATS=1 (the conformance suites);
// production isolates never define it, so tenant code cannot probe
// neighbor-invocation liveness on a shared heap. The fixture tolerates
// its absence and reports { unavailable: true }.
__cello.__stubStats = () => {
  let ctxHandles = 0;
  for (const set of __ctxStubs.values()) ctxHandles += set.size;
  let ctxUploads = 0;
  for (const set of __ctxUploads.values()) ctxUploads += set.size;
  return {
    ownerEntries: __stubEntries.size,
    hostIds: __hostStubs.size,
    hostLocalEntries: __hostStubLocals.size,
    ctxHandles,
    ctxUploads,
    abortedCtxs: __abortedCtxs.size,
    liveCtxs: __ctxLive.size,
  };
};
if (__test_stub_stats_enabled())
  globalThis.__celloStubStatsForTestOnly = __cello.__stubStats;
// Test-only: a stream's private state, so a conformance fixture can drive an
// internal invariant that tenant code can no longer reach (a tee branch's
// controller closed underneath the tee, #170). Defined only on nodes booted
// with CELLO_TEST_WAIT=1, like the other test-only globals; production
// isolates never define it.
if (__test_wait_enabled())
  globalThis.__celloStreamStateForTestOnly = (stream) =>
    __cello.$$readableState(stream);
// Test-only: the host id a socket allocated. The allocator's unguessability
// is a security property a conformance fixture must still observe now that
// the id lives in the private slot (#206). Defined only with
// CELLO_TEST_WAIT=1; production isolates never define it.
if (__test_wait_enabled())
  globalThis.__celloSocketIdForTestOnly = (socket) => __wsState(socket).id;
// Test-only: a socket for a forged numeric id, so ownership probes still
// reach the host ops after the public constructor refuses numeric URLs.
if (__test_wait_enabled())
  globalThis.__celloSocketForIdForTestOnly = (id) =>
    new WebSocket(Number(id), [], null, __wsInternalToken);
// Test-only: how many sockets still hold an unaccepted backlog. Bounds that
// only the harness knows (the retained-close count) are observed this way.
if (__test_wait_enabled())
  globalThis.__celloWsRegistryForTestOnly = () =>
    JSON.parse(__test_ws_registry_counts());
if (__test_wait_enabled())
  globalThis.__celloUnacceptedCountForTestOnly = () => {
    let count = 0;
    for (const ws of __sockets.values()) {
      if (__wsState(ws).beforeAccept) count += 1;
    }
    return count;
  };
// Test-only retained waits: `makeWait` holds one native unrefed wait
// across native-event retirements (standing in for a container exec
// wait, which needs an engine the test environment has not got), and
// `fire` resolves it. Defined only on nodes booted with
// CELLO_TEST_WAIT=1 (the cross-event wait conformance suite).
if (__test_wait_enabled())
  globalThis.__celloTestWaitForTestOnly = {
    makeWait(id) {
      return { promise: __retainedWait(() => __testwait_await(id)), id };
    },
    fire(id, value) { __testwait_fire(id, value); },
  };
// Test-only fake container exec driver: the test environment has no
// container engine, so suites attach a scope and drive the real
// `Container.prototype.exec` (validation, the already-aborted refusal,
// param building, and the process abort wiring) against the fake exec
// table beneath the ops. Defined only on nodes booted with
// CELLO_TEST_WAIT=1 (the exec-signal conformance suite).
if (__test_wait_enabled())
  globalThis.__celloTestExecForTestOnly = {
    attach(scope) { __testexec_attach(scope); },
    exec(scope, cmd, options) {
      // The real exec on a scope-only Container: the receiver inherits
      // the prototype (so `this.running` resolves) and carries only
      // `_scope`, which is all `running` and the ops read.
      const self = Object.create(Container.prototype);
      self._scope = scope;
      return self.exec(cmd, options);
    },
    ids(scope) { return JSON.parse(__testexec_ids(scope)); },
    exit(id, code) { __testexec_exit(id, code); },
    kills(id) { return JSON.parse(__testexec_kills(id)); },
    killsCompleted(id) { return JSON.parse(__testexec_kills_completed(id)); },
    closes(id) { return JSON.parse(__testexec_closes(id)); },
    closesCompleted(id) { return JSON.parse(__testexec_closes_completed(id)); },
    signal(scope, signo) {
      // The real signal on a scope-only Container, like exec above.
      const self = Object.create(Container.prototype);
      self._scope = scope;
      return self.signal(signo);
    },
    signals(scope) { return JSON.parse(__testexec_signals(scope)); },
    signalsCompleted(scope) { return JSON.parse(__testexec_signals_completed(scope)); },
    params(id) { return JSON.parse(__testexec_params(id)); },
  };
// Test-only in-memory exec processes: `spawn` mints a real process-table
// entry, `emit`/`eof` feed its pipes, and `stream` is the production
// exec output stream, so a test drives the real cross-event read path
// where no container engine exists. Defined only on nodes booted with
// CELLO_TEST_WAIT=1 (the cross-event conformance suites).
if (__test_wait_enabled())
  globalThis.__celloTestProcForTestOnly = {
    spawn() { return __testproc_spawn(); },
    emit(id, which, bytes) { __testproc_emit(id, which, bytes); },
    eof(id, which) { __testproc_eof(id, which); },
    stream(id, which) { return __execStream(id, which); },
    drop(id) { __container_exec_drop(id); },
  };
const __entrypointClass = (name) => {
  const cls = __cell.entrypoints[name];
  if (typeof cls !== "function") {
    // Workerd getExportedHandler(): distinguish a Durable Object class
    // misused as a stateless entrypoint from a name that resolves to
    // nothing. Error path only; both lookups are O(1).
    if (__cell.classes[name] !== undefined || __cell.doExports[name])
      throw new TypeError(
        `The entrypoint name ${name} refers to a Durable Object ` +
        "class, but the incoming request is trying to invoke it as " +
        "a stateless worker.");
    throw new TypeError(
      `The entrypoint name ${name} was not found in this worker. ` +
      "Ensure the worker exports an entrypoint with that name.");
  }
  return cls;
};
// End the construction event immediately: ctx.waitUntil registers into
// whichever event is current at call time, so leaving this event on the
// stack would swallow every later registration in the isolate. The drain that
// the event yields moves to the enclosing event, because a ctx.waitUntil()
// call inside a constructor is otherwise fire-and-forget: the RPC reply can
// answer and the request context can tear down before that work runs.
// __wait_until drops the drain when no event encloses this one, which is the
// isolate-startup case and matches the older behavior.
const __constructEntrypoint = (cls, props) => {
  const ctx = __beginEvent(props);
  try {
    return new cls(ctx, __cell.env);
  } finally {
    const drain = __endEvent();
    if (drain !== null) __wait_until(drain);
  }
};
// A stateless Worker invocation owns one class instance and its constructor
// context. Reusing either across invocations leaks class fields and request
// authority, while constructing more than once inside one invocation splits
// work that Cloudflare delivers to one receiver.
const __newEntrypointInstance = (name, props) =>
  __constructEntrypoint(__entrypointClass(name), props);
// `env.NAME.fetch()` where NAME is bound with `entrypoint = "..."` goes
// to that class's fetch, not the module's default export. A plain
// object export (Workerd's non-class entrypoint) dispatches its
// handler functions as fn(arg, env, ctx).
// A missing fetch reports workerd's own text, the same one the loader
// installs for a Worker with no default export, so the two paths agree.
const __noHandler = (name, method) =>
  method === "fetch" && name === "default"
    ? new Error("Handler does not export a fetch() function.")
    : new TypeError(
      `Entrypoint ${JSON.stringify(name)} has no ${method} handler`);

const __dispatchEntrypointMethod = async (name, method, arg, props) => {
  // A stub received by this invocation dies with it. A fetch answer may
  // carry a live body, so the response reader ends its context once the
  // body no longer needs it; every other method ends here, and a throw
  // ends before it propagates.
  const ctxId = __ctxNext();
  const endValue = (value) => {
    if (method === "fetch" && value instanceof Response)
      __fetchCtxs.set(value, ctxId);
    else
      __ctxEnd(ctxId);
    return value;
  };
  const handler = __cell.objectEntrypoints[name];
  if (handler !== undefined) {
    if (typeof handler[method] !== "function")
      throw __noHandler(name, method);
    const ctx = __beginEvent(props);
    try {
      return endValue(await __ctxRun(ctxId,
        () => handler[method](arg, __cell.env, ctx)));
    } catch (error) {
      __ctxEnd(ctxId);
      throw error;
    } finally {
      __endEvent();
    }
  }
  // A class entrypoint's methods get env and ctx from its constructor,
  // not as arguments.
  const inst = __newEntrypointInstance(name, props);
  if (typeof inst[method] !== "function")
    throw __noHandler(name, method);
  try {
    return endValue(await __ctxRun(ctxId, () => inst[method](arg)));
  } catch (error) {
    __ctxEnd(ctxId);
    throw error;
  }
};
// Invoke a handler inside the event frame that the host already opened. A
// Queue dispatch uses this form because its host driver must receive and keep
// driving the handler's waitUntil aggregate after the settlement is returned.
const __dispatchEntrypointMethodInCurrentEvent = async (name, method, arg) => {
  // Queue answers carry no body: a stub received by this invocation dies
  // with it, here.
  const ctxId = __ctxNext();
  try {
    const handler = __cell.objectEntrypoints[name];
    if (handler !== undefined) {
      if (typeof handler[method] !== "function")
        throw __noHandler(name, method);
      return await __ctxRun(ctxId,
        () => handler[method](arg, __cell.env, __entrypointContext()));
    }
    const inst = __newEntrypointInstance(name, undefined);
    if (typeof inst[method] !== "function")
      throw __noHandler(name, method);
    return await __ctxRun(ctxId, () => inst[method](arg));
  } finally {
    __ctxEnd(ctxId);
  }
};
const __dispatchEntrypointFetch = __cello.__dispatchEntrypointFetch =
  (name, request, propsSc = null) =>
  __dispatchEntrypointMethod(
    name, "fetch", request,
    propsSc === null || propsSc.length === 0
      ? undefined : __sc_decode(propsSc));
// The plain-object-handler entry the drive calls directly with the
// handler and its request/env/context. Establishes the invocation's
// stub context (like `__dispatchEntrypointMethod` does for named
// entrypoints) and ends it when the answer settles: a Response hands
// its context to the response reader (which ends it once the body no
// longer needs it), anything else ends here, and a throw ends before
// it propagates.
__cello.__dispatchDefaultFetch = (fetchFn, req, env, executionCtx) => {
  const ctxId = __ctxNext();
  const endValue = (value) => {
    if (value instanceof Response) __fetchCtxs.set(value, ctxId);
    else __ctxEnd(ctxId);
    return value;
  };
  let result;
  try {
    result = __ctxRun(ctxId, () => fetchFn(req, env, executionCtx));
  } catch (error) {
    __ctxEnd(ctxId);
    throw error;
  }
  if (result === null ||
      (typeof result !== "object" && typeof result !== "function") ||
      typeof result.then !== "function") {
    return endValue(result);
  }
  return result.then(
    (value) => endValue(value),
    (error) => {
      __ctxEnd(ctxId);
      throw error;
    },
  );
};
__cello.__dispatchEntrypointScheduled = (name, ctrl) =>
  __dispatchEntrypointMethod(name, "scheduled", ctrl);
// A queue batch owns mutable settlement state only while its handler runs.
// Keeping a batch alive after dispatch must not keep authority to settle its
// lease, because that lease can have expired and been handed out again.
__cello.__dispatchEntrypointQueue = async (name, incoming) => {
  let active = true;
  let ackAll = false;
  const explicitAcks = new Set();
  const retries = new Map();
  const retryBatch = { retry: false, delaySeconds: undefined };
  const checkActive = () => {
    if (!active)
      throw new Error("Queue event methods cannot be called after the handler returns.");
  };
  const retryDelay = (options) => {
    const value = options?.delaySeconds;
    if (value === undefined) return undefined;
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff)
      throw new TypeError("delaySeconds must be a 32-bit integer");
    return value;
  };
  const decode = (message) => {
    switch (message.contentType) {
      case "text": return new TextDecoder().decode(message.body);
      case "bytes": return message.body;
      case "json": return JSON.parse(new TextDecoder().decode(message.body));
      case "v8": return __sc_decode(message.body);
      default: throw new TypeError(`Unknown queue content type: ${message.contentType}`);
    }
  };
  // Workerd's QueueMessage/QueueBatch (queue.c++): the settle methods live on
  // the prototype, so Object.keys, spread, JSON.stringify and
  // structuredClone of a batch or message see only the data fields. The
  // mutable settlement state stays in the closure, keyed by private fields
  // that never appear as own properties.
  class QueueMessage {
    #id;
    constructor(message) {
      this.id = message.id;
      this.timestamp = new Date(message.timestamp);
      this.body = decode(message);
      this.attempts = message.attempts;
      this.#id = message.id;
    }
    ack() {
      checkActive();
      if (ackAll || retryBatch.retry || retries.has(this.#id)) return;
      explicitAcks.add(this.#id);
    }
    retry(options) {
      checkActive();
      if (ackAll || explicitAcks.has(this.#id)) return;
      const delaySeconds = retryDelay(options);
      if (delaySeconds !== undefined || !retries.has(this.#id))
        retries.set(this.#id, delaySeconds);
    }
  }
  const messages = incoming.messages.map((message) => new QueueMessage(message));
  const oldest = incoming.metrics.oldestMessageTimestamp;
  class QueueBatch {
    constructor() {
      this.queue = incoming.queue;
      this.messages = messages;
      this.metadata = {
        metrics: {
          backlogCount: incoming.metrics.backlogCount,
          backlogBytes: incoming.metrics.backlogBytes,
          oldestMessageTimestamp: oldest === undefined ? undefined : new Date(oldest),
        },
      };
    }
    ackAll() {
      checkActive();
      if (!retryBatch.retry) ackAll = true;
    }
    retryAll(options) {
      checkActive();
      if (ackAll) return;
      retryBatch.retry = true;
      const delaySeconds = retryDelay(options);
      if (delaySeconds !== undefined) retryBatch.delaySeconds = delaySeconds;
    }
  }
  const batch = new QueueBatch();
  let outcome = "ok";
  let errorText;
  try {
    await __dispatchEntrypointMethodInCurrentEvent(name, "queue", batch);
  } catch (error) {
    // A handler exception retries the batch but keeps explicit acks that the
    // handler made before it threw. The caller needs both facts together.
    outcome = "exception";
    try {
      errorText = String(error);
    } catch {
      errorText = "queue handler rejected";
    }
  } finally {
    active = false;
  }
  return {
    outcome,
    error: errorText,
    ackAll,
    retryBatch,
    explicitAcks: [...explicitAcks],
    retryMessages: [...retries].map(([msgId, delaySeconds]) => ({
      msgId,
      delaySeconds,
    })),
  };
};
// Workerd's simple-handler RPC rules (worker-rpc.c++): a non-class
// handler method is called as fn(arg, env, ctx), the client must send
// exactly one argument, and the handler must not declare more than
// (arg, env, ctx). The messages are Workerd's, verbatim.
const __callObjectEntrypoint = (handler, method, args, props) => {
  const fn = handler[method];
  if (typeof fn !== "function")
    throw new TypeError(
      'The RPC receiver does not implement the method "' + method +
      '".');
  if (fn.length > 3)
    throw new TypeError(
      'Cannot call handler function "' + method + '" over RPC ' +
      "because it has the wrong number of arguments. A simple " +
      "function handler can only be called over RPC if it has " +
      "exactly the arguments (arg, env, ctx), where only the first " +
      "argument comes from the client. To support multi-argument " +
      "RPC functions, use class-based syntax (extending " +
      "WorkerEntrypoint) instead.");
  if (args.length !== 1)
    throw new TypeError(
      'Attempted to call RPC function "' + method + '" with the ' +
      "wrong number of arguments. When calling a top-level handler " +
      "function that is not declared as part of a class, you must " +
      "always send exactly one argument. In order to support " +
      "variable numbers of arguments, the server must use " +
      "class-based syntax (extending WorkerEntrypoint) instead.");
  return fn.call(handler, args[0], __cell.env, __entrypointContext(props));
};
let __nextPendingEventId = 1;
const __pendingEvents = new Map();
const __pendingEventError = () => new Error(
  "The Workers runtime canceled this request because it detected that " +
  "your Worker's code had hung and would never generate a response. " +
  "Refer to: https://developers.cloudflare.com/workers/observability/errors/");
// The host calls this only when the request has no native operation that can
// resume JavaScript. Reject the entrypoint call itself, so its caller can
// catch the cancellation and continue the enclosing event.
__cello.__cancelPendingEvents = (ids) => {
  for (const id of ids) __pendingEvents.get(id)?.(__pendingEventError());
};
// One entrypoint op (a call, or a property GET when argsSc is
// null), inside a fresh request context -- the callee owns stubs
// revived from its params, and stubs it mints belong to it.
// `props` is the caller's per-stub props (Workerd's
// getEntrypoint(name, { props })); undefined leaves the entrypoint's
// default empty props.
const __entrypointOp = (name, path, argsSc, local, makeInst, props, cancelOut) => {
  const id = __ctxNext();
  return __ctxRun(id, () => {
  const pendingId = __nextPendingEventId++;
  let cancel;
  const cancellation = new Promise((_, reject) => { cancel = reject; });
  __pendingEvents.set(pendingId, cancel);
  __pending_event_begin(pendingId);
  // Disposing a local loopback call cancels the nested pending event and
  // aborts its context, which cancels timers and stub ops owned by the
  // callee instead of letting its work run to completion.
  if (cancelOut !== undefined) {
    cancelOut(() => {
      const error = __rpcDisposedError();
      __ctxAbort(id, error);
      cancel(error);
    });
  }
  const running = (async () => {
  // Decoded inside the try: a corrupt-args throw rejects the call after
  // the outer finally ends the context (below), instead of escaping
  // with the fresh id still live plus any partial revives.
  let decoded = null;
  let drain = null;
  try {
    decoded = argsSc === null ? null : __rpcDesArgs(argsSc);
    const reply = await __rpcRun(async () => {
      // The handler's synchronous part runs inside its own event so
      // ctx.waitUntil and the imported waitUntil have a target. The
      // event pops before the first await -- the event stack is
      // strictly LIFO and an event held across an await would be
      // popped by whichever event settles next -- and its registered
      // work drains before a plain reply (below).
      __beginEvent();
      let result;
      try {
        const handler = __cell.objectEntrypoints[name];
        if (handler !== undefined && makeInst === undefined) {
          // Simple-handler entrypoints expose single-method calls
          // only; property GETs and deeper paths are refused.
          if (argsSc === null || path.length !== 1)
            throw __rpcNoSuchMethod(path[0]);
          result = __callObjectEntrypoint(
            handler, path[0], decoded.args, props);
        } else {
          // A loopback stub with props retains one instance for that RPC
          // session. Each ordinary top-level operation constructs once here,
          // so neither its fields nor its constructor context reach the next
          // invocation.
          const inst = makeInst !== undefined ? makeInst()
            : __newEntrypointInstance(name, props);
          result = __rpcWalk(inst, path,
            decoded === null ? null : decoded.args, true);
        }
      } finally {
        drain = __endEvent();
      }
      return await result;
    }, local ? true : "do");
    // The call ended: tear its context down in a finally, so a drain
    // or abort throw below cannot skip it and leak a live context. A
    // service callee that called out and dropped the result holds host
    // handles here; the reply lift already moved what it returned, so
    // what remains is dropped: dispose it. Same-isolate handles keep
    // their lifetime below. Returned capabilities survive through their
    // entries' refs (the reply lift already moved them out), the way a
    // DO RPC callee's do: that path ends its context unconditionally
    // too. An upload pump the callee started for a nested call's stream
    // argument stops here; the nested call already replied, so its
    // reader drained or disposed.
    try {
      __disposeNewHostHandles(id, null);
      // Registered work drains before a plain reply. A
      // capability-bearing reply (tags 1 and 5) must not wait: a returned
      // stream's chunks may be produced by that very work, which
      // cannot finish until the caller pulls (returnReadableStream's
      // waitUntil writer would deadlock behind its own reply).
      if (reply[0] !== 1 && reply[0] !== 5 && drain !== null) await drain;
      // ctx.abort() during the call supersedes its result; the raw
      // reason rejects the caller (same isolate -- identity holds).
      if (__abortedCtxs.size !== 0) {
        const reason = __abortedCtxs.get(id);
        if (reason !== undefined) throw reason;
      }
    } finally {
      __ctxEnd(id);
    }
    return reply;
  } finally {
    // Idempotent with the inner end above: a decode throw (or any future
    // early throw) still tears the context down, disposing partial
    // revives with it.
    __ctxEnd(id);
    if (decoded !== null) __disposeReceived(decoded.received);
  }
  })();
  return Promise.race([running, cancellation]).finally(() => {
    __pendingEvents.delete(pendingId);
    __pending_event_end(pendingId);
  });
  });
};
// Cross-isolate service callers pass a complete property path. Older host
// callers can still pass one method name, which becomes a one-part path.
// `propsSc` carries getEntrypoint(name, {props}) as structured-clone bytes,
// the same encoding as `argsSc`. It is empty when the caller sent no props,
// which no encoded value can be, so an empty buffer is an unambiguous absent.
__cello.__dispatchEntrypointRpc =
  (name, path, argsSc, local = false, propsSc = null) => __entrypointOp(
    name, typeof path === "string" ? [path] : path, argsSc, local,
    undefined,
    propsSc === null || propsSc.length === 0
      ? undefined : __sc_decode(propsSc));
// WebSocket: the host holds the socket; these deliver events into the DO.
// `ws` is a lightweight stub whose send/close route back to the host task
// by wsId -- so the isolate can be hibernated between messages.
// A hibernatable socket this isolate does not hold: a real WebSocket bound
// to the id, accepted and targeted at the host queue, so send/close and the
// shape are the interface's own (no own `_hibernatable` marker, #206).
const __wsLocalHibInvoke = (scope, wsId, kind, payload) => {
  const actorEvent = __beginActorEvent(scope);
  const ctxId = __ctxNext();
  return (async () => {
    let inst;
    try {
      inst = await _readyInstance(scope);
    } catch (error) {
      __ctxEnd(ctxId);
      __endActorEvent(actorEvent);
      throw error;
    }
    const socket = __stateSocket(inst.__celloState, wsId);
    const socketState = __wsState(socket);
    let outcome;
    try {
      outcome = __ctxRun(ctxId, () => {
        if (kind === "error") {
          if (socketState.closedIncoming) return undefined;
          socketState.closedIncoming = true;
          socketState.errorClosed = true;
          __wsSyncState(socketState);
          if (typeof inst.webSocketError === "function")
            return inst.webSocketError(socket, new Error(payload[0]));
          return undefined;
        }
        if (kind === "close") {
          if (!socketState.hibernatable && socket instanceof WebSocket) {
            __wsHooks.dispatchClose(socket, payload[0], payload[1], payload[2]);
            return undefined;
          }
          return (async () => {
            if (!socketState.closedIncoming) {
              socketState.closedIncoming = true;
              __wsSyncState(socketState);
            }
            if (socketState.autoResponseAt === null) {
              try {
                const ms = __ws_auto_response_ts(wsId);
                if (ms !== null) socketState.autoResponseAt = ms;
              } catch {}
            }
            try {
              if (__wsIsProtocolError(payload[0], payload[1], payload[2]) &&
                  typeof inst.webSocketError === "function")
                await inst.webSocketError(socket, new Error(payload[1]));
              else if (typeof inst.webSocketClose === "function")
                await inst.webSocketClose(socket, payload[0], payload[1], payload[2]);
            } finally {
              __ws_hibernate_release(wsId, scope);
              if (__sockets.get(Number(wsId)) === socket)
                __sockets.delete(Number(wsId));
              if (socketState.outgoingClose) socketState.hibernationReleased = true;
            }
          })();
        }
        const binary = kind === "binary";
        const value = binary
          ? payload.buffer.slice(payload.byteOffset, payload.byteOffset + payload.byteLength)
          : payload;
        if (!socketState.hibernatable && socket instanceof WebSocket) {
          __wsHooks.dispatchMessage(socket, value);
          return undefined;
        }
        if (typeof inst.webSocketMessage === "function")
          return inst.webSocketMessage(socket, value);
        return undefined;
      });
    } catch (error) {
      __ctxEnd(ctxId);
      __endActorEvent(actorEvent);
      reportError(error);
      return;
    }
    if (outcome && typeof outcome.then === "function") {
      outcome.then(undefined, (error) => {
        reportError(error);
      }).finally(() => {
        __ctxEnd(ctxId);
        __endActorEvent(actorEvent);
      });
    } else {
      __ctxEnd(ctxId);
      __endActorEvent(actorEvent);
    }
  })();
};
const __wsStub = __cello.__wsStub = (wsId) => {
  const socket = new WebSocket(Number(wsId), [], null, __wsInternalToken);
  const state = __wsState(socket);
  state.accepted = true;
  state.target = { id: state.id, scope: "" };
  state.hibernatable = true;
  return socket;
};
__cello.__wsOpen = async (scope, wsId, protocol) => {
  const actorEvent = __beginActorEvent(scope);
  // Socket events are invocations too: a stub the handler revives dies
  // with the event. Without a context the handle would register
  // nowhere and its release would never route.
  const ctxId = __ctxNext();
  try {
    const inst = await _readyInstance(scope);
    const socket = __stateSocket(inst.__celloState, wsId);
    await __ctxRun(ctxId, async () => {
      __wsHooks.open(socket, protocol);
    });
  } finally {
    __ctxEnd(ctxId);
    __endActorEvent(actorEvent);
  }
};
__cello.__wsMessage = async (scope, wsId, msg) => {
  const actorEvent = __beginActorEvent(scope);
  const ctxId = __ctxNext();
  try {
    const inst = await _readyInstance(scope);
    const socket = __stateSocket(inst.__celloState, wsId);
    await __ctxRun(ctxId, async () => {
      if (!__wsState(socket).hibernatable && socket instanceof WebSocket)
        __wsHooks.dispatchMessage(socket, msg);
      else if (typeof inst.webSocketMessage === "function")
        await inst.webSocketMessage(socket, msg);
    });
  } finally {
    __ctxEnd(ctxId);
    __endActorEvent(actorEvent);
  }
};
__cello.__wsBinary = async (scope, wsId, data) => {
  const actorEvent = __beginActorEvent(scope);
  const ctxId = __ctxNext();
  try {
    const inst = await _readyInstance(scope);
    const socket = __stateSocket(inst.__celloState, wsId);
    const bytes = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
    await __ctxRun(ctxId, async () => {
      if (!__wsState(socket).hibernatable && socket instanceof WebSocket)
        __wsHooks.dispatchMessage(socket, bytes);
      else if (typeof inst.webSocketMessage === "function")
        await inst.webSocketMessage(socket, bytes);
    });
  } finally {
    __ctxEnd(ctxId);
    __endActorEvent(actorEvent);
  }
};
__cello.__wsClosed = async (scope, wsId, code, reason, wasClean) => {
  const actorEvent = __beginActorEvent(scope);
  const ctxId = __ctxNext();
  try {
    const inst = await _readyInstance(scope);
    const socket = __stateSocket(inst.__celloState, wsId);
    await __ctxRun(ctxId, async () => {
      if (!__wsState(socket).hibernatable && socket instanceof WebSocket) {
        if (__wsIsProtocolError(code, reason, wasClean))
          __wsHooks.dispatchError(socket, reason);
        else __wsHooks.dispatchClose(socket, code, reason, wasClean);
      } else {
        // The hibernation manager marks closedIncoming before dispatching,
        // with no auto-reply: the handler still sees CLOSING (or CLOSED when
        // it already queued its own close) and can answer with close().
        const socketState = __wsState(socket);
        if (!socketState.closedIncoming) {
          socketState.closedIncoming = true;
          __wsSyncState(socketState);
        }
        try {
          if (socketState.autoResponseAt === null) {
            const ms = __ws_auto_response_ts(wsId);
            if (ms !== null) socketState.autoResponseAt = ms;
          }
        } catch {}
        try {
          if (__wsIsProtocolError(code, reason, wasClean) &&
              typeof inst.webSocketError === "function") {
            await inst.webSocketError(socket, new Error(reason));
          } else if (typeof inst.webSocketClose === "function") {
            await inst.webSocketClose(socket, code, reason, wasClean);
          } else if (__wsIsProtocolError(code, reason, wasClean) &&
                     typeof inst.webSocketError === "function") {
            await inst.webSocketError(socket, new Error(reason));
          }
        } finally {
          // The manager drops the socket once the close event completes; a
          // host-carried socket's output is released by the host right after.
          __ws_hibernate_release(wsId, scope);
          if (__sockets.get(Number(wsId)) === socket)
            __sockets.delete(Number(wsId));
          if (socketState.outgoingClose) socketState.hibernationReleased = true;
        }
      }
    });
  } finally {
    __ctxEnd(ctxId);
    __endActorEvent(actorEvent);
  }
};
// called by cello's scheduler when an alarm is due. Returns a promise.
__cello.__fireAlarm = async (scope, scheduledTime, retryCount, isRedrive) => {
  const actorEvent = __beginActorEvent(scope);
  // An alarm is an invocation: a stub the handler revives dies with it.
  const ctxId = __ctxNext();
  try {
    const inst = await _readyInstance(scope);
    if (typeof inst.alarm !== "function") return;
    await __ctxRun(ctxId, () =>
      inst.alarm({ scheduledTime, retryCount, isRetry: retryCount > 0, isRedrive: isRedrive === true }));
  } finally {
    __ctxEnd(ctxId);
    __endActorEvent(actorEvent);
  }
};
// The reserved cron cell. It is not a user class: cello registers it under
// `.cron` for every deployment that declares `triggers.crons`, and one cell
// per script carries that script's whole schedule. Ownership CAS on that one
// name is what makes a cron trigger fire once per fleet rather than once per
// node -- the same arbiter an alarm already relies on, with nothing added.
//
// The schedule itself is never stored here. `__cell.crons` comes from the
// deployment the cell is running under, so changing a cron expression takes
// effect on the next activation and needs no migration of an armed alarm.
class CelloCronSchedule {
  constructor(state) {
    this._state = state;
    // Failures within one occurrence. Held in memory on purpose: losing the
    // count to an eviction only makes the next retry sooner, and every retry
    // is capped at the next occurrence anyway, so it need not be durable.
    this._retry = 0;
    // What a pending retry owes: the occurrence, the expressions of it that
    // failed, and the deadline the retry was armed for. A retry deadline is a
    // backoff instant and not an occurrence, so nothing about it can be
    // recovered from the deadline itself -- without this record the wake
    // matches no expression, runs nothing, and drops the failed tick in
    // silence. Held in memory beside `_retry` and for the same reason: an
    // eviction costs the retry, never the next occurrence.
    this._owed = null;
  }
  // Cello calls this once per node after a deployment loads, because a cron
  // cell has no client to wake it. Arming is idempotent -- the same schedule
  // and the same clock give the same answer -- so it does not matter which
  // node wins the cell.
  async fetch(request) {
    // A deployment that removes `triggers.crons` removes this class, so the
    // alarm it last armed has to go while the cell still runs the old script.
    // The route is reachable through the reserved cell's own dispatch and
    // through the operator's token-gated `/do/` route, and it drops the alarm
    // and any owed retry whatever `__cell.crons` says: both belong to the
    // schedule being removed.
    if (request !== undefined &&
        new URL(request.url).pathname === "/disarm") {
      this._owed = null;
      this._retry = 0;
      await this._state.storage.deleteAlarm();
      return new Response(null, { status: 204 });
    }
    // A pending retry is a deadline this cell already owes, and re-arming
    // would move it to the next occurrence and lose the tick it owes with it.
    if (this._owed !== null) return new Response(null, { status: 204 });
    const armed = await this._state.storage.getAlarm();
    // An alarm already due is a tick that is late, not one that is wrong.
    // Leaving it alone is what makes a fleet that was down fire the missed
    // occurrence once, instead of skipping it by re-arming into the future.
    if (armed === null || armed > Date.now()) await this._arm(null, [], false);
    return new Response(null, { status: 204 });
  }
  async alarm(info) {
    const crons = __cell.crons || [];
    // A retry wake carries the backoff instant as its deadline, so what to run
    // and what time to report both come from the record the failure left. Only
    // a deadline that is not a retry is an occurrence to match against.
    const owed = this._owed !== null && this._owed.armedFor === info.scheduledTime
      ? this._owed
      : null;
    const occurrence = owed === null ? info.scheduledTime : owed.at;
    // One deadline can belong to several expressions, and each is its own
    // invocation with its own controller.cron, as on Cloudflare. A retry
    // repeats only the expressions that failed, because the ones that
    // succeeded already ran for this occurrence.
    const due = owed === null
      ? __cron_plan(crons, info.scheduledTime, Date.now(), 0, false).matching
      : owed.indices;
    const failed = [];
    for (const index of due) {
      let noRetry = false;
      const controller = {
        // The occurrence, never the instant this attempt started, so a late
        // run and a retry both report the minute they were scheduled for.
        scheduledTime: occurrence,
        cron: crons[index],
        noRetry() { noRetry = true; },
      };
      const ctx = __beginEvent();
      try {
        if (typeof __cell.selfScheduled !== "function")
          throw new Error(
            "a cron trigger needs the Worker to export a `scheduled` handler");
        await __cell.selfScheduled(controller, __cell.env, ctx);
      } catch (error) {
        // Swallowed on purpose: this handler owns the re-arm below, so
        // throwing would hand the deadline to the generic alarm retry and
        // lose the next occurrence with it.
        console.error(
          `scheduled handler for cron ${JSON.stringify(crons[index])} failed:`,
          error);
        if (!noRetry) failed.push(index);
      } finally {
        const drain = __endEvent();
        // The alarm turn is the only host owner for this scheduled event.
        // Dropping its drain lets the actor turn end with waitUntil work still
        // pending, so an I/O promise can remain unresolved forever.
        if (drain !== null) await drain;
      }
    }
    await this._arm(occurrence, failed, owed !== null);
  }
  // `occurrence` is the tick just handled, or null when the cell is only
  // arming, `failed` holds the expressions of it still owed, and `retried`
  // says the deadline just handled was a backoff rather than an occurrence.
  async _arm(occurrence, failed, retried) {
    const crons = __cell.crons || [];
    // The count is failures within one occurrence, so a fresh occurrence
    // starts at one however the last one ended. Carrying it across would
    // spend `alarm_retry`'s ceiling once and leave every later occurrence
    // with no retry at all, which is a budget for the schedule and not for
    // the tick.
    this._retry = failed.length ? (retried ? this._retry + 1 : 1) : 0;
    // A negative first argument means "arming only, nothing fired".
    const plan = __cron_plan(crons, -1, Date.now(), this._retry, failed.length > 0);
    // The next occurrence beats the backoff whenever it is sooner, and it then
    // cancels the retry rather than queueing behind it, so the record the
    // retry needed goes when the retry does.
    this._owed = plan.armIsRetry
      ? { at: occurrence, indices: failed, armedFor: plan.armAt }
      : null;
    // No expression matches again and nothing is owed: the deployment dropped
    // its crons, so the cell retires rather than waking forever.
    if (plan.armAt === null) await this._state.storage.deleteAlarm();
    else await this._state.storage.setAlarm(plan.armAt);
  }
}
const __cell = __cello.__cell = {
  entrypoints: {},
  objectEntrypoints: {},
  doExports: {},
  classes: { ".cron": CelloCronSchedule },
  crons: [],
  workflows: {},
  containers: {},
  instances: {},
  facetConfigs: {},
  env: {},
  idNames: {},
  namespaceKeys: {},
  node: "",
  deleteAllDeletesAlarm: false,
  compat: {
    jsRpc: false,
    fetcherGetPutDelete: false,
    websocketStandardUrlAndExtensions: false,
    websocketAutoReplyToClose: true,
    queueJsonMessages: false,
    nodejsProcessEnv: false,
    pipeToBackwardPropagation: false,
    fetchRedirectError: false,
    rpcDisposeCancelsCall: false,
    serviceBindingExtraHandlers: false,
    offpeakLocationHint: false,
    webcryptoEd25519SpecVerify: false,
  },
  // The host installs the WebSocket per-message cap (32 MiB) from the same
  // constant that refuses an oversized message, so the pre-accept backlog
  // bound below cannot drift from it.
  wsMaxMessageBytes: 0,
  makeNamespace,
  release: __cellRelease,
};
// A class the runtime supplies. RPC on a stub needs `extends DurableObject`
// or the js_rpc flag; the class is the runtime's own, so grant it here rather
// than make every user set a flag. It is not the application's export, so it
// stays out of ctx.exports -- which asks the host's reserved list rather than
// keeping a second copy of it (#259).
const __runtimeClass = (name, cls) => {
  __cell.classes[name] = cls;
  __cell.doExports[name] = true;
};
// ---- KV ------------------------------------------------------------------
// The namespace cell and the binding's client are `services/kv.js`, which the
// workerd engine runs too; this is the host they run against here.
const {
  KvNamespaceCell: __KvNamespaceCell,
  KvNamespace: __KvNamespace,
  cellSweepBatch: __cellSweepBatch,
} = kvService({
  // RPC on a runtime class is granted by `__runtimeClass` below.
  DurableObject: class {
    constructor(ctx) {
      this.ctx = ctx;
    }
  },
  limits: () => __cell.kvLimits,
  // One op for the whole large-value path, following `__d1_run`.
  blob: async (_cell, request, value) => {
    const reply = await __kv_blob(JSON.stringify(request), value);
    return reply instanceof Uint8Array
      ? { found: true, value: reply }
      : JSON.parse(reply);
  },
  // The raw base64 ops accept typed views for this internal wire form; the
  // public atob() and btoa() wrappers keep their standard string-only
  // behaviour.
  btoa: (bytes) => $$btoa(bytes),
  atob: (text) => $$atob(text, true),
});

__runtimeClass("__KvNamespace", __KvNamespaceCell);

const __makeKvNamespace = __cello.__makeKvNamespace = (id, cellName) =>
  new __KvNamespace(() => __cell.makeNamespace("__KvNamespace"), cellName);

