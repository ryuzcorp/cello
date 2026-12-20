// ---- Containers -----------------------------------------------------------
// `ctx.container` for a class named in the deployment's `containers`. The
// surface and every message follow workerd's api/container.c++; the host
// ops perform the effects against the node's container engine, and the
// scope names the cell the way the storage ops do.
const __containerEnvList = (env, what) => {
  const list = [];
  if (env === undefined || env === null) return list;
  for (const [name, value] of Object.entries(env)) {
    const text = String(value);
    if (name.includes("="))
      throw new Error(`Environment variable names cannot contain '=': ${name}`);
    if (name.includes("\0"))
      throw new Error(`Environment variable names cannot contain '\\0': ${name}`);
    if (text.includes("\0"))
      throw new Error(`Environment variable values cannot contain '\\0': ${name}`);
    list.push([name, text]);
  }
  return list;
};
const __execOutputMode = (mode, kind) => {
  const value = mode === undefined ? "pipe" : String(mode);
  if (value === "pipe" || value === "ignore" ||
      (kind === "stderr" && value === "combined")) return value;
  throw new TypeError(`Invalid ${kind} option: ${value}`);
};
const __validSignal = (signo) => Number.isInteger(signo) && signo > 0 && signo <= 64;
const __execStream = (id, which) => new ReadableStream({
  type: "bytes",
  async pull(controller) {
    // Retained across native-event retirements: a read issued in one
    // event and consumed in another (a read-ahead, a terminal frame)
    // re-subscribes instead of hanging on the dropped op.
    const chunk = await __retainedExecRead(id, which);
    if (chunk.byteLength === 0) controller.close();
    else controller.enqueue(new Uint8Array(chunk));
  },
});
class ContainerExecOutput {
  constructor(stdout, stderr, exitCode) {
    this.stdout = stdout;
    this.stderr = stderr;
    this.exitCode = exitCode;
  }
}
class ContainerExecProcess {
  // The host process id is private: ids are process-global sequential
  // numbers, and a mutable `this._id` let any container-DO code retarget
  // wait/drop/kill/resize at another cell's exec. Streams already pin the
  // construction-time id via closure.
  #id;
  constructor(id, pid, stdinMode, stdoutMode, stderrMode, isPty = false, signal = undefined) {
    this.#id = id;
    this.pid = pid;
    this.isPty = !!isPty;
    this._outputCalled = false;
    this._exitCode = null;
    // workerd sends SIGKILL when the exec signal aborts
    // (api/container.c++ `ExecProcess`, `kSigKill = 9`; the Durable
    // Object Container API documents "Aborting the signal sends SIGKILL
    // to the process"). An abort that lands while the exec op is in
    // flight kills the fresh process at once; otherwise the listener
    // below does it, and is removed when the process exits, so a later
    // abort cannot signal a dead process and the signal cannot retain
    // this process.
    if (signal !== undefined && signal !== null) {
      if (signal.aborted) {
        this.kill(9);
      } else {
        const onAbort = () => this.kill(9);
        signal.addEventListener("abort", onAbort, { once: true });
        const unwire = () => signal.removeEventListener("abort", onAbort);
        this.exitCode.then(unwire, unwire);
      }
    }
    this.stdout = stdoutMode === "pipe" ? __execStream(id, 1) : null;
    // A PTY merges stderr into stdout; there is no separate stream.
    this.stderr = this.isPty || stderrMode !== "pipe"
      ? null : __execStream(id, 2);
    this.stdin = stdinMode === "pipe"
      ? new WritableStream({
        write: (chunk) => __container_exec_write(id, __bytesOf(chunk)),
        close: () => __container_exec_close(id),
        abort: () => __container_exec_close(id),
      })
      : null;
  }
  get exitCode() {
    if (this._exitCode === null) {
      // Retained across native-event retirements: the backing wait is
      // unrefed (it dies with its subscribing event), so the stable
      // promise re-subscribes in each later event instead of hanging
      // on the first event's dropped op.
      const id = this.#id;
      this._exitCode =
        __retainedWait(() => __container_exec_wait(id).then(Number));
    }
    return this._exitCode;
  }
  async output() {
    if (this._outputCalled) throw new TypeError("output() can only be called once.");
    this._outputCalled = true;
    for (const [stream, name] of [[this.stdout, "stdout"], [this.stderr, "stderr"]]) {
      if (stream && stream.locked)
        throw new TypeError(`Cannot call output() after ${name} has started being consumed.`);
    }
    const all = (stream) => stream
      ? new Response(stream).arrayBuffer()
      : Promise.resolve(new ArrayBuffer(0));
    const [stdout, stderr] = await Promise.all([all(this.stdout), all(this.stderr)]);
    const exitCode = await this.exitCode;
    // Nothing else can read the process now, so the host can forget it.
    __container_exec_drop(this.#id);
    return new ContainerExecOutput(stdout, stderr, exitCode);
  }
  kill(signal = 15) {
    if (!__validSignal(signal)) throw new RangeError("Invalid signal number.");
    __container_exec_kill(this.#id, signal).catch(() => {});
  }
  async resize(cols, rows) {
    if (!this.isPty)
      throw new Error("resize() requires a PTY process.");
    if (!Number.isInteger(cols) || cols <= 0 || cols > 65535 ||
        !Number.isInteger(rows) || rows <= 0 || rows > 65535)
      throw new TypeError("resize() cols and rows must be 1..=65535.");
    await __container_exec_resize(this.#id, cols, rows);
  }
}
const __bytesOf = (chunk) => {
  const bytes = __hostChunk(chunk, "stdin accepts bytes");
  if (bytes === null) throw new TypeError("stdin accepts bytes");
  return bytes;
};
// The Fetcher `getTcpPort()` returns: `fetch()` speaks HTTP to the port over
// the node's route to the container, and `connect()` is the raw socket.
class ContainerPort {
  constructor(scope, port) {
    this._scope = scope;
    this._port = port;
  }
  async fetch(input, init) {
    const { req: request, take } = __fetchRequest(input, init);
    const url = new URL(request.url);
    if (url.protocol === "https:")
      throw new Error(
        "Connecting to a container using HTTPS is not currently supported; use HTTP " +
        "instead. TLS is unnecessary anyway, as the connection is already secure by default.",
      );
    if (url.protocol !== "http:") throw new TypeError(`Fetch API cannot load: ${url}`);
    // The body is taken only once the request is actually sent: the protocol
    // refusals above leave the input untouched.
    take();
    const authority = url.host;
    url.host = __container_address(this._scope, this._port);
    const forwarded = new Request(url.toString(), request);
    forwarded.headers.set("host", authority);
    try {
      return await fetch(forwarded);
    } catch (error) {
      // A refused, reset or timed-out connection is the port not listening
      // yet, which the `@cloudflare/containers` start loop recognizes by this
      // phrase and retries; any other failure keeps its own message. The
      // fetch error carries its root cause, not reqwest's wrapper text.
      const message = error?.message ?? String(error);
      if (/error sending request|connection|connect|timed out/i.test(message)) {
        throw new Error(
          `The container is not listening on port ${this._port}: ${message}`,
        );
      }
      throw error;
    }
  }
  connect(address, options) {
    if (options?.secureTransport === "on")
      throw new Error(
        "Connencting to a container using TLS is not currently supported. It is " +
        "unnecessary anyway, as the connection is already secure by default.",
      );
    return __cello.__cfSockets.connect(
      __container_address(this._scope, this._port), options);
  }
}
const CONTAINER_IMAGES = Object.freeze({ default: "default" });

class Container {
  constructor(scope) {
    this._scope = scope;
    this._destroyReason = undefined;
  }
  // The host's answer, not a JavaScript flag: a monitor() promise can be
  // dropped with its event, so the flag it would maintain could go stale.
  get running() { return __container_running(this._scope); }
  // The class's images by name, as on Cloudflare (`ctx.container.images`).
  // Cello deploys one image per class, so `default` is the only entry, and
  // it is what `start({ image })` takes.
  get images() { return CONTAINER_IMAGES; }
  start(options) {
    if (this.running)
      throw new Error("start() cannot be called on a container that is already running.");
    const o = options ?? {};
    if (o.image !== undefined && o.image !== CONTAINER_IMAGES.default)
      throw new TypeError(`start(): unknown image ${JSON.stringify(String(o.image))}; this class has only ctx.container.images.default`);
    const params = { enableInternet: !!o.enableInternet, labels: [] };
    if (o.entrypoint !== undefined) params.entrypoint = Array.from(o.entrypoint, String);
    params.env = __containerEnvList(o.env);
    if (o.labels !== undefined) {
      for (const [name, value] of Object.entries(o.labels)) {
        if (name.length === 0) throw new Error("Label names cannot be empty");
        for (const text of [name, String(value)]) {
          for (let i = 0; i < text.length; i++) {
            if (text.charCodeAt(i) < 0x20)
              throw new Error(`Label names cannot contain control characters (index ${i})`);
          }
        }
        params.labels.push([name, String(value)]);
      }
    }
    if (o.hardTimeout !== undefined && !(o.hardTimeout > 0))
      throw new RangeError("Hard timeout must be greater than 0");
    // Fire and forget, as on Cloudflare: a start that fails reports
    // through monitor(). The host marks the run as running at once.
    this._destroyReason = undefined;
    __container_start(this._scope, JSON.stringify(params)).catch(() => {});
  }
  async monitor() {
    if (!this.running)
      throw new Error("monitor() cannot be called on a container that is not running.");
    let raw;
    try {
      raw = await __container_monitor(this._scope);
    } catch (error) {
      this._destroyReason = undefined;
      throw error;
    }
    const exitCode = Number(raw);
    if (this._destroyReason !== undefined) {
      const reason = this._destroyReason;
      this._destroyReason = undefined;
      throw reason;
    }
    if (exitCode !== 0) {
      const error = new Error(`Container exited with unexpected exit code: ${exitCode}`);
      error.exitCode = exitCode;
      throw error;
    }
  }
  async destroy(error) {
    if (!this.running) return;
    if (this._destroyReason === undefined) this._destroyReason = error;
    await __container_destroy(this._scope);
  }
  signal(signo) {
    if (!__validSignal(signo)) throw new RangeError("Invalid signal number.");
    if (!this.running)
      throw new Error("signal() cannot be called on a container that is not running.");
    __container_signal(this._scope, signo).catch(() => {});
  }
  getTcpPort(port) {
    if (!(Number.isInteger(port) && port > 0 && port < 65536))
      throw new TypeError(`Invalid port number: ${port}`);
    return new ContainerPort(this._scope, port);
  }
  setInactivityTimeout(durationMs) {
    if (!(durationMs > 0))
      throw new Error(`setInactivityTimeout() requires durationMs > 0, got ${durationMs}`);
    return __container_inactivity(this._scope, durationMs);
  }
  async exec(cmd, options) {
    if (!this.running)
      throw new Error("exec() cannot be called on a container that is not running.");
    if (!Array.isArray(cmd) || cmd.length === 0)
      throw new TypeError("exec() requires a non-empty command array.");
    const o = options ?? {};
    const stdoutMode = __execOutputMode(o.stdout, "stdout");
    const stderrMode = __execOutputMode(o.stderr, "stderr");
    const combined = stderrMode === "combined";
    if (combined && stdoutMode !== "pipe")
      throw new TypeError('stderr: "combined" requires stdout to be "pipe".');
    if (o.cwd !== undefined && String(o.cwd).includes("\0"))
      throw new TypeError("cwd cannot contain '\\0' characters.");
    if (o.user !== undefined && String(o.user).includes("\0"))
      throw new TypeError("user cannot contain '\\0' characters.");
    let stdinMode = "none";
    if (o.stdin !== undefined) {
      if (o.stdin === "pipe") stdinMode = "pipe";
      else if (o.stdin instanceof ReadableStream) stdinMode = "stream";
      else throw new TypeError('stdin must be a ReadableStream or the string "pipe".');
    }
    // `pty` is `true` for the daemon default size or `{ cols, rows }` for an
    // initial size (either dimension defaults to 80x24 when omitted).
    let pty = false;
    let cols;
    let rows;
    if (o.pty !== undefined && o.pty !== false && o.pty !== null) {
      if (o.pty === true) {
        pty = true;
      } else if (typeof o.pty === "object" && !Array.isArray(o.pty)) {
        pty = true;
        cols = o.pty.cols ?? 80;
        rows = o.pty.rows ?? 24;
        if (!Number.isInteger(cols) || cols <= 0 || cols > 65535 ||
            !Number.isInteger(rows) || rows <= 0 || rows > 65535)
          throw new TypeError("pty cols and rows must be 1..=65535.");
      } else {
        throw new TypeError('pty must be true or { cols, rows }.');
      }
    }
    if (pty && combined)
      throw new TypeError('stderr: "combined" requires a non-PTY exec.');
    const signal = o.signal ?? undefined;
    if (signal !== undefined && !(signal instanceof AbortSignal))
      throw new TypeError("signal must be an AbortSignal.");
    // workerd refuses an already-aborted signal before spawning
    // anything, with the signal's reason (`throwIfAborted`; an
    // AbortError for abort()). The signal stays in JavaScript: only the
    // params below cross into the native op.
    if (signal !== undefined && signal.aborted) throw signal.reason;
    const params = {
      cmd: Array.from(cmd, String),
      env: __containerEnvList(o.env),
      combined,
      pty,
    };
    if (o.cwd !== undefined) params.cwd = String(o.cwd);
    if (o.user !== undefined) params.user = String(o.user);
    if (cols !== undefined) { params.cols = cols; params.rows = rows; }
    const { id, pid, isPty } = JSON.parse(
      await __container_exec(this._scope, JSON.stringify(params)),
    );
    if (stdinMode === "stream") {
      // Pump the caller's stream to the process; the pump is pending work
      // of the event, like a subrequest body.
      (async () => {
        const reader = o.stdin.getReader();
        try {
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            await __container_exec_write(id, __bytesOf(value));
          }
        } finally {
          await __container_exec_close(id);
        }
      })().catch(() => {});
    } else if (stdinMode === "none") {
      __container_exec_close(id).catch(() => {});
    }
    return new ContainerExecProcess(
      id, pid, stdinMode, stdoutMode, stderrMode, isPty, signal);
  }
  inspect() {
    return Promise.reject(new Error("inspect() is not implemented in cello"));
  }
  snapshotDirectory() {
    return Promise.reject(new Error("snapshotDirectory() is not implemented in cello"));
  }
  snapshotContainer() {
    return Promise.reject(new Error("snapshotContainer() is not implemented in cello"));
  }
  interceptOutboundHttp() {
    return Promise.reject(new Error("interceptOutboundHttp() is not implemented in cello"));
  }
  interceptOutboundHttps() {
    return Promise.reject(new Error("interceptOutboundHttps() is not implemented in cello"));
  }
  interceptAllOutboundHttp() {
    return Promise.reject(new Error("interceptAllOutboundHttp() is not implemented in cello"));
  }
  interceptOutboundTcp() {
    return Promise.reject(new Error("interceptOutboundTcp() is not implemented in cello"));
  }
}
// How long a `blockConcurrencyWhile` body may run before the block is
// cancelled and the object reset: workerd's 30 s. `CELLO_TEST_WAIT=1` takes
// the value from `CELLO_TEST_BLOCK_LIMIT_MS` instead, so the conformance
// suite reaches a timeout without waiting one out.
const __blockLimitMs = __test_wait_enabled() ? __test_block_limit_ms() : 30_000;
// The state's parts the runtime reaches from outside the class. A static
// private method cannot be named outside the class and a static block is the
// one place that may hand it out, so these three closures are the runtime's
// whole view: the prototype and the class object publish none of them (#256).
let __stateReady;
let __stateSocket;
let __stateFailBlock;
class DurableObjectState {
  static {
    __stateReady = (state) => state.#ready();
    __stateSocket = (state, id) => state.#socket(id);
    __stateFailBlock = (state, error) =>
      state.#resetAfterConcurrencyFailure(error);
  }
  constructor(scope) {
    // The host's own fields stay off reflection, and the six workerd exposes
    // are own, enumerable and in its order: `facets`, `container`, `storage`,
    // `id`, `props`, `exports`. A Worker keying or stringifying `ctx` then
    // sees exactly what it sees on workerd (#251).
    //
    // The scope is non-writable like storage above (H6): `abort()` and the
    // reset path drop pending puts for this scope, and the host derives it
    // from the executing cell as well, so a forged scope reaches neither.
    __primDefineProp(this, "_scope", {
      value: scope, enumerable: false, configurable: false, writable: false,
    });
    __primDefineProp(this, "_aborted", {
      value: false, enumerable: false, configurable: true, writable: true,
    });
    __primDefineProp(this, "_gate", {
      value: Promise.resolve(),
      enumerable: false, configurable: true, writable: true,
    });
    __primDefineProp(this, "_blockDepth", {
      value: 0, enumerable: false, configurable: true, writable: true,
    });
    __primDefineProp(this, "_hibernationTimeout", {
      value: null, enumerable: false, configurable: true, writable: true,
    });
    // `blockConcurrencyWhile` sections form a tree: every nested section has
    // the section whose body scheduled it as its parent, and siblings -- the
    // children of one parent -- run one at a time in schedule order, each
    // starting only after the sibling ahead of it has fully settled (#278).
    // Each record's `settled` fulfills with null when its subtree drained,
    // or with the raw failure when its body or a descendant failed; it never
    // rejects, so the sibling behind it and the parent draining it need no
    // rejection handlers of their own. `_blockSeq` hands out the order.
    // Defining both slots up front keeps that bookkeeping off
    // `Object.keys(ctx)` after the first nested block (#251).
    __primDefineProp(this, "_blockSeq", {
      value: 0, enumerable: false, configurable: true, writable: true,
    });
    // Open nested sections by their caller promise, with the record each
    // reserved. A timer or subrequest the enclosing body started waits while
    // a section nested inside its own drains, so the fire path consults the
    // records instead of the bare depth: a section outlives the body's return
    // through the drain, and a sibling scheduled later reserves a deeper
    // number without being enclosed (#268, #278).
    // Defined up front for the same key-list reason as `_blockSeq`.
    __primDefineProp(this, "_openNested", {
      value: undefined, enumerable: false, configurable: true, writable: true,
    });
    const facet = __cell.facetConfigs[scope];
    __primDefineProp(this, "_facetDepth", {
      value: facet?.depth ?? 0,
      enumerable: false, configurable: true, writable: true,
    });
    const separator = scope.indexOf(":");
    const className = separator < 0 ? scope : scope.slice(0, separator);
    this.facets = new DurableObjectFacets(this);
    // A class outside `containers` has no `ctx.container`; the property is
    // still own and enumerable, as workerd's is, so a key list matches.
    this.container = __cell.containers[className] ? new Container(scope) : undefined;
    this.storage = new DurableObjectStorage(scope, this);
    this.id = facet === undefined
      ? new DurableObjectId(
        className, separator < 0 ? scope : scope.slice(separator + 1),
        __cell.idNames[scope])
      : typeof facet.id === "string" ? facet.id : new DurableObjectId(...facet.id);
    // workerd's `ctx.props` is a plain object even for a class declared
    // without props; only a facet's own props replace it.
    this.props = facet?.props ?? {};
    this.exports = __ctxExports();
  }
  blockConcurrencyWhile(f) {
    // The native context binds the gate and its operations to one driver.
    // Its async continuations keep that driver even inside a foreign turn.
    return __with_input_gate_context(() => this.#blockConcurrencyWhile(f));
  }
  // The block path is the state's own: workerd has no member for it, and a
  // guest cannot name a private method, so only `blockConcurrencyWhile` and
  // the runtime's closures above reach it (#256).
  #blockConcurrencyWhile(f) {
    // workerd converts the argument as WebIDL `Function` before anything
    // else, and refuses a non-function by rejecting, not by throwing: the
    // caller keeps running and the promise it got back carries the refusal
    // (#261). The message is WebIDL's own, naming the member and the class.
    if (typeof f !== "function")
      return Promise.reject(new TypeError(
        "Failed to execute 'blockConcurrencyWhile' on 'DurableObjectState': " +
        "parameter 1 is not of type 'function'.",
      ));
    if (this._blockDepth >= 64)
      throw new Error(
        "blockConcurrencyWhile() calls are nested too deeply.",
      );
    if (this._blockDepth > 0) {
      // A stale reaction can run while an unrelated live block makes this
      // actor's depth nonzero. The depth is only a hint, so riding needs the
      // hold itself: this scope's block registry names a running holder --
      // a queued block holds nothing yet -- and the object was not reset.
      // Behind that, the host applies the same rule a block of its own
      // would meet (`gate_parties`): the driver still takes operations, and
      // the reaction's own event still takes claims or belongs to the
      // driver's live cell. The delivery gate is the other half of the
      // invariant: an event reaches a turn only when the gate was open at
      // the check and the enqueue under one lock (js.rs `cell_gate_wait`),
      // so a live holder here is the block that shut this cell.
      const held = __cellBlocks.get(this._scope);
      if (
        held === undefined || held.holder === null || this._aborted ||
        !__gate_may_ride()
      ) {
        return Promise.reject(new Error(__RETIRED_INPUT_GATE));
      }
      // A nested block rides the outer hold. One the outer body starts and
      // does not await would outlive that hold, and a `transaction()`
      // started that way is the shape that mattered: the outer block
      // returned, the gate opened, and another event wrote into the still
      // open transaction (#714). The outer block drains these before it
      // releases, so the hold lasts as long as any block under it. A nested
      // block that fails resets the object as any block does, and the outer
      // release must carry that failure, or the waiters would be admitted to
      // an object that no longer exists: the drain records it.
      //
      // The section opens here but workerd invokes the callback on a later
      // turn, never inside the call that made it (#261).
      //
      // Sibling sections -- the children of one parent -- run one at a time
      // in schedule order: each starts only after the sibling ahead of it
      // has fully settled, body and descendants alike (#278). A body that
      // failed reset the object, so the sibling behind it never runs and
      // carries that failure instead. The wait is bounded the way every
      // section's is: a running sibling holds its own 30-second limit, so a
      // sibling awaiting another breaks the event through that limit instead
      // of wedging, exactly as workerd's does.
      this._blockDepth++;
      // The reservation order is the section order: a sibling scheduled
      // later reserves a deeper number without being enclosed.
      const frame = __als_get();
      const entered = frame === undefined ? undefined : frame.get(__holdKey);
      let parent = null;
      if (entered !== undefined && entered.state === this && entered.section !== undefined) {
        // The scheduling body's own section, or the nearest ancestor still
        // open: a continuation that outlives its section joins the drain
        // still running above it.
        parent = entered.section;
        while (parent.settledFlag) {
          if (parent.parent === null) { parent = null; break; }
          parent = parent.parent;
        }
      }
      if (parent === null) {
        // Scheduled outside any body -- a timer or handler reaction firing
        // while a section drains -- joins the youngest open section of this
        // state. `_blockDepth` is nonzero here, so one exists, unless the
        // state was reset and its map cleared, in which case the section
        // stays parentless (#282).
        const openSections = this._openNested;
        if (openSections !== undefined) {
          for (const candidate of openSections.values()) {
            if (parent === null || candidate.seq > parent.seq) parent = candidate;
          }
        }
      }
      const record = {
        seq: this._blockSeq++,
        state: this,
        parent: parent ?? null,
        children: [],
        settledFlag: false,
        settled: null,
        // Timers the section held past their deadlines, still to fire: the
        // section releases only after they do, so an outer scope's timers
        // never jump the queue ahead of an inner scope's (#282).
        pendingFires: 0,
        release: null,
      };
      let resolveSettled;
      record.settled = new Promise((resolve) => { resolveSettled = resolve; });
      record.resolveSettled = resolveSettled;
      let resolveRelease;
      record.release = new Promise((resolve) => { resolveRelease = resolve; });
      record.resolveRelease = resolveRelease;
      const prev = parent === null || parent.children.length === 0
        ? undefined
        : parent.children[parent.children.length - 1];
      if (parent !== null) parent.children.push(record);
      const open = (this._openNested ??= new Map());
      const gatePrev = prev === undefined ? undefined : prev.settled;
      const nested = __block_turn().then(() => gatePrev).then(
        (prevFailure) => {
          if (prevFailure !== null && prevFailure !== undefined) {
            this._blockDepth--;
            if (open.delete(nested)) __openSectionCount--;
            record.settledFlag = true;
            resolveSettled(prevFailure);
            __maybeResolveRelease(record);
            throw prevFailure;
          }
          return this.#startConcurrencyBlock(f, record);
        },
        (error) => {
          // The deferred turn never arrived -- the event ended and its ops
          // were rejected -- so the body never ran and the depth its section
          // reserved must come back (#267). Left behind, it makes the next
          // block read as nested and ride a hold nobody took.
          this._blockDepth--;
          if (open.delete(nested)) __openSectionCount--;
          record.settledFlag = true;
          resolveSettled(this._aborted ? error : null);
          __maybeResolveRelease(record);
          throw error;
        },
      );
      open.set(nested, record);
      __openSectionCount++;
      // The caller's promise settles with the body, before the descendants
      // run; the record settles after the drain, which is what the sibling
      // behind this one and the parent draining it wait for. The record
      // never rejects: a body that failed reset the object and rides with
      // the release, while a block whose deferred turn was cancelled never
      // ran, so it has no failure to carry and must not refuse the section's
      // waiters the way a reset does (#267).
      nested.then(
        (value) => this.#drainNestedChildren(record).then((failure) => {
          if (open.delete(nested)) __openSectionCount--;
          record.settledFlag = true;
          resolveSettled(failure);
          __maybeResolveRelease(record);
        }),
        (error) => {
          if (open.delete(nested)) __openSectionCount--;
          record.settledFlag = true;
          resolveSettled(this._aborted ? error : null);
          __maybeResolveRelease(record);
        },
      );
      return nested;
    }
    // The host owns the gate (cello_logic::gate::InputGate). It replaces a
    // promise chain that could only order blocks against each other; the
    // gate sits at the delivery points, so nothing else is delivered to this
    // cell at all while the block runs.
    //
    // The acquire waits. It used to be synchronous, and had to be: a cell's
    // events came off one channel, so yielding even one microtask reopened a
    // window in which this cell delivered an event that then waited on a
    // gate nothing would release. Events are independent tasks now, so two
    // can reach a block together and the second has to queue -- and nothing
    // nests, so waiting cannot deadlock on an event suspended beneath it.
    // Asked for synchronously, awaited asynchronously, and the split is the
    // whole point. The op shuts the gate in this very call, so no event can
    // be delivered to this cell from here on -- that immediacy is what makes
    // `failCriticalSection()` reject a `ping()` issued right after it.
    // Waiting for the *ticket* is separate: events are independent tasks
    // now, so two of them can reach a block together and the second has to
    // queue behind the first. Calling this inside the async body instead
    // costs one microtask, and an event delivered in that window walks
    // straight into the critical section.
    const [eventText, owner, acquired] = __gate_acquire(this._scope);
    // An empty owner is an immediate refusal. Return its already-rejected
    // promise before recording the block, because no driver exists to settle
    // native work or to repair a readiness gate installed for stale work.
    if (owner === "") return acquired;
    const event = Number(eventText);
    const { block, record } = __blockEnter(this._scope, event, owner);
    // The root of this block's section tree, recorded synchronously: bodies
    // scheduled while it runs nest under it, and a completion that lands in
    // the microtasks before the gate ticket arrives must already see it
    // open, or pre-armed work armed just ahead of the block would escape
    // the hold (#282). Keyed by itself, as only the record identifies it.
    const rootSection = {
      seq: this._blockSeq++,
      state: this,
      parent: null,
      children: [],
      settledFlag: false,
      settled: null,
      pendingFires: 0,
      release: null,
    };
    let resolveRootRelease;
    rootSection.release =
      new Promise((resolve) => { resolveRootRelease = resolve; });
    rootSection.resolveRelease = resolveRootRelease;
    const openRootSections = (this._openNested ??= new Map());
    openRootSections.set(rootSection, rootSection);
    __openSectionCount++;
    // The promise the caller holds settles when the block's body settles, as
    // workerd's does. The section around it -- the drain of nested blocks and
    // the release -- outlives it, and that is what a nested block's callback
    // waits for: it runs after the enclosing promise has settled and its
    // reactions have run (#261).
    let settleGuest;
    let rejectGuest;
    const guest = new Promise((resolve, reject) => {
      settleGuest = resolve;
      rejectGuest = reject;
    });
    const next = (async () => {
      try {
        await acquired;
        // A shutdown can retire the promise reaction while another event
        // owns this queued acquisition. The owner still has to consume its
        // ticket, but the retired callback must not run.
        if (record.retired) {
          // The section never ran: forget the synchronously opened root so
          // the counter and the map do not keep a section that never
          // existed, exactly as a cancelled deferred turn does (#267).
          rootSection.settledFlag = true;
          __maybeResolveRelease(rootSection);
          if (openRootSections.delete(rootSection)) __openSectionCount--;
          // The event that started the callback retired while another
          // event owned this queued acquisition (shutdown, or its budget).
          // The owner still consumes its ticket, but the callback must not
          // run -- and its caller must learn that it did not, or a
          // `transaction()` that took the block's result for its own would
          // never free its place in the object's transaction queue, and
          // every later transaction would wait behind that place.
          __gate_release(this._scope, event, owner, null);
          throw new Error(__RETIRED_INPUT_GATE);
        }
        block.holder = event;
        // A critical section that fails resets the actor, so whatever queued
        // behind its gate must be refused rather than handed to the reset
        // one -- it was sent to a cell whose state no longer exists. The
        // failure rides with the release for that: waiters are woken with it
        // instead of merely woken.
        let failure = null;
        let value;
        let thrown = null;
        // Bodies scheduled while the root runs nest under it, and the drain
        // below waits for them (#278). The record itself was opened
        // synchronously at the call, so pre-armed work already sees it.
        try {
          value = await this.#runConcurrencyBlock(f, rootSection);
        } catch (error) {
          thrown = error;
          failure = __describeFailure(error);
        }
        if (thrown === null) settleGuest(value);
        else rejectGuest(thrown);
        // Nested blocks are drained only after a body that returned: a
        // body that failed has reset the object, its waiters are refused
        // whatever the nested blocks do, and waiting for them would only
        // delay the refusal and a transaction's rollback behind it. Each
        // nested block has its own limit, so a drain is bounded by the
        // last one started, as workerd's nested critical sections are.
        // Siblings drain in schedule order: each child below runs only
        // after the sibling ahead of it has fully settled (#278).
        if (thrown === null) {
          failure = await this.#drainNestedChildren(rootSection);
          if (failure !== null) failure = this._aborted ? __describeFailure(failure) : null;
        }
        rootSection.settledFlag = true;
        __maybeResolveRelease(rootSection);
        if (openRootSections.delete(rootSection)) __openSectionCount--;
        __gate_release(this._scope, event, owner, failure);
        if (thrown !== null) throw thrown;
        return value;
      } catch (error) {
        // A block that never reached its body -- the acquisition refused, or
        // the block ahead failed -- rejects the caller's promise too. Forget
        // the synchronously opened root as well: nothing it could wait for
        // ever ran, and the guarded delete makes a double-forget free (#282).
        rootSection.settledFlag = true;
        __maybeResolveRelease(rootSection);
        if (openRootSections.delete(rootSection)) __openSectionCount--;
        rejectGuest(error);
        throw error;
      } finally {
        // Also on a rejected `acquired`: the block ahead failed, this one
        // never ran, and the cell must not stay shut on its behalf.
        __blockLeave(this._scope, block, event);
      }
    })();
    // The section's own rejection is the readiness answer; the caller's copy
    // is kept handled here, as it was when the two were one promise, so a
    // guest that ignores the promise sees no unhandled rejection.
    guest.catch(() => {});
    // `__stateReady` awaits this. The host gate stops *other* events, but a
    // block taken in the constructor runs inside the very event that is
    // being delivered, so nothing external can hold that event back -- the
    // promise does. Concurrent blocks within one event go through
    // `_blockDepth` above and never reach here.
    this._gate = Promise.all([this._gate, record.ready]).then(() => undefined);
    // `__stateReady` observes the original promise. This extra handler prevents
    // a constructor-time rejection from becoming unhandled before an event
    // reaches `__stateReady`.
    this._gate.catch(() => {});
    next.then(record.settleReady, record.rejectReady);
    // The event's answer waits for this section (#267). A nested block rides
    // the section above it, so one promise per top-level block is the whole
    // set: `next` settles after the drain and the gate release.
    const actorEvent = __currentActorEvent();
    if (actorEvent !== undefined) actorEvent.sections.push(next);
    return guest;
  }
  #runConcurrencyBlock(f, section) {
    this._blockDepth++;
    return this.#startConcurrencyBlock(f, section);
  }
  // Drain a section's child sections, in schedule order: each child runs
  // only after the sibling ahead of it has fully settled, so awaiting them
  // here is ordered already (#278). Returns the first failure, if any. A
  // body that failed skips this. Never rejects.
  async #drainNestedChildren(record) {
    let failure = null;
    try {
      while (failure === null && record.children.length > 0) {
        const results = await Promise.all(record.children.splice(0).map((child) => child.settled));
        for (const result of results) {
          if (result !== null && result !== undefined && failure === null) failure = result;
        }
      }
    } catch {
      // A child's `settled` never rejects; this is belt-and-braces so a
      // drain never rejects its section's bookkeeping.
    }
    return failure;
  }
  // The body and the limit around it. A synchronous throw resets the object
  // and rejects, as a body that throws any other way does.
  #startConcurrencyBlock(f, section) {
    // Name this section for the timer hold and the section tree: timers and
    // subrequests the body schedules -- synchronously or after an `await` --
    // wait while a section nested inside this one is open, while the section
    // owner's own continuations run in their own section and never wait for
    // themselves (#268). Bodies the section schedules nest under it, and a
    // sibling scheduled later waits behind it (#278). The frame rides the
    // body's continuations the way `__ctxRun` frames do; the `finally`
    // restores the prior frame for the synchronous caller.
    const prior = __als_get();
    const frame = new Map(prior);
    frame.set(__holdKey, { state: this, section });
    __als_set(frame);
    let result;
    try {
      result = f();
    } catch (error) {
      this._blockDepth--;
      this.#resetAfterConcurrencyFailure(error);
      throw error;
    } finally {
      __als_set(prior);
    }
    const timerId = __timer_alloc();
    let settled = false;
    const timeout = __op_timer(
      timerId,
      __blockLimitMs,
    ).then(() => {
      if (!settled) {
        throw new Error(
          "A call to blockConcurrencyWhile() in a Durable Object waited for " +
          "too long. The call was canceled and the Durable Object was reset.",
        );
      }
    });
    return Promise.race([Promise.resolve(result), timeout]).then(
      (value) => {
        settled = true;
        __timer_cancel(timerId);
        this._blockDepth--;
        return value;
      },
      (error) => {
        settled = true;
        __timer_cancel(timerId);
        this._blockDepth--;
        this.#resetAfterConcurrencyFailure(error);
        throw error;
      },
    );
  }
  // Reconcile the open sections synchronously before the termination
  // below: the settle microtasks that would forget these records never run
  // on a terminated cell, so without this the isolate-global counter stays
  // elevated, every later capture in the isolate pays the slow path, and --
  // worst -- any hold already waiting on these records pends forever, since
  // neither `settled` nor `release` would ever resolve (#282). Force both
  // resolved with the failure so waiters are released and fail fast against
  // the dead object instead of hanging; the guarded `open.delete` forgets
  // keep any surviving reaction safe, and clearing the map drops the stale
  // records with it.
  #reconcileOpenSections(failure) {
    const open = this._openNested;
    if (open === undefined) return;
    for (const record of open.values()) {
      record.settledFlag = true;
      if (record.resolveSettled !== undefined) record.resolveSettled(failure);
      record.resolveRelease();
    }
    __openSectionCount -= open.size;
    open.clear();
  }
  #resetAfterConcurrencyFailure(error) {
    if (this._aborted) return;
    this._aborted = true;
    this.#reconcileOpenSections(error);
    this.facets._abortAll(error);
    // Drop this scope's queued puts, not the executing cell's: under a
    // stub-mediated caller the executing cell is the caller, whose puts
    // must survive. The host verifies this scope is a resetting cell of
    // this isolate before dropping.
    if (__currentActorScope() === this._scope)
      __storage_drop_pending_puts_own();
    else
      __storage_drop_pending_puts_reset(this._scope);
    const instance = __cell.instances[this._scope];
    if (instance && instance.__celloState === this)
      delete __cell.instances[this._scope];
    // workerd does not hand a block's failure to the code that called it:
    // the event is broken, so a `catch` around the block never runs, and the
    // stub caller receives the value the block threw (#267). Terminating the
    // executing cell is the only way to stop its continuation.
    if (__currentActorScope() === this._scope) {
      __actor_fail(this._scope, error);
      return;
    }
    // A block that failed while this scope was not the executing cell -- a
    // stale reaction, or one a previous event started -- cannot break an
    // event. It breaks the actor, as Workerd joins it into the on-abort
    // promise.
    __actorBreak(this._scope, error);
  }
  abort(reason) {
    if (this._aborted) return;
    this._aborted = true;
    this.#reconcileOpenSections(reason);
    // The abort terminates the calling event, so the close each facet
    // registers now runs on a host task of its own; the next run of that
    // facet waits for it before opening the database.
    this.facets._abortAll(reason instanceof Error ? reason : new Error(String(reason)));
    // Drop this scope's queued puts, not the executing cell's: under a
    // stub-mediated caller the executing cell is the caller, whose puts
    // must survive. The host verifies this scope is a resetting cell of
    // this isolate before dropping.
    if (__currentActorScope() === this._scope)
      __storage_drop_pending_puts_own();
    else
      __storage_drop_pending_puts_reset(this._scope);
    const instance = __cell.instances[this._scope];
    if (instance && instance.__celloState === this)
      delete __cell.instances[this._scope];
    // workerd stringifies the whole reason (`Error: msg` for an Error) and
    // answers a fixed sentence when none is given (#284 review).
    const message = reason == null
      ? "Application called abort() to reset Durable Object."
      : String(reason);
    // Direct host-dispatched event on this actor: the uncatchable
    // terminate_execution path. Under a same-isolate stub caller,
    // termination would unwind the caller too, so break in JS.
    if (__currentActorScope() === this._scope) {
      __actor_abort(this._scope, message);
      return;
    }
    __actorBreak(this._scope,
      reason instanceof Error ? reason : new Error(message));
  }
  #ready() { return this._gate; }
  getWebSockets(tag) {
    return JSON.parse(__ws_list(this._scope, tag)).map((row) => __socketFromRow(row));
  }
  // Workerd's hibernatable WebSocket event timeout: the value it reports, with
  // its own conversion (an integer number of milliseconds, zero clearing it,
  // at most a week) and its own two refusal messages. Cello stores and reports
  // it; the hibernation driver here does not cut an event short on it, which
  // the Durable Objects page records (#251).
  setHibernatableWebSocketEventTimeout() {
    this._hibernationTimeout = __hibernationTimeout(arguments[0]);
  }
  getHibernatableWebSocketEventTimeout() {
    return this._hibernationTimeout;
  }
  getTags(ws) {
    if (!(ws instanceof WebSocket))
      throw new TypeError(
        "Failed to execute 'getTags' on 'DurableObjectState': parameter 1 " +
        "is not of type 'WebSocket'.");
    const state = __wsState(ws);
    if (state.hibernationReleased)
      throw new Error(
        "you must call 'acceptWebSocket()' before attempting to access " +
        "the tags of a WebSocket.");
    if (!state.hibernatable) {
      if (state.accepted)
        throw new Error("only hibernatable websockets can have tags.");
      throw new Error(
        "you must call 'acceptWebSocket()' before attempting to access " +
        "the tags of a WebSocket.");
    }
    return Array.from(state.tags);
  }
  acceptWebSocket(ws, tags = []) {
    const wsState = __wsState(ws);
    const accepted = wsState.accepted || wsState.hibernationAccepted;
    if (accepted)
      throw new Error(
        "Cannot call `acceptWebSocket()` if the WebSocket was already " +
        "accepted via `accept()`");
    const peerState = wsState.peer ? __wsState(wsState.peer) : null;
    // Pair and outbound sockets have no awaiting peer to couple. Synthetic
    // internal sockets skip this so the host op still reports their owner.
    if ((wsState.outbound || peerState) &&
        (!peerState || peerState.accepted || peerState.hibernationAccepted ||
         peerState.released || peerState.hibernationReleased))
      throw new Error(
        "Cannot call `acceptWebSocket()` on this WebSocket because its pair " +
        "has already been accepted or used in a Response.");
    if (__heap_over_admission_share())
      throw new Error(
        "the isolate is near its V8 heap limit, so it refused a " +
        "WebSocket (see CELLO_V8_HEAP_LIMIT_MB)");
    const acceptedTags = Array.from(tags, String);
    __ws_accept(wsState.id, this._scope, JSON.stringify(acceptedTags));
    if (wsState.pendingAttachment !== undefined) {
      __ws_attachment_set(wsState.id, wsState.pendingAttachment);
      wsState.pendingAttachment = undefined;
    }
    wsState.target = { id: wsState.id, scope: this._scope };
    wsState.hibernatable = true;
    // Accepting for hibernation is a second, distinct acceptance: workerd
    // refuses `acceptWebSocket()` once either form ran. Only this socket is
    // accepted; the pair's other end stays unaccepted.
    wsState.hibernationAccepted = true;
    wsState.tags = acceptedTags;
    wsState.scope = this._scope;
    __sockets.set(wsState.id, ws);
    // The same-isolate pair is a real pipe in workerd: when the other end is
    // already claimed, link the two ends so its frames reach this
    // hibernation-accepted socket (and its sends reach the other end). The
    // delivery decision is made on this socket itself, not the peer.
    const peer = wsState.peer;
    if (peer) {
      const peerState = __wsState(peer);
      if ((peerState.accepted || peerState.hibernationAccepted) &&
          !peerState.released && !wsState.loopback) {
        wsState.loopback = peer;
        peerState.loopback = ws;
        __wsHooks.flushToPeer(ws);
        __wsHooks.flushToPeer(peer);
      }
    }
  }
  #socket(id) {
    const known = __sockets.get(Number(id)) ||
      this.getWebSockets().find((ws) => __wsState(ws).id === id);
    if (known) return known;
    // An orphaned hibernatable endpoint is hidden from getWebSockets() while
    // its 1006 close is delivered, but still carries its tags/attachment.
    try {
      const row = JSON.parse(__ws_get(Number(id), this._scope));
      if (row) return __socketFromRow(row);
    } catch {}
    return __wsStub(id);
  }
  // Workerd actor-state.c++ setWebSocketAutoResponse: no argument unsets,
  // `null` is not a pair and is refused, and each side is capped at 2048
  // UTF-8 bytes. The pair itself lives in the shell -- a matched message is
  // answered without waking this cell.
  setWebSocketAutoResponse(pair) {
    if (pair === undefined) {
      __ws_auto_response_set(this._scope, null, null);
      return;
    }
    if (!(pair instanceof WebSocketRequestResponsePair))
      throw new TypeError(
        "Failed to execute 'setWebSocketAutoResponse' on " +
        "'DurableObjectState': parameter 1 is not of type " +
        "'WebSocketRequestResponsePair'.",
      );
    const max = 2048;
    const bytes = (s) => new TextEncoder().encode(s).length;
    const requestSize = bytes(pair.request);
    if (requestSize > max)
      throw new RangeError(
        `Request cannot be larger than ${max} bytes. ` +
        `A request of size ${requestSize} was provided.`,
      );
    const responseSize = bytes(pair.response);
    if (responseSize > max)
      throw new RangeError(
        `Response cannot be larger than ${max} bytes. ` +
        `A response of size ${responseSize} was provided.`,
      );
    __ws_auto_response_set(this._scope, pair.request, pair.response);
  }
  getWebSocketAutoResponse() {
    const pair = JSON.parse(__ws_auto_response_get(this._scope));
    if (pair === null) return null;
    return new WebSocketRequestResponsePair(pair[0], pair[1]);
  }
  getWebSocketAutoResponseTimestamp(ws) {
    const state = __wsState(ws);
    // Workerd's timestamp advances with every auto-response exchange. Query
    // the shell registry while the socket is active; only the final value is
    // kept after the close event releases the socket.
    if ((state.hibernatable || state.hibernationAccepted) &&
        !state.hibernationReleased && !state.closedIncoming) {
      try {
        const ms = __ws_auto_response_ts(state.id);
        if (ms !== null) state.autoResponseAt = ms;
      } catch {}
    }
    return state.autoResponseAt === null
      ? null : new Date(state.autoResponseAt);
  }
  waitUntil(promise) {
    __registerWaitUntil(promise);
  }
}
// Workerd's interface: its tag names the state, and every prototype member a
// Worker can walk is enumerable, as a JSG interface's are. No host-internal
// member is left on the prototype (#251, #256).
__webidlTag(DurableObjectState, "DurableObjectState");
__webidlPrototype(DurableObjectState);
__nativeMethodArities(DurableObjectState);
function _instance(scope) {
  let inst = __cell.instances[scope];
  if (!inst) {
    const className = scope.split(":")[0];
    const cls = __cell.classes[className];
    if (!cls) throw new Error("no DO class " + className);
    const state = new DurableObjectState(scope);
    inst = new cls(state, __cell.env);
    Object.defineProperty(inst, "__celloState", { value: state });
    // Workerd worker-rpc.c++ getTargetInfo(): RPC needs `extends
    // DurableObject` unless the js_rpc compat flag is on. Decided
    // once here; dispatch reads a boolean.
    __primDefineProp(state, "_rpcOk", {
      value: __cell.compat.jsRpc || __cell.doExports[className] === true,
      enumerable: false, configurable: true, writable: true,
    });
    __cell.instances[scope] = inst;
  }
  return inst;
}
async function _readyInstance(scope) {
  const inst = _instance(scope);
  await __stateReady(inst.__celloState);
  return inst;
}
const __actorEventStack = [];
const __currentActorEvent = () => {
  const context = String(__io_context_id());
  if (context === "") return undefined;
  for (let index = __actorEventStack.length - 1; index >= 0; index--) {
    const event = __actorEventStack[index];
    if (event.context === context) return event;
  }
  return undefined;
};
const __currentActorScope = () => __currentActorEvent()?.scope ?? "";
const __beginActorEvent = (scope) => {
  __rpcSignalRefresh();
  __refreshRetainedWaits(scope);
  // `sections` is every critical section this event opened. workerd does not
  // answer an event until they have drained: a block that fails afterwards
  // fails the event, not just the object, so the answer waits (#267).
  const event = { scope, context: String(__io_context_id()), sections: [] };
  __actorEventStack.push(event);
  return event;
};
// Wait out the sections an event opened, then let the answer go. A section
// never started (its deferred turn was cancelled) answers like a drained one:
// there is nothing left to wait for, and it must not fail the event.
const __awaitActorSections = async (actorEvent) => {
  const sections = actorEvent.sections;
  while (sections.length > 0) {
    try {
      await sections.shift();
    } catch {
      // The section failed. It aborted the cell, so the host already carries
      // the failure and the answer this event would produce is gone.
    }
  }
};
const __endActorEvent = (event) => {
  const index = __actorEventStack.lastIndexOf(event);
  if (index >= 0) __actorEventStack.splice(index, 1);
};
const __endActorEventsForContext = (context) => {
  for (let index = __actorEventStack.length - 1; index >= 0; index--) {
    if (__actorEventStack[index].context === context)
      __actorEventStack.splice(index, 1);
  }
};
const __incomingRequestSignals = new Map();
// The slots belong to AbortSignal, so the class installs the implementation
// when it is defined; this indirection stays callable from module-level code.
let __abortSignalImpl;
const __abortSignal = (signal, reason) => __abortSignalImpl(signal, reason);
const __abortIncomingRequest = __cello.__abortIncomingRequest = (requestId) => {
  const signal = __incomingRequestSignals.get(String(requestId));
  if (signal && !signal.aborted) {
    __abortSignal(signal, new Error("The client has disconnected"));
    return true;
  }
  return false;
};
__cello.__registerIncomingRequest = (requestId, request) => {
  __incomingRequestSignals.set(String(requestId), request.signal);
};
__cello.__finishIncomingRequest = (requestId) => {
  __incomingRequestSignals.delete(String(requestId));
};
__cello.__retireInputGateContext = (context) => {
  for (const [scope, block] of __cellBlocks) {
    const retired = [...block.events].filter(([, record]) =>
      record.owner === context || record.reaction === context
    );
    if (retired.length === 0) continue;
    const holder = retired.find(([event]) => block.holder === event);
    if (holder === undefined) {
      // A queued callback has not changed the actor. Remove only that
      // callback, and let an unrelated holder continue with the same state.
      for (const [event, record] of retired) {
        record.retired = true;
        record.settleReady();
        block.events.delete(event);
        if (record.actorEvent !== undefined)
          __endActorEvent(record.actorEvent);
      }
      if (block.events.size === 0 && __cellBlocks.get(scope) === block)
        __cellBlocks.delete(scope);
      continue;
    }
    // A running callback changed this actor and cannot reach its own
    // `finally`. Reset the actor, and release the host gate when the context
    // that started the callback differs from the turn that owns its work.
    const [holderEvent, holderRecord] = holder;
    __gate_release(
      scope,
      holderEvent,
      holderRecord.owner,
      "the cell's critical section ended without releasing",
    );
    const instance = __cell.instances[scope];
    if (instance !== undefined) instance.__celloState._aborted = true;
    __storage_drop_pending_puts(scope);
    if (instance !== undefined && __cell.instances[scope] === instance)
      delete __cell.instances[scope];
    for (const record of block.events.values()) {
      record.retired = true;
      record.settleReady();
      if (record.actorEvent !== undefined)
        __endActorEvent(record.actorEvent);
    }
    // The old actor cannot run any block `finally`. A later event creates an
    // instance whose ready promise contains none of this actor's work.
    if (__cellBlocks.get(scope) === block) __cellBlocks.delete(scope);
  }
  __endActorEventsForContext(context);
};
// Race a pending dispatch against the caller's abort signal: on abort,
// run `abandon` (which reaches the target's side) and reject with the
// caller's reason. The dispatch keeps its settle handlers, so a late
// settlement after abandonment cannot trip the unhandled-rejection
// signal.
const __raceCallerAbort = (dispatch, signal, abandon) =>
  new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      abandon();
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    dispatch.then(
      (value) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
const __awaitCancellableDoCall = (operation, signal) => {
  if (signal.aborted) {
    __do_call_cancel(operation.__celloCancelId);
    return Promise.reject(signal.reason);
  }
  return __raceCallerAbort(operation, signal,
    () => __do_call_cancel(operation.__celloCancelId));
};
// Workerd semantics: a Response crossing a service binding is a fresh
// fetch-shaped Response -- immutable headers, default reason phrase,
// the request URL, and a real body stream -- never the callee's own
// mutable object.
const __STATUS_TEXT = {
  100: "Continue", 101: "Switching Protocols", 102: "Processing",
  103: "Early Hints", 200: "OK", 201: "Created", 202: "Accepted",
  203: "Non-Authoritative Information", 204: "No Content",
  205: "Reset Content", 206: "Partial Content", 207: "Multi-Status",
  208: "Already Reported", 226: "IM Used", 300: "Multiple Choices",
  301: "Moved Permanently", 302: "Found", 303: "See Other",
  304: "Not Modified", 305: "Use Proxy", 307: "Temporary Redirect",
  308: "Permanent Redirect", 400: "Bad Request", 401: "Unauthorized",
  402: "Payment Required", 403: "Forbidden", 404: "Not Found",
  405: "Method Not Allowed", 406: "Not Acceptable",
  407: "Proxy Authentication Required", 408: "Request Timeout",
  409: "Conflict", 410: "Gone", 411: "Length Required",
  412: "Precondition Failed", 413: "Payload Too Large",
  414: "URI Too Long", 415: "Unsupported Media Type",
  416: "Range Not Satisfiable", 417: "Expectation Failed",
  418: "I'm a teapot", 421: "Misdirected Request",
  422: "Unprocessable Entity", 423: "Locked", 424: "Failed Dependency",
  425: "Too Early", 426: "Upgrade Required",
  428: "Precondition Required", 429: "Too Many Requests",
  431: "Request Header Fields Too Large",
  451: "Unavailable For Legal Reasons", 500: "Internal Server Error",
  501: "Not Implemented", 502: "Bad Gateway",
  503: "Service Unavailable", 504: "Gateway Timeout",
  505: "HTTP Version Not Supported", 506: "Variant Also Negotiates",
  507: "Insufficient Storage", 508: "Loop Detected",
  510: "Not Extended", 511: "Network Authentication Required",
};
const __ERROR_RESPONSE_MESSAGE =
  "Return value from serve handler must not be an error " +
  "response (like Response.error())";
const __wrapServiceResponse = (res, url) => {
  // Response.error() represents a Fetch network error, not an HTTP response.
  // Letting status 0 cross this seam turns it into an ordinary response and
  // makes callers continue after the target explicitly reported failure.
  if (res.type === "error" || res.status === 0) {
    throw new TypeError(__ERROR_RESPONSE_MESSAGE);
  }
  // A 101 that crossed isolates carries a target rather than a socket: the
  // pair's other end is in the isolate that answered, and the two cannot be
  // linked the way the loopback below links them. Give the caller a client
  // end the host can join to that target, on the same terms as a Durable
  // Object subrequest -- nothing binds until `accept()`, so a response
  // passed straight back out keeps the direct route to the real client.
  const bound = !res.webSocket && __responseState(res).wsTarget && res.status === 101
    ? new WebSocket(undefined, [], __responseState(res).wsTarget)
    : undefined;
  const wrapped = new Response(
    // Buffered bodies re-stream (an empty buffer still yields a
    // stream, as over real HTTP); a streaming body passes through. A
    // null-body status keeps no body at all: the hop's `""` payload must not
    // become an empty stream (or, with #159, a `content-type`).
    __nullBodyStatus(res.status)
      ? null
      : __responseState(res).bytes !== null
        ? __responseState(res).bytes : res.body,
    {
      status: res.status,
      statusText:
        res.statusText || __STATUS_TEXT[res.status] || "",
      headers: res.headers,
      webSocket: res.webSocket || bound,
      __wsTarget: __responseState(res).wsTarget,
    },
  );
  // The constructor copies headers, so seal the copy.
  __cello.$$sealHeaders(wrapped.headers);
  __cello.$$setResponseUrl(wrapped, url);
  // An upgraded pair whose both ends live in this isolate: link them
  // directly -- the host connection seam only reaches external
  // clients. Frames the handler queued before linking flush first.
  const client = wrapped.webSocket;
  if (wrapped.status === 101 && client && __wsState(client).peer) {
    const clientState = __wsState(client);
    const server = clientState.peer;
    const serverState = __wsState(server);
    clientState.loopback = server;
    serverState.loopback = client;
    for (const frame of serverState.pending.splice(0)) {
      // "send-binary" joined this queue with outbound sockets; without a case
      // of its own it fell through to the close branch and tore the pair down
      // instead of delivering the frame.
      if (frame[0] === "send")
        queueMicrotask(() => __wsHooks.dispatchMessage(client, frame[1]));
      else if (frame[0] === "send-binary")
        queueMicrotask(() => {
          const data = frame[1];
          __wsHooks.dispatchMessage(
            client,
            data instanceof ArrayBuffer ? data : data.buffer.slice(
              data.byteOffset,
              data.byteOffset + data.byteLength,
            ),
          );
        });
      else
        queueMicrotask(
          () => __wsHooks.dispatchClose(client, frame[1], frame[2], true));
    }
  }
  return wrapped;
};
const __SERVICE_REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
// Every Fetcher fetch surface rejects a redirect status in error mode, with
// or without Location (#383). The response body is released before the throw.
const __rejectRedirectError = async (response, req) => {
  if (req.redirect !== "error" || !__SERVICE_REDIRECT_STATUSES.has(response.status))
    return response;
  if (response.body !== null) {
    try { await response.body.cancel(); } catch { /* the redirect still wins */ }
  }
  throw new TypeError(
    'Received a redirect response with redirect mode set to "error".');
};
// Workerd follows up to 20 redirects, and its over-limit TypeError names the
// requests already sent (`"Too many redirects." + urls.join(", ")`).
const __MAX_REDIRECTS = 20;
const __INVALID_LOCATION_MESSAGE =
  "Invalid Location header; unable to follow redirect.";
const __ONE_TIME_BODY_MESSAGE =
  "A request with a one-time-use body (it was initialized from a stream, not " +
  "a buffer) encountered a redirect requiring the body to be retransmitted. " +
  "To avoid this error in the future, construct this request from a " +
  "buffer-like body initializer.";
// Capture the replayable request state before dispatch: a same-isolate target
// receives the Request itself and can consume or mutate it before it redirects.
const __serviceRedirectState = (req) => {
  const state = __requestState(req);
  return {
    method: req.method,
    headers: __cello.$$headerList(req.headers),
    body: req.body === null ? undefined
      : state.bytes === null ? null : state.bytes.slice(),
    signal: state.signalForSubrequests,
    cf: state.cf,
  };
};
// Shared redirect handling for every Fetcher fetch surface. The caller owns
// the first hop's response; `dispatch` sends one follow-up hop through the
// same capability (same service, stub, loaded entrypoint or globalOutbound),
// with `redirect: "manual"` so only this loop decides where to stop.
// `replay` is the request state captured before the first dispatch, or a
// function that captures it lazily when the first redirect is followed.
const __followServiceRedirect = async (
  response, req, replay, dispatch, chainDeadline,
) => {
  if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) return response;
  if (req.redirect === "error") return __rejectRedirectError(response, req);
  const location = response.headers.get("location");
  if (req.redirect === "manual" || location === null) return response;

  let replayState = replay;
  let initialized = false;
  let method;
  let body;
  let headers;
  let signal;
  let cf;
  const initializeReplay = () => {
    const state = typeof replayState === "function" ? replayState() : replayState;
    method = state.method;
    body = state.body;
    headers = new Headers(state.headers);
    signal = state.signal;
    cf = state.cf;
    initialized = true;
  };
  let current = response;
  let url = req.url;
  const visited = [url];
  let followed = 0;
  const discardCurrentBody = async () => {
    // Nobody can consume the redirect response after this branch. Cancelling
    // it releases a cross-isolate body stream instead of waiting for its idle
    // TTL.
    if (current.body !== null) {
      try { await current.body.cancel(); } catch { /* the redirect still wins */ }
    }
  };
  for (;;) {
    if (!__SERVICE_REDIRECT_STATUSES.has(current.status)) return current;
    const nextLocation = current.headers.get("location");
    if (nextLocation === null) return current;
    let nextUrl;
    try {
      const parsed = new URL(nextLocation, url);
      if (parsed.host === "" && parsed.protocol !== "file:") {
        throw new Error("redirect Location has no host");
      }
      nextUrl = parsed.href;
    } catch {
      await discardCurrentBody();
      throw new TypeError(__INVALID_LOCATION_MESSAGE);
    }
    if (followed >= __MAX_REDIRECTS) {
      await discardCurrentBody();
      throw new TypeError("Too many redirects." + visited.join(", "));
    }
    await discardCurrentBody();
    if (!initialized) initializeReplay();
    if (body === null && current.status !== 303) {
      throw new TypeError(__ONE_TIME_BODY_MESSAGE);
    }
    if ((current.status === 301 || current.status === 302) && method === "POST" ||
        current.status === 303 && method !== "GET" && method !== "HEAD") {
      method = "GET";
      body = undefined;
    } else if (body === null) {
      throw new TypeError(__ONE_TIME_BODY_MESSAGE);
    }
    // Workerd strips only Authorization when a redirect changes origin; the
    // other request headers travel to the Location unchanged.
    if (new URL(url).origin !== new URL(nextUrl).origin) {
      headers.delete("authorization");
    }
    const init = { method, headers, redirect: "manual" };
    if (body !== undefined) init.body = body;
    if (signal !== null) init.signal = signal;
    if (cf !== undefined) init.cf = cf;
    followed += 1;
    visited.push(nextUrl);
    const next = await dispatch(nextUrl, init, chainDeadline);
    __cello.$$responseState(next).redirected = true;
    current = next;
    url = nextUrl;
  }
};
// `[[services]]` binding: a Fetcher pointed at another Worker in this
// process. No identity to resolve, so it goes straight to __svc_call.
// Worker Loader (Code Mode): spawn a fresh isolate from supplied code and
// invoke its default or named entrypoint through the cross-isolate request and
// RPC paths.
// A Fetcher can cross into a loaded isolate only as this host-minted route.
// Reading properties from a Proxy is not a trustworthy brand check, so the
// metadata lives in a side table that application objects cannot forge.
const __outboundMeta = new WeakMap();
const __loaderServiceMarker = "__cello$loaderSvc";
__cello.__makeLoader = () => {
  // A name weakly caches a shared load; `load()` is anonymous. Keep the load
  // promise itself on every derived capability, including a running facet,
  // so collection cannot evict a Worker while that capability still uses it.
  const byName = new Map();
  const loaderOptions = (method, options, supportsLimits) => {
    if (options === null || options === undefined) return undefined;
    if (typeof options !== "object")
      throw new TypeError(method + "() options must be an object.");
    const extra = Object.keys(options).filter(
      (key) => key !== "props" && !(supportsLimits && key === "limits"));
    if (extra.length !== 0)
      throw new TypeError(
        method + '() does not support the option "' + extra.join('", "') +
        '".');
    return options;
  };
  // `props` cross to the loaded isolate by structured clone, on the same
  // transport that already carries the call's arguments (`__rpcOut` below).
  // JSON is the obvious alternative and it is wrong: JSON.stringify turns a
  // Map, a Set, a Date, a typed array, and a RegExp into a plain object or a
  // string and reports no error, so the callee reads a mangled value that the
  // same call's arguments would have carried intact. Encoding here, once per
  // loader API call, also rejects an unclonable value at that call rather than
  // at the first operation.
  const loaderPropsSc = (method, options) => {
    const props = loaderOptions(method, options, false)?.props;
    if (props === undefined) return undefined;
    // `lift` false: the props cross an isolate boundary, so a stub inside them
    // is a DataCloneError, exactly as a stub inside an argument of the same
    // call is.
    return __rpcOut(props, false);
  };
  const loaderEntrypointOptions = (options) => {
    options = loaderOptions("getEntrypoint", options, true);
    const props = options?.props;
    return {
      propsSc: props === undefined ? undefined : __rpcOut(props, false),
      limitsJson: JSON.stringify(options?.limits ?? null),
    };
  };
  const makeEntrypoint = (loadPromise, entrypoint, propsSc, limitsJson) => {
    const target = {
      async fetch(input, init) {
        const { id, tails } = await loadPromise;
        const { req, take } = __fetchRequest(input, init);
        take();
        const redirectState = req.redirect === "follow" ? __serviceRedirectState(req) : null;
        const fetchOnce = async (request) => {
          // The caller's signal, never the incoming request's own, as for a
          // service binding.
          const signal = __requestState(request).signalForSubrequests;
          if (signal?.aborted) throw signal.reason;
          // The verbatim header list; see the note on the outbound `fetch`.
          // The loaded worker rebuilds a `Headers` from these pairs, so a
          // repeat and its casing survive the isolate boundary.
          const headers = JSON.stringify(__cello.$$headerList(request.headers));
          const { body, streamId, cancelUpload } = await __subrequestBody(request);
          const loaded = __loader_fetch(
            id, request.url, request.method, body, headers, streamId, entrypoint,
            propsSc === undefined ? new Uint8Array() : propsSc,
            limitsJson, tails.length !== 0, signal != null);
          const dispatch = tails.length === 0 ? loaded : loaded[0];
          const response = signal
            ? __awaitCancellableDoCall(dispatch, signal)
            : dispatch;
          if (tails.length !== 0) {
            const delivery = loaded[1]
              .then((report) => JSON.parse(report))
              .then((events) => Promise.allSettled(
                tails.map((tail) => tail.tail(events))))
              .then((results) => {
                for (const result of results) {
                  if (result.status === "rejected")
                    console.error("Tail Worker failed:", result.reason);
                }
              })
              .catch((error) => console.error("Tail delivery failed:", error));
            // The loaded fetch answers before its report because the child can
            // still have waitUntil work. Keep this chain on the loader event so
            // its IoContext cannot retire and abort the report operation.
            __registerWaitUntil(delivery);
          }
          let r;
          try {
            const rawLoaded = await response;
            r = typeof rawLoaded === "string" ? JSON.parse(rawLoaded) : rawLoaded;
          } catch (error) {
            // A binding that fails before the call leaves the pump parked on
            // a write nobody reads: release the producer and the stream entry.
            if (cancelUpload !== undefined) await cancelUpload();
            throw error;
          }
          const responseBody = __hostReplyBody(r.status, r, request.method);
          // A 101 from the loaded worker carries its socket as a join target;
          // `__wrapServiceResponse` binds the caller end to it, as for a
          // Durable Object upgrade.
          return __wrapServiceResponse(
            new Response(responseBody, {
              status: r.status, headers: r.headers, __wsTarget: r.wsTarget,
            }),
            request.url);
        };
        const response = await fetchOnce(req);
        if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) return response;
        return await __followServiceRedirect(response, req, redirectState,
          (url, nextInit) => fetchOnce(new Request(url, nextInit)));
      },
    };
    // Both the default and named entrypoints expose RPC: property access is a
    // callable pipeline node dispatched via __loader_rpc to that entrypoint in
    // the loaded worker (default -> the "default" export, which
    // register_entrypoints registers like any other). fetch stays on the
    // target. Only single-method calls are supported for now.
    const session = {
      get: () => Promise.reject(new Error(
        "Awaitable properties on loaded workers are not supported yet.")),
      call: (path, args) => (async () => {
        if (path.length !== 1)
          throw new Error(
            "Pipelined property paths on loaded workers are not supported " +
            "yet.");
        const { id } = await loadPromise;
        return __rpcDes(
          await __loader_rpc(id, entrypoint, path[0], __rpcOut(args, false),
            propsSc, limitsJson));
      })(),
    };
    return new Proxy(target, {
      get: (base, prop) => {
        if (prop === "then") return undefined;
        if (Reflect.has(base, prop)) return Reflect.get(base, prop);
        if (typeof prop !== "string") return undefined;
        return __makeNode(session, [prop], null);
      },
    });
  };
  // The load promise is the shared lifetime, retained by stubs, entrypoints,
  // classes, and running facets. Finalizing only the original stub can evict
  // a Worker that one of its derived capabilities still uses.
  const finalizer = new FinalizationRegistry(({ id, name, ref }) => {
    if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
    if (id !== undefined) __loader_drop(id);
  });
  const track = (loadPromise, name, ref) => {
    // Register before settlement, so failed loads also release their names.
    const held = { id: undefined, name, ref };
    finalizer.register(loadPromise, held, loadPromise);
    loadPromise.then(({ id }) => { held.id = id; }, () => {});
    return loadPromise;
  };
  const makeStub = (loadPromise, name, ref) => {
    const drop = () => {
      if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
      finalizer.unregister(loadPromise);
      loadPromise.then(({ id }) => __loader_drop(id), () => {});
    };
    const stub = {
      getEntrypoint(name = null, options = {}) {
        const { propsSc, limitsJson } = loaderEntrypointOptions(options);
        return makeEntrypoint(
          loadPromise, name === null ? "default" : String(name),
          propsSc, limitsJson);
      },
      getDurableObjectClass(name = null, options = {}) {
        return __makeDurableObjectClass(
          loadPromise, name, loaderPropsSc("getDurableObjectClass", options));
      },
      dispose: drop,
    };
    if (typeof Symbol.dispose === "symbol") stub[Symbol.dispose] = drop;
    return stub;
  };
  // JSON.stringify silently drops binary values, so each non-string module --
  // an explicit module shape such as `{ wasm: bytes }` -- is normalized
  // first. JavaScript modules become plain strings, and wasm moves into a
  // side-band `[name, Uint8Array]` list so multi-MB blobs never take a
  // base64/JSON round-trip.
  const toBytes = (v) => __hostChunk(
    v, "a module's wasm bytes must be an ArrayBuffer or a typed array");
  const moduleKinds = [
    "js", "cjs", "py", "text", "data", "json", "wasm",
  ];
  const encodeLoaderEnv = (value) => {
    if (value === undefined || value === null)
      return { env: undefined, envRoutes: [] };
    const envRoutes = [];
    const seen = new Map();
    const project = (v) => {
      if (v === null ||
          (typeof v !== "object" && typeof v !== "function")) return v;
      const cached = seen.get(v);
      if (cached !== undefined) return cached;
      const route = __weakGet(__outboundMeta, v);
      if (route !== undefined) {
        const marker = { [__loaderServiceMarker]: envRoutes.length };
        seen.set(v, marker);
        envRoutes.push([
          route.script,
          route.entrypoint,
          route.propsSc ?? (route.props === undefined
            ? new Uint8Array() : __rpcOut(route.props, false)),
        ]);
        return marker;
      }
      if (Object.prototype.hasOwnProperty.call(v, __loaderServiceMarker))
        throw new DOMException(
          `Worker Loader env contains the reserved key ` +
          `${JSON.stringify(__loaderServiceMarker)}.`,
          "DataCloneError");
      if (typeof v === "function" || v instanceof __cf.RpcTarget ||
          __weakHas(__stubMeta, v) || __do_is_stub(v))
        throw new DOMException(
          "Worker Loader env supports only Service Binding capabilities.",
          "DataCloneError");
      if (v instanceof Map) {
        const out = new Map();
        seen.set(v, out);
        for (const [key, item] of v) out.set(project(key), project(item));
        return out;
      }
      if (v instanceof Set) {
        const out = new Set();
        seen.set(v, out);
        for (const item of v) out.add(project(item));
        return out;
      }
      const proto = Object.getPrototypeOf(v);
      if (!Array.isArray(v) && proto !== Object.prototype && proto !== null)
        return v;
      const out = Array.isArray(v) ? [] : {};
      seen.set(v, out);
      for (const key of Object.keys(v)) out[key] = project(v[key]);
      return out;
    };
    return { env: __sc_encode(project(value)), envRoutes };
  };
  const encodeModules = (c) => {
    if (c === null || typeof c !== "object" || c.modules === null
        || typeof c.modules !== "object")
      return { config: c, wasm: [], outbound: undefined, tails: [] };
    // workerd requires the date, and names the missing value as it does.
    if (typeof c.compatibilityDate !== "string")
      throw new Error(`Invalid compatibility date: ${c.compatibilityDate}`);
    const modules = Object.create(null);
    const wasm = [];
    const explicitModules = Object.create(null);
    for (const [name, value] of Object.entries(c.modules)) {
      const wrapped = value !== null && typeof value === "object" ? value : {};
      const explicitKinds = moduleKinds.filter((kind) =>
        Object.prototype.hasOwnProperty.call(wrapped, kind)
      );
      // An object is a module shape with one kind, as in workerd; bare bytes
      // are not a module.
      if (value !== null && typeof value === "object" &&
          !(value instanceof WebAssembly.Module) && explicitKinds.length !== 1)
        throw new TypeError(
          "Each module must contain exactly one of 'js', 'cjs', 'text', " +
          `'data', 'json', 'py', or 'wasm'. Module '${name}' contained ` +
          `${explicitKinds.length} properties.`);
      const kind = explicitKinds[0];
      if (kind === "js" || kind === "cjs" || kind === "text" || kind === "py") {
        const source = wrapped[kind];
        if (typeof source !== "string")
          throw new TypeError(
            `Worker Loader module ${JSON.stringify(name)} field ` +
            `${JSON.stringify(kind)} must be a string.`);
        modules[name] = source;
        explicitModules[name] = kind;
        continue;
      }
      if (kind === "json") {
        const serialized = JSON.stringify(wrapped.json);
        if (typeof serialized !== "string")
          throw new TypeError(
            `Worker Loader module ${JSON.stringify(name)} field "json" ` +
            "must be JSON-serializable.");
        modules[name] = serialized;
        explicitModules[name] = kind;
        continue;
      }
      const bytes = kind === "wasm" ? toBytes(wrapped.wasm)
        : kind === "data"
          ? __hostChunk(wrapped.data,
              "a module's data must be an ArrayBuffer or a typed array")
          : null;
      if (bytes !== null) {
        wasm.push([name, bytes]);
        explicitModules[name] = kind;
      } else modules[name] = value;
    }
    let outbound;
    let outboundProps;
    if (Object.prototype.hasOwnProperty.call(c, "globalOutbound")) {
      if (c.globalOutbound === undefined) {
        outbound = undefined;
      } else if (c.globalOutbound === null) {
        outbound = null;
      } else {
        const meta = __weakGet(__outboundMeta, c.globalOutbound);
        if (meta === undefined)
          throw new TypeError("globalOutbound must be a Fetcher or null.");
        // JSON carries only the host-minted route. Props use V8 structured
        // clone bytes, so their types and the cross-isolate clone boundary
        // match the other parameterized ctx.exports transports.
        outboundProps = meta.propsSc ?? (meta.props === undefined
          ? new Uint8Array()
          : __rpcOut(meta.props, false));
        outbound = JSON.stringify({
          script: meta.script,
          entrypoint: meta.entrypoint,
        });
      }
    }
    const { env, envRoutes } = encodeLoaderEnv(c.env);
    let tails = [];
    if (Object.prototype.hasOwnProperty.call(c, "tails")) {
      if (!Array.isArray(c.tails))
        throw new TypeError("tails must be an array of Fetchers.");
      tails = c.tails.map((tail) => {
        if (!__weakHas(__outboundMeta, tail))
          throw new TypeError("tails must be an array of Fetchers.");
        return tail;
      });
    }
    const {
      globalOutbound: _globalOutbound,
      env: _env,
      tails: _tails,
      __celloExplicitModules: _ignoredExplicitModules,
      ...rest
    } = c;
    const config = { ...rest, modules };
    return {
      config, wasm, outbound, outboundProps,
      env, envRoutes, tails, explicit: JSON.stringify(explicitModules),
    };
  };
  // getCode is deferred into a microtask so a throw (or async getCode)
  // surfaces as a rejection when the worker is first used, not at get()/load().
  const loadFrom = (getCode) =>
    Promise.resolve().then(getCode)
      .then((c) => {
        const {
          config, wasm, outbound, outboundProps, env, envRoutes, tails,
          explicit,
        } = encodeModules(c);
        const id = __loader_load(
          JSON.stringify(config), wasm, outbound, outboundProps, env,
          envRoutes, tails.length !== 0, explicit);
        return { id, tails };
      });
  return {
    load(code) { return makeStub(track(loadFrom(() => code))); },
    get(name, getCode) {
      let ref = byName.get(name);
      let loadPromise = ref?.deref();
      if (loadPromise === undefined) {
        loadPromise = loadFrom(getCode);
        ref = new WeakRef(loadPromise);
        byName.set(name, ref);
        track(loadPromise, name, ref);
      }
      return makeStub(loadPromise, name, ref);
    },
  };
};

// Each service stub's own `fetch`, keyed by the stub a Worker holds: the
// interface's `fetch` and `connect` live on `ServiceStub.prototype` and read
// it, so both stub kinds share one implementation surface (#259).
const __serviceStubFetchers = new __primWeakMap();
const __makeServiceBinding = __cello.__makeServiceBinding =
  (script, entrypoint = null, propsSc = undefined) => {
  const target = {
  async fetch(input, init) {
    const { req, take } = __fetchRequest(input, init);
    take();
    const redirectState = req.redirect === "follow" ? __serviceRedirectState(req) : null;
    const fetchOnce = async (request) => {
      const signal = __requestState(request).signalForSubrequests;
      if (signal?.aborted) throw signal.reason;
      // A stream body advertises its length the way the HTTP layer
      // would: known length -> Content-Length, unknown -> chunked.
      if (__requestState(request).bytes === null &&
          !request.headers.has("content-length") &&
          !request.headers.has("transfer-encoding")) {
        const length = __cello.$$readableState(request.body).expectedLength;
        if (length === undefined)
          request.headers.set("transfer-encoding", "chunked");
        else request.headers.set("content-length", String(length));
      }
      // Fast path: the target is this same script, so its handler lives in
      // this isolate. Skip the op + pool-thread hop and call it directly,
      // inside its own event so the target's waitUntil does not attach to
      // the caller's. Cross-script targets still need their own isolate.
      if (script === __cell.script && entrypoint !== null &&
          propsSc === undefined) {
        // The same-isolate fast path never reaches __svc_call, so it spends
        // the subrequest budget here before any dispatch.
        __charge_subrequest();
        // Mirror __dispatchTo: the target sees a fresh incoming signal,
        // aborted with "The client has disconnected" when the caller
        // abandons the call or cancels the response body; the caller's
        // own signal races the dispatch so an abandoned call rejects
        // immediately instead of pinning on a hung target.
        const requestController = new AbortController();
        const dispatch = __dispatchEntrypointFetch(
          entrypoint,
          new Request(request, {
            signal: requestController.signal,
            __celloIncomingSignal: true,
            // The target's view of a service-binding call is an incoming
            // request: its headers are immutable, as on HTTP ingress (#169),
            // and it always redirects manually regardless of the caller's mode.
            [__INCOMING]: true,
            redirect: "manual",
          }));
        const response = signal
          ? await __raceCallerAbort(dispatch, signal, () =>
              requestController.abort(
                new Error("The client has disconnected")))
          : await dispatch;
        __attachResponseRequestCancellation(
          response, requestController, true);
        return __wrapServiceResponse(response, request.url);
      }
      if (script === __cell.script && entrypoint === null &&
          typeof __cell.selfFetch === "function") {
        __charge_subrequest();
        if (__cell.svcDepth >= 8)
          throw new Error(
            "Service binding recursion limit exceeded (8)");
        __cell.svcDepth = (__cell.svcDepth || 0) + 1;
        const ctx = __beginEvent();
        // The sub-dispatch runs under the caller's context, so stubs and
        // streams its handler revives register into the live invocation
        // and stay usable (a fresh never-live scope would dispose them
        // on arrival). They die with the caller, like its own; a caller
        // past its end still takes the dead path through __ctxAdopt.
        const callerCtx = __ctxNow();
        try {
          return __wrapServiceResponse(
            await __ctxRun(callerCtx,
              () => __cell.selfFetch(
                new Request(request, { redirect: "manual", [__INCOMING]: true }),
                __cell.env, ctx)),
            request.url);
        } finally {
          __cell.svcDepth--;
          __endEvent();
        }
      }
      // The verbatim header list; see the note on the outbound `fetch`. The
      // target isolate rebuilds a `Headers` from these pairs, so a repeat and
      // its casing survive the crossing.
      const headers = JSON.stringify(__cello.$$headerList(request.headers));
      // Cross-isolate calls carry exact bytes. A host-backed stream transfers
      // its one source to the target, and another stream uses the byte fallback.
      const { body, streamId, cancelUpload } = await __subrequestBody(request);
      let r;
      try {
        const rawSvc = await (signal
          ? __awaitCancellableDoCall(
            __svc_call_cancellable(
              script, request.url, request.method, body, headers, streamId,
              entrypoint, propsSc),
            signal)
          : __svc_call(
            script, request.url, request.method, body, headers, streamId,
            entrypoint, propsSc));
        r = typeof rawSvc === "string" ? JSON.parse(rawSvc) : rawSvc;
      } catch (error) {
        // A binding that fails before the call leaves the pump parked on a
        // write nobody reads: release the producer and the stream entry.
        if (cancelUpload !== undefined) await cancelUpload();
        throw error;
      }
      const responseBody = __hostReplyBody(r.status, r, request.method);
      return __wrapServiceResponse(
        new Response(responseBody, {
          status: r.status, headers: r.headers, __wsTarget: r.wsTarget,
        }),
        request.url);
    };
    const response = await fetchOnce(req);
    if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) return response;
    return await __followServiceRedirect(response, req, redirectState,
      (url, nextInit) => fetchOnce(new Request(url, nextInit)));
  },
  };
  // Workerd's test-visible Fetcher.scheduled(): invoke the target's
  // scheduled handler and report the outcome. It is installed only when the
  // experimental service_binding_extra_handlers flag is set; otherwise the
  // binding's wildcard RPC node supplies the method surface, as workerd does.
  if (__cell.compat?.serviceBindingExtraHandlers) {
  target.scheduled = function scheduled(options = {}) {
    let cancelScheduled = null;
    const run = async () => {
      if (script !== __cell.script || entrypoint !== null ||
          typeof __cell.selfScheduled !== "function")
        throw new Error(
          "scheduled() is only implemented for same-script service " +
          "bindings whose target has a scheduled handler");
      let noRetry = false;
      const ctrl = {
        scheduledTime: options.scheduledTime === undefined
          ? Date.now() : Number(options.scheduledTime),
        cron: options.cron === undefined ? "" : String(options.cron),
        noRetry() { noRetry = true; },
      };
      const ctxId = __ctxNext();
      const ctx = __beginEvent();
      let eventEnded = false;
      const endEvent = () => {
        if (eventEnded) return null;
        eventEnded = true;
        return __endEvent();
      };
      cancelScheduled = () => {
        const error = new DOMException(
          "The scheduled() call was canceled because its promise was disposed.",
          "AbortError");
        __ctxAbort(ctxId, error);
        endEvent();
      };
      let result;
      try {
        result = __ctxRun(ctxId, () =>
          __cell.selfScheduled(ctrl, __cell.env, ctx));
      } catch (error) {
        endEvent();
        __ctxEnd(ctxId);
        throw error;
      }
      try {
        await result;
        const drain = endEvent();
        // scheduled() reports the event outcome, so it cannot return while the
        // work that defines that event is still pending. Fetch replies differ:
        // a streamed response can depend on waitUntil work and must return first.
        if (drain !== null) await drain;
        return { outcome: "ok", noRetry };
      } catch (error) {
        const drain = endEvent();
        if (drain !== null) await drain;
        throw error;
      } finally {
        __ctxEnd(ctxId);
      }
    };
    const raw = run();
    if (!__rpcDisposeCancelsCall()) return raw;
    let state = 0; // 0 pending, 1 fulfilled, 2 rejected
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
        if (!disposed) resolveOuter(value);
      },
      (error) => {
        state = 2;
        if (!disposed) rejectOuter(error);
      },
    );
    const dispose = () => {
      if (disposed) return;
      disposed = true;
      if (state !== 0) return;
      outer.catch(() => {});
      const cancelNow = cancelScheduled;
      cancelScheduled = null;
      if (cancelNow !== null) {
        try { cancelNow(); } catch {}
      }
      rejectOuter(new DOMException(
        "The scheduled() call was canceled because its promise was disposed.",
        "AbortError"));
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
  }
  // An omitted entrypoint selects the module's default export, which may be a
  // WorkerEntrypoint or an object handler. `entrypoint = "Name"` selects that
  // named class. Any property other than a reserved Fetcher method is an
  // awaitable/callable pipeline node: awaiting
  // resolves the property remotely (a property-GET wire op), calling
  // invokes it, and deeper access extends the path, resolved on the
  // receiver side in one op. Same-script dispatch stays in this
  // isolate, so stub-able values may cross. A property path rooted
  // directly at the binding is context-free (ctx null): awaiting it
  // starts a fresh session, as in Workerd.
  const rpcEntrypoint = entrypoint === null ? "default" : entrypoint;
  const session = __entrypointSession(
    rpcEntrypoint, script === __cell.script, script, undefined, propsSc);
  const binding = new Proxy(target, {
    getPrototypeOf: () => __cf.ServiceStub.prototype,
    get: (base, prop) => {
    if (prop === "then") return undefined; // a stub is not a thenable
    if (Reflect.has(base, prop)) return Reflect.get(base, prop);
    if (typeof prop !== "string") return undefined;
    // Workerd's test hook: the named method as a callable handle,
    // resolved -- and refused -- on the receiver side.
    if (prop === "getRpcMethodForTestOnly")
      return (name) => __makeNode(session, [String(name)], null);
    return __makeNode(session, [prop], null);
  }});
  __weakSet(__outboundMeta, binding, { script, entrypoint, propsSc });
  // The interface's own `fetch` reads this, so a Worker that reaches the
  // member through `ServiceStub.prototype` gets the same request as through
  // the binding itself (#259).
  __weakSet(__serviceStubFetchers, binding, (input, init) =>
    target.fetch(input, init));
  return binding;
};

// Copy loader-supplied strings into `process.env` without installing the
// loader env itself. `build_env` runs after the user module evaluates, when
// `__installLoaderEnv` installs `__cell.env` too; this entry runs before
// evaluation so module-scope reads agree with the handler's `env`. The copy
// follows the same compat gate `populate_process_env` checks, carries only
// string entries, and never carries the reserved host-owned name
// (denoland/celld#296).
__cello.__installLoaderProcessEnv = (bytes, reservedName) => {
  const env = __sc_decode(bytes);
  if (env === null || typeof env !== "object") return;
  if (__cello.__cell.compat?.nodejsProcessEnv &&
      __cello.__processGlobal && __cello.__processGlobal.env) {
    for (const key of Object.keys(env)) {
      if (key === reservedName) continue;
      // `__proto__` assigns through the prototype setter and would
      // re-prototype `process.env`; `constructor`/`prototype` would shadow
      // the inherited members. None of them is a real variable.
      if (key === "__proto__" || key === "constructor" || key === "prototype") continue;
      const value = env[key];
      if (typeof value === "string") __cello.__processGlobal.env[key] = value;
    }
  }
};

__cello.__installLoaderEnv = (bytes, routes) => {
  const env = __sc_decode(bytes);
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    const routeIndex = Object.prototype.hasOwnProperty.call(
        v, __loaderServiceMarker) ? v[__loaderServiceMarker] : undefined;
    if (Number.isSafeInteger(routeIndex) && routeIndex >= 0) {
      // Rust supplies flat [script, entrypoint, props] triples, and the marker
      // stores the triple index rather than an offset into that array.
      const routeOffset = routeIndex * 3;
      if (!Number.isSafeInteger(routeOffset) || routeOffset + 2 >= routes.length)
        throw new DOMException(
          "Worker Loader env contains an invalid capability.",
          "DataCloneError");
      return __makeServiceBinding(
        routes[routeOffset], routes[routeOffset + 1], routes[routeOffset + 2]);
    }
    if (seen.has(v)) return v;
    seen.add(v);
    if (v instanceof Map) {
      const entries = [...v];
      v.clear();
      for (const [key, item] of entries) v.set(revive(key), revive(item));
      return v;
    }
    if (v instanceof Set) {
      const items = [...v];
      v.clear();
      for (const item of items) v.add(revive(item));
      return v;
    }
    if (Array.isArray(v) || Object.getPrototypeOf(v) === Object.prototype ||
        Object.getPrototypeOf(v) === null)
      for (const key of Object.keys(v)) v[key] = revive(v[key]);
    return v;
  };
  Object.assign(__cell.env, revive(env));
  // The host value wins over anything the loader's props smuggled in: the
  // node identity names where this isolate runs, and a loaded Worker that
  // could set it could report any region it likes (denoland/celld#219).
  // `__cell.node` is the same internal routing identity `build_env`
  // installs from, so this re-assertion cannot drift from it. Isolates the
  // host built without an identity (dynamic Workers) keep what the loader
  // passed: they run wherever their loader runs, so its value is already
  // the honest one.
  if (__cello.__cell.node !== undefined && __cello.__cell.node !== "") {
    __cell.env[__cello.__nodeIdentityEnv] = __cello.__cell.node;
  }
  // Handler-time parity for the pre-evaluation copy: the same strings land
  // in `process.env` after `__cell.env` installs.
  __cello.__installLoaderProcessEnv(bytes, __cello.__nodeIdentityEnv);
};
// RPC marshalling: V8 structured clone (Workerd js-rpc semantics), so
// undefined, Date, Map, Set, BigInt, typed arrays, and cycles survive.
// A value V8 cannot clone throws DataCloneError, as in Workerd.
//
// The envelope's first byte tags the payload. 0xff (the clone version
// header) = plain clone, decoded as-is. 0x01 = clone of a lifted tree in
// which RpcTarget instances, functions, and Durable Object stubs were
// replaced by stub markers; the lift runs only after a plain clone
// already threw. A projection walk happens first because V8 silently erases
// custom and null prototypes. 0x02 = a lifted tree carrying only by-value
// host types (Blob/File, Headers,
// Request/Response) and no capabilities -- decoded like 0x01, but a
// reply so tagged does not root its callee context. 0x00 = clone of
// [error, ownProps] -- a callee exception crossing as a real Error.
const __dataCloneError = (error) => new DOMException(
  String(error && error.message || error), "DataCloneError");
const __rpcUnsupportedType = (value) => new DOMException(
  'Could not serialize object of type "' +
  (__util_constructor_name(value) || "Object") +
  '". This type does not support serialization.',
  "DataCloneError");
// V8 clones a user-class instance and a null-prototype object as plain data,
// but Workerd refuses both over RPC. Project the value graph before V8 can
// erase that distinction. The projection also snapshots enumerable getters,
// so validation and serialization cannot invoke one getter twice. Native
// clone types and RPC host types keep their own serializers.
const __rpcProject = (value) => {
  const seen = new __primMap();
  const originals = new __primWeakMap();
  // A host value (a signal, Request/Response/Headers/Blob, a stream, a stub)
  // must take the lift path. It used to force that by carrying an enumerable
  // function brand, which made the plain V8 clone throw; with the state in
  // private slots the clone would flatten it to `{}` instead, so the
  // projection says outright that the graph is not plain data.
  let liftable = false;
  const set = (target, key, value) => __primDefineProp(target, key, {
    value, enumerable: true, configurable: true, writable: true,
  });
  const project = (v) => {
    if (v === null || (typeof v !== "object" && typeof v !== "function"))
      return v;
    const cached = __mapGet(seen, v);
    if (cached !== undefined) return cached;
    // Only the interfaces whose state is entirely private can reach the clone
    // as `{}`: everything else below keeps enough function-valued own state
    // that V8 refuses it (a stub Proxy), which selects the lift path on its
    // own. A stream used to qualify too -- its source, controller and reader
    // were own fields -- so it is listed here now that they live in the
    // private state (#170).
    const privateStateHost =
      v instanceof Headers || v instanceof Blob || v instanceof Request ||
      v instanceof Response || v instanceof AbortSignal ||
      v instanceof ReadableStream || v instanceof WritableStream ||
      (typeof CryptoKey !== "undefined" && v instanceof CryptoKey);
    if (typeof v === "function" || v instanceof __cf.RpcTarget ||
        __weakHas(__stubMeta, v) || __weakHas(__svcMeta, v) || __do_is_stub(v) ||
        privateStateHost ||
        v instanceof Date || v instanceof RegExp || v instanceof Error ||
        v instanceof ArrayBuffer || ArrayBuffer.isView(v) ||
        (typeof SharedArrayBuffer !== "undefined" &&
          v instanceof SharedArrayBuffer) ||
        (typeof WebAssembly !== "undefined" &&
          v instanceof WebAssembly.Module) ||
        __util_proxy_details(v) !== undefined) {
      if (privateStateHost) liftable = true;
      return v;
    }
    if (v instanceof __primMap) {
      const out = new __primMap();
      __mapSet(seen, v, out);
      for (const [key, entry] of v) {
        __mapSet(out, project(key), project(entry));
      }
      return out;
    }
    if (v instanceof __primSet) {
      const out = new __primSet();
      __mapSet(seen, v, out);
      for (const entry of v) __setAdd(out, project(entry));
      return out;
    }
    if (__primArrayIsArray(v)) {
      const out = new Array(v.length);
      __mapSet(seen, v, out);
      __weakSet(originals, out, v);
      const keys = __primObjectKeys(v);
      for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        set(out, key, project(v[key]));
      }
      return out;
    }
    if (__primGetProto(v) !== Object.prototype)
      throw __rpcUnsupportedType(v);
    const out = {};
    __mapSet(seen, v, out);
    __weakSet(originals, out, v);
    const keys = __primObjectKeys(v);
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      set(out, key, project(v[key]));
    }
    return out;
  };
  return { tree: project(value), originals, liftable };
};
