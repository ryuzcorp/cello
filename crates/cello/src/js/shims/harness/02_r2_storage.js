class R2Bucket {
  constructor(token, binding, bucketName) {
    if (token !== __r2Create) throw new TypeError("Illegal constructor");
    __weakSet(__r2BucketStates, this, { binding, bucketName });
  }
  #state() {
    const state = __weakGet(__r2BucketStates, this);
    if (state === undefined) throw new TypeError("Illegal invocation");
    return state;
  }
  async head(key) {
    const { binding, bucketName } = this.#state();
    const name = __r2Key(binding, "head", key);
    const r = JSON.parse(await __r2_head(bucketName, name));
    return r.state === "miss" ? null : __r2Object(r.object);
  }
  async get(key, options) {
    const { binding, bucketName } = this.#state();
    const name = __r2Key(binding, "get", key);
    const o = __bindingOptions(options, "get", "R2Bucket", 2, "GetOptions");
    if (o.ssecKey !== undefined) {
      __r2Reject(binding, "get(ssecKey)", "cello has no customer-key encryption");
    }
    const request = {
      range: __r2Range(binding, o.range),
      onlyIf: __r2OnlyIf(o.onlyIf),
    };
    const r = JSON.parse(await __r2_get(bucketName, name, JSON.stringify(request)));
    if (r.state === "miss") return null;
    // A refused `onlyIf` answers the object without its body, which is how
    // a caller tells "not modified" from "not there".
    if (r.state === "unmet") return __r2Object(r.object);
    return __r2Object(r.object, new CelloHttpBodyStream(r.streamId));
  }
  async put(key, value, options) {
    const { binding, bucketName } = this.#state();
    const name = __r2Key(binding, "put", key);
    const write = __r2WriteOptions(
      binding,
      "put",
      __bindingOptions(options, "put", "R2Bucket", 3, "PutOptions"),
    );
    const body = await __r2Value(binding, value);
    const r = body instanceof Uint8Array
      ? JSON.parse(await __r2_put(bucketName, name, body, JSON.stringify(write)))
      : await __r2PutStream(bucketName, name, body, write);
    // R2 answers a refused `onlyIf` with `null` rather than throwing.
    return r.stored ? __r2Object(r.object) : null;
  }
  async delete(keys) {
    const { binding, bucketName } = this.#state();
    const list = (Array.isArray(keys) ? keys : [keys]).map((key) =>
      __r2Key(binding, "delete", key)
    );
    if (list.length > 1000) {
      throw new Error(
        `R2 delete (binding ${binding}) takes at most 1000 keys, not ${list.length}`,
      );
    }
    if (list.length) await __r2_delete(bucketName, JSON.stringify(list));
  }
  async list(options) {
    const { binding, bucketName } = this.#state();
    const o = __bindingOptions(options, "list", "R2Bucket", 1, "ListOptions");
    // `limit` is an int: a non-finite value is 0, a fractional one truncates,
    // and R2's MaxKeys rule refuses a page bound that converts to zero or is
    // over 1000. Only -1 is R2's "use the default page" sentinel -- workerd
    // answers the 1000-key default page for it and refuses every other
    // negative -- and an absent one is that same page.
    let limit = 0;
    if (o.limit !== undefined) {
      const requested = __boundInt32(o.limit);
      if (requested === 0 || requested > 1000 || requested < -1) {
        throw __r2Failure(
          "list",
          "MaxKeys params must be positive integer <= 1000.",
          10022,
        );
      }
      limit = requested > 0 ? requested : 0;
    }
    const include = o.include === undefined ? [] : o.include;
    if (!Array.isArray(include)) throw __boundFieldType("include", "Array");
    for (const entry of include) {
      if (!["httpMetadata", "customMetadata"].includes(entry)) {
        __r2Reject(binding, "list(include)", `${entry} is not an R2 listing extra`);
      }
    }
    const request = {
      prefix: __boundStringField(o, "prefix", "string", ""),
      cursor: __boundStringField(o, "cursor", "string", null),
      startAfter: __boundStringField(o, "startAfter", "string", null),
      limit: limit > 0 ? limit : 0,
      delimiter: __boundStringField(o, "delimiter", "string", null),
      include: include.length > 0,
    };
    const r = JSON.parse(await __r2_list(bucketName, JSON.stringify(request)));
    // A cursor this node did not issue is not a listing position. R2 answers
    // the empty page for one and Cello holds to the same answer; restarting
    // from the first page instead would loop a paginating client forever.
    if (r.cursor_error !== undefined) {
      return {
        objects: [], truncated: false, delimitedPrefixes: [], cursor: undefined,
      };
    }
    const objects = r.objects.map((object) => {
      // A listing carries the extras it was asked for and nothing else,
      // so a caller cannot mistake an empty map for an empty object.
      if (!include.includes("httpMetadata")) object.http = {};
      if (!include.includes("customMetadata")) object.custom = {};
      return __r2Object(object);
    });
    // Workerd's `R2Objects` carries every member: `cursor` is present and
    // undefined on a complete listing, and callers test `truncated` before
    // reading it.
    return {
      objects,
      truncated: r.truncated,
      delimitedPrefixes: r.prefixes,
      cursor: r.truncated && r.cursor ? r.cursor : undefined,
    };
  }
  async createMultipartUpload(key, options) {
    const { binding, bucketName } = this.#state();
    const name = __r2Key(binding, "createMultipartUpload", key);
    const write = __r2WriteOptions(
      binding,
      "createMultipartUpload",
      __bindingOptions(
        options, "createMultipartUpload", "R2Bucket", 2, "MultipartOptions",
      ),
    );
    if (write.onlyIf) {
      __r2Reject(
        binding,
        "createMultipartUpload(onlyIf)",
        "a multipart completion takes no precondition",
      );
    }
    // R2 takes a checksum on `put`, which sees the whole body, and not on a
    // multipart upload, which never does.
    for (const name of Object.keys(write.verify)) {
      __r2Reject(binding, `createMultipartUpload(${name})`, "R2 takes a checksum on `put`");
    }
    const uploadId = await __r2_mp_begin(bucketName, name, JSON.stringify(write));
    return __r2Multipart(binding, bucketName, name, {
      value: uploadId,
      host: Promise.resolve(Number(uploadId)),
    });
  }
  // R2 hands back a handle without checking it; so does this, and the
  // first method that uses it says whether the upload is still open.
  resumeMultipartUpload(key, uploadId) {
    const { binding, bucketName } = this.#state();
    const name = __r2Key(binding, "resumeMultipartUpload", key);
    const id = String(uploadId);
    const host = __r2_mp_resume(bucketName, name, id).then(Number);
    // A handle nobody uses must not become an unhandled rejection; the
    // first method that awaits `host` still sees the failure.
    host.catch(() => {});
    return __r2Multipart(binding, bucketName, name, { value: id, host });
  }
}
__webidlTag(R2Bucket, "R2Bucket");
__webidlPrototype(R2Bucket);
__nativeMethodArities(R2Bucket);
globalThis.R2Bucket = R2Bucket;
// Brand for the clone codec: a bucket minted by the host, never a forged one.
__cello.$$isR2Bucket = (value) => __weakGet(__r2BucketStates, value) !== undefined;
__cello.__makeR2Bucket = (binding, bucketName) =>
  new R2Bucket(__r2Create, binding, bucketName);
// A host timer op resolves once, so an interval arms a new one after every
// round. Workerd hands back a `Timeout` object: its primitive value is the
// handle's numeric id, `refresh` re-arms it with a fresh id, and
// `clearTimeout`/`clearInterval` take the object, so ids never leave the
// runtime. The armed op is remembered per handle, and a resolve from an op
// that is no longer the armed one is a cancelled round: the op still
// settles, but the callback does not run.
const __invalidTimerCallback = (callback) => {
  const type = typeof callback;
  let received;
  if (callback === null) received = "Received null";
  else if (callback === undefined) received = "Received undefined";
  else if (type === "object")
    received = "Received an instance of " +
      (callback.constructor?.name || "Object");
  else if (type === "string") received = `Received type string ('${callback}')`;
  else if (type === "number") received = `Received type number (${callback})`;
  else if (type === "boolean") received = `Received type boolean (${callback})`;
  else if (type === "bigint") received = `Received type bigint (${callback}n)`;
  else if (type === "symbol") received = `Received type symbol (${String(callback)})`;
  else received = "Received type " + type;
  return new TypeError(
    'The "callback" argument must be of type function. ' + received);
};
// Numeric ids back to their handle, so `clearTimeout(Number(handle))` cancels
// as workerd does (a bundle that persists or does arithmetic on the handle
// loses the object but keeps the id).
const __timerHandles = new Map();
// #268: while a nested section is open, the enclosing body's own task
// continuations wait. A timer or subrequest started at a shallower section
// fires only after the sections nested inside it drain; the section owner's
// own continuations run in their own section, so they never wait for
// themselves. Microtasks and storage complete freely, and a timer or
// subrequest started with no cell event does not hold at all.
//
// The capture runs where the body schedules the work; the wait runs where
// the work completes. A depth alone would do if the body were still parked,
// but a section outlives the body's return through the drain, so the wait
// consults the section records the open sections recorded.
// Which body a timer or subrequest belongs to, by async context. A body
// records its own section when it starts, and the record rides the body's
// continuations, so a schedule after an `await` still names the scheduling
// body rather than whatever depth happens to be open then. `__currentActorScope`
// cannot do this: a block body runs under the gate's context, not the
// event's, so the event stack does not name it.
const __holdKey = Symbol("cello.hold");
 // Isolate-wide count of open nested sections, consulted at completion
 // time: the capture cannot know whether a section will open before the
 // work lands, so it never bails out here.
 let __openSectionCount = 0;
 const __captureNestedHold = () => {
   const frame = __als_get();
   const entered = frame === undefined ? undefined : frame.get(__holdKey);
   if (entered !== undefined) return entered;
   // Frameless work resolves at completion time, when openness is known: a
   // capture cannot know whether a section will open before the work lands,
   // so pre-armed timers and subrequests must not bail out here. Handler
   // work runs in no body and names no section, so the wait covers every
   // open section of its state.
  const scope = __currentActorScope();
  if (scope === "") return undefined;
  const state = __cell.instances[scope]?.__celloState;
  if (state === undefined || state === null) return undefined;
  return { state, section: undefined };
 };
// Whether `record` is nested inside `ancestor`, through any number of
// levels: a section holds only the waits scheduled in the sections above
// it, never a later sibling, which merely reserved a deeper number without
// being enclosed (#278).
const __isNestedSection = (record, ancestor) => {
  let current = record.parent;
  while (current !== null) {
    if (current === ancestor) return true;
    current = current.parent;
  }
  return false;
};
 // A section releases once it settled and every timer it held has fired.
 // Called wherever the settled flag flips and wherever a held fire lands,
 // so whichever comes last opens the gate for the enclosing scope (#282).
 const __maybeResolveRelease = (record) => {
   if (record.settledFlag && record.pendingFires === 0) record.resolveRelease();
 };
 const __holdNestedSections = (hold) => {
   // The zero path: no section is open anywhere in the isolate, so nothing
   // can be waiting. This is the completion-time fast path that keeps the
   // no-nesting fetch cheap.
   if (__openSectionCount === 0) return Promise.resolve();
   if (hold === undefined) return Promise.resolve();
   const open = hold.state === undefined ? undefined : hold.state._openNested;
   if (open === undefined || open.size === 0) return Promise.resolve();
  // A section that already settled holds nothing: work scheduled after its
  // close is orphaned the way handler-level work is, and waits for every
  // open section instead of the closed one.
  const section = hold.section !== undefined && !hold.section.settledFlag ? hold.section : undefined;
  return (async () => {
    for (;;) {
      const deeper = [...open]
        .filter(([, record]) => section === undefined ||
          (record !== section && __isNestedSection(record, section)))
        .map(([, record]) => record.release.then(() => {}, () => {}));
      if (deeper.length === 0) return;
      await Promise.all(deeper);
    }
  })();
};
class Timeout {
  #id;
  #op = 0;
  #callback;
  #delay;
  #args;
  #repeat;
  #live = false;
  #ctxUnhook = null;
  constructor(id, callback, delay, args, repeat) {
    this.#id = id;
    this.#callback = callback;
    this.#delay = delay;
    this.#args = args;
    this.#repeat = repeat;
    this.#arm();
    this.#ctxUnhook = __ctxHookAbort(() => this.#cancel());
    __timerHandles.set(id, this);
  }
  #arm() {
    const op = __timer_alloc();
    this.#op = op;
    this.#live = true;
    // Whose section this round belongs to: a nested section that opens
    // afterwards holds the callback until it drains (#268). Armed outside a
    // cell event there is nothing to hold it.
    const hold = __captureNestedHold();
    // A rejected op died with its event (shutdown, or a handoff to a
    // finished event): the deadline will never arrive, but the callback
    // still runs so promises built on it settle instead of hanging to
    // their budget (denoland/celld#294). A client disconnect no longer
    // rejects: workerd keeps the event alive and the timer fires normally.
    // The value the callback computes is the same one a firing would
    // produce; only the timing is early, and timing guarantees are
    // already void for a dead event.
    const fire = () => {
      // Cancelling or refreshing replaces the armed op, so a round whose op
      // is no longer the armed one is dead and stops here.
      if (!this.#live || this.#op !== op) return;
      this.#op = 0;
      // Arm an interval's next round before the callback runs. A
      // `clearInterval` inside the callback must end the interval, and
      // arming after the callback would undo it.
      if (this.#repeat) this.#arm();
      else {
        this.#live = false;
        // A fired one-shot is spent: a stale numeric id must not find it.
        if (__timerHandles.get(this.#id) === this) {
          __timerHandles.delete(this.#id);
        }
        this.#unhookCtx();
      }
      this.#callback(...this.#args);
    };
    __op_timer(op, this.#delay).then(
      () => {
        if (hold === undefined || (hold.state._openNested?.size ?? 0) === 0) fire();
        else {
          // Staged release: register this fire with the owning section so
          // the section releases only after it lands, then wait for every
          // inner scope to release first (#282). A settled owner counts as
          // sectionless, the way the wait itself treats it. Scopes with no
          // open descendants resolve immediately, preserving deadline order
          // within a scope.
          const owner = hold.section !== undefined && !hold.section.settledFlag
            ? hold.section : null;
          if (owner !== null) owner.pendingFires++;
          __holdNestedSections(hold).then(() => {
            // A throwing guest callback must not wedge the section: the
            // throw stays an unhandled rejection, but the release
            // bookkeeping runs regardless (#282).
            try {
              fire();
            } finally {
              if (owner !== null) {
                owner.pendingFires--;
                __maybeResolveRelease(owner);
              }
            }
          });
        }
      },
      fire,
    );
  }
  refresh() {
    if (this.#live) this.#cancel();
    this.#id = __timer_alloc();
    __timerHandles.set(this.#id, this);
    this.#arm();
    this.#ctxUnhook = __ctxHookAbort(() => this.#cancel());
    return this;
  }
  #unhookCtx() {
    const unhook = this.#ctxUnhook;
    this.#ctxUnhook = null;
    if (unhook !== null) unhook();
  }
  #cancel() {
    this.#live = false;
    this.#unhookCtx();
    if (__timerHandles.get(this.#id) === this) {
      __timerHandles.delete(this.#id);
    }
    if (this.#op !== 0) {
      __timer_cancel(this.#op);
      this.#op = 0;
    }
  }
  ref() { return this; }
  unref() { return this; }
  hasRef() { return true; }
  close() { this.#cancel(); return this; }
  [Symbol.toPrimitive]() { return this.#id; }
}
globalThis.setTimeout = function setTimeout(callback, ms, ...args) {
  if (typeof callback !== "function")
    throw __invalidTimerCallback(callback);
  return new Timeout(__timer_alloc(), callback, ms | 0, args, false);
};
globalThis.setInterval = function setInterval(callback, ms, ...args) {
  if (typeof callback !== "function")
    throw __invalidTimerCallback(callback);
  return new Timeout(__timer_alloc(), callback, ms | 0, args, true);
};
// One id space and one cancel, because a caller can cross the two.
const __closeTimer = (handle) => {
  if (handle instanceof Timeout) handle.close();
  else if (typeof handle === "number")
    __timerHandles.get(handle)?.close();
};
globalThis.clearTimeout = function clearTimeout(handle) {
  __closeTimer(handle);
};
globalThis.clearInterval = function clearInterval(handle) {
  __closeTimer(handle);
};

const __sqlCursorFinalizer = typeof FinalizationRegistry === "function"
  ? new FinalizationRegistry((cursorId) => __sql_cursor_close_finalizer(cursorId))
  : null;

// A `SqlStorageCursor` over one exec's result (Cloudflare DO SQL API).
//
// Workerd keeps every field of a cursor in private C++ storage: `Object.keys`,
// spread and `JSON.stringify` of a cursor see nothing, and its prototype
// carries only the accessors and methods below. Private fields give Cello the
// same shape, so the host-side cursor id and the prefetched row never leak
// into tenant data.
class SqlCursor {
  // `res` is what `__sql_cursor_start` returns: V8 values throughout, with the
  // first row already stepped. A failing query throws out of the op, so there
  // is no in-band error field to test here.
  #columns;
  #rowsWritten;
  #deferredError = null;
  #cursorId;
  #prefetched;
  #rowsRead;
  #finalizerToken = null;
  constructor(res) {
    this.#columns = res.columns;
    this.#rowsWritten = Number(res.rowsWritten || 0);
    this.#cursorId = Number(res.cursorId || 0);
    this.#prefetched = res.row;
    this.#rowsRead = this.#prefetched === null ? 0 : 1;
    if (this.#cursorId && __sqlCursorFinalizer) {
      this.#finalizerToken = {};
      __sqlCursorFinalizer.register(
        this, this.#cursorId, this.#finalizerToken,
      );
    }
  }
  get rowsRead() { return this.#rowsRead; }
  get rowsWritten() { return this.#rowsWritten; }
  #obj(r) { const o = {}; for (let i = 0; i < this.#columns.length; i++) o[this.#columns[i]] = r[i]; return o; }
  #finishNative() {
    if (this.#finalizerToken && __sqlCursorFinalizer)
      __sqlCursorFinalizer.unregister(this.#finalizerToken);
    this.#finalizerToken = null;
    this.#cursorId = 0;
  }
  #advanceNative() {
    if (!this.#cursorId) {
      this.#prefetched = null;
      return;
    }
    // The op answers with V8 values, not JSON: an array is a row, a number is
    // the cursor's final rowsWritten, and a failure throws. The throw is
    // caught and deferred, because a consumer must still receive the last good
    // row -- the error belongs to the call after it, not to this one.
    let result;
    try {
      result = __sql_cursor_next(this.#cursorId);
    } catch (error) {
      this.#deferredError = error;
      this.#prefetched = null;
      this.#finishNative();
      return;
    }
    if (Array.isArray(result)) {
      this.#prefetched = result;
      this.#rowsRead++;
      return;
    }
    this.#rowsWritten = Number(result || this.#rowsWritten);
    this.#prefetched = null;
    this.#finishNative();
  }
  #nextRaw() {
    if (this.#deferredError) {
      const error = this.#deferredError;
      this.#deferredError = null;
      throw error;
    }
    // workerd answers both members even when done, so a spread, destructure
    // or `Object.keys` of the result matches it (#251 review).
    if (this.#prefetched === null) return { done: true, value: undefined };
    const value = this.#prefetched;
    this.#advanceNative();
    return { done: false, value };
  }
  toArray() {
    const rows = [];
    while (true) {
      const result = this.next();
      if (result.done) return rows;
      rows.push(result.value);
      // `#advanceNative` prefetches the next row after this one; when that
      // prefetch is refused, the refusal is deferred to the next `next()` so
      // this row still arrives. Throwing the generic message here would
      // replace it, so leave the check for the heap when a refusal is
      // already pending.
      if (this.#deferredError === null && __heap_limit_excessively_exceeded())
        throw new Error(
          "the isolate is over its " +
          (__heap_limit_external_exceeded()
            ? "ArrayBuffer memory limit (see CELLO_V8_EXTERNAL_LIMIT_MB)"
            : "V8 heap limit (see CELLO_V8_HEAP_LIMIT_MB)") +
          ", so it stopped materializing a result set");
    }
  }
  one() {
    const first = this.next();
    if (first.done)
      throw new Error(
        "Expected exactly one result from SQL query, but got no results.");
    if (!this.next().done)
      throw new Error(
        "Expected exactly one result from SQL query, but got multiple results.");
    return first.value;
  }
  *raw() {
    while (true) {
      const result = this.#nextRaw();
      if (result.done) return;
      yield result.value;
    }
  }
  get columnNames() { return this.#columns; }
  next() {
    const result = this.#nextRaw();
    return result.done ? result : { done: false, value: this.#obj(result.value) };
  }
  close() {
    if (this.#cursorId) {
      // The host refuses a close from another Durable Object; leave this
      // object's state untouched on that path so its owner can still close it.
      const rowsWritten = __sql_cursor_close(this.#cursorId);
      if (typeof rowsWritten === "number") this.#rowsWritten = rowsWritten;
      this.#finishNative();
    }
    this.#prefetched = null;
    this.#deferredError = null;
  }
  [Symbol.dispose]() { this.close(); }
  [Symbol.iterator]() { return this; }
}
// workerd's cursor reports its own interface, and every prototype member a
// Worker can walk is enumerable, as a JSG interface's are (#251).
Object.defineProperty(SqlCursor.prototype, Symbol.toStringTag, {
  value: "Cursor", configurable: true, writable: true, enumerable: false,
});
__webidlPrototype(SqlCursor);
// The cell the SQL storage speaks for, for the runtime's own code (the D1
// cell runs its ops against it). A private slot has no reader outside the
// class, and a static block is the one place that may hand one out (#251).
let __sqlStorageScope;
class SqlStorage {
  static {
    __sqlStorageScope = (sql) => sql.#scope;
  }
  // The state is what the abort guard in `exec` reads; a storage built
  // without one would bypass the guard silently. All three live in private
  // slots: workerd's object has no own property (#251).
  #scope;
  #state;
  #storage;
  constructor(scope, state, storage) {
    if (!state) throw new TypeError("SqlStorage requires its DurableObjectState");
    this.#scope = scope;
    this.#state = state;
    this.#storage = storage;
  }
  prepare(query) {
    __storageAssertActive(this.#storage, "sql.prepare");
    const storage = this;
    const source = String(query);
    return (...binds) => storage.exec(source, ...binds);
  }
  exec(query, ...binds) {
    __storageAssertActive(this.#storage, "sql.exec");
    // A callback that outlived its block runs on an object that was reset,
    // whose replacement uses the same connection: a statement from it
    // would land in the replacement's state. The KV surface drops such
    // writes silently; SQL refuses aloud, since a cursor can carry reads.
    if (this.#state._aborted) {
      throw new Error("the Durable Object was reset; this event's storage is closed");
    }
    if (binds.length === 0) {
      return new SqlCursor(__sql_cursor_start(this.#scope, query));
    }
    // Fast path: pass primitive and binary binds directly as a V8 Array to
    // avoid JSON.stringify + serde_json::from_str on every sql.exec().
    let fast = true;
    for (let index = 0; index < binds.length; index++) {
      const value = binds[index];
      const t = typeof value;
      if (
        value === null ||
        t === "undefined" ||
        t === "boolean" ||
        t === "number" ||
        t === "string"
      ) {
        continue;
      }
      if (
        value instanceof ArrayBuffer ||
        ArrayBuffer.isView(value)
      ) {
        continue;
      }
      fast = false;
      break;
    }
    if (fast) {
      return new SqlCursor(__sql_cursor_start(this.#scope, query, binds));
    }
    const jsonBinds = [];
    const byteBinds = [];
    for (let index = 0; index < binds.length; index++) {
      const value = binds[index];
      const bytes = __hostChunk(
        value, "a SQL bind is an ArrayBuffer or a typed array");
      if (bytes === null) {
        jsonBinds.push(value);
      } else {
        // Copy every buffer before JSON.stringify can call a later value's
        // toJSON(). That callback can resize, detach, or mutate this backing
        // buffer, but exec() has already accepted the bytes at this point.
        byteBinds.push([index, new Uint8Array(bytes)]);
        jsonBinds.push(null);
      }
    }
    const json = JSON.stringify(jsonBinds);
    return new SqlCursor(byteBinds.length === 0
      ? __sql_cursor_start(this.#scope, query, json)
      : __sql_cursor_start(this.#scope, query, json, byteBinds));
  }
  ingest(input) {
    __storageAssertActive(this.#storage, "sql.ingest");
    const result = JSON.parse(__sql_ingest(this.#scope, String(input)));
    if (result.error) throw new Error("SQL error: " + result.error);
    return result;
  }
  get databaseSize() {
    __storageAssertActive(this.#storage, "sql.databaseSize");
    return __sql_database_size(this.#scope);
  }
  setMaxPageCountForTest(pages) {
    if (typeof __sql_set_max_page_count_for_test !== "function")
      throw new Error("setMaxPageCountForTest is only available in tests");
    __sql_set_max_page_count_for_test(this.#scope, Number(pages));
  }
  setWriteFaultForTest(enabled) {
    if (typeof __sql_set_write_fault_for_test !== "function")
      throw new Error("setWriteFaultForTest is only available in tests");
    __sql_set_write_fault_for_test(!!enabled);
  }
  setCacheSizeForTest(pages) {
    if (typeof __sql_set_cache_size_for_test !== "function")
      throw new Error("setCacheSizeForTest is only available in tests");
    __sql_set_cache_size_for_test(this.#scope, Number(pages));
  }
  setInterruptFaultForTest(enabled) {
    if (typeof __sql_set_interrupt_fault_for_test !== "function")
      throw new Error(
        "setInterruptFaultForTest is only available in tests");
    __sql_set_interrupt_fault_for_test(this.#scope, !!enabled);
  }
  registerNomemFunctionForTest() {
    if (typeof __sql_register_nomem_function_for_test !== "function")
      throw new Error(
        "registerNomemFunctionForTest is only available in tests");
    __sql_register_nomem_function_for_test(this.#scope);
  }
}
// workerd's SqlStorage surface is `exec`, the `databaseSize` getter and two
// nested constructors (`Cursor` for the cursor `exec` answers, `Statement` for
// the prepared form); Cello's own seams -- a bound `prepare`, the
// multi-statement `ingest` and the fault hooks -- are not part of it, so they
// exist only on a node booted with CELLO_TEST_WAIT=1, like every other test
// seam (#231, #251).
function Cursor() { throw new TypeError("Illegal constructor"); }
// The nested constructor is the cursor's own prototype, so `exec()`'s result
// is an instance of it and reports it as `constructor`; only the runtime can
// build one (#251).
Cursor.prototype = SqlCursor.prototype;
Object.defineProperty(SqlCursor.prototype, "constructor", {
  value: Cursor, configurable: true, writable: true, enumerable: false,
});
function Statement() { throw new TypeError("Illegal constructor"); }
SqlStorage.prototype.Cursor = Cursor;
SqlStorage.prototype.Statement = Statement;
__webidlTag(SqlStorage, "SqlStorage");
__webidlPrototype(SqlStorage);
if (!__test_wait_enabled()) {
  for (const name of [
    "prepare", "ingest", "setMaxPageCountForTest", "setWriteFaultForTest",
    "setCacheSizeForTest", "setInterruptFaultForTest",
    "registerNomemFunctionForTest",
  ]) {
    delete SqlStorage.prototype[name];
  }
}
__nativeMethodArities(SqlStorage);
function __readStoredValue(scope, key, read) {
  try {
    return read();
  } catch (error) {
    const message = String(error && error.message || error);
    if (!message.toLowerCase().includes("deserialize cloned data"))
      throw error;
    const contextual = new Error(
      "actor storage deserialization failed; actorId = " +
      scope + "; key = " + key + "; " + message,
    );
    contextual.cause = error;
    throw contextual;
  }
}
// workerd's listing iterator is its own interface: no own property, `next` on
// an enumerable prototype, V8's iterator helpers inherited through
// `Iterator`, and one iterator at a time per storage (#251).
class ListIterator extends Iterator {
  #root;
  #generation;
  #cursor;
  constructor(root, generation, cursor) {
    super();
    this.#root = root;
    this.#generation = generation;
    this.#cursor = cursor;
  }
  next() {
    if (this.#generation !== this.#root._syncKvListGeneration) {
      throw new Error(
        "kv.list() iterator was invalidated because a new call to kv.list() was started. " +
        "Only one kv.list() iterator can exist at a time.",
      );
    }
    const value =
      __storage_sync_list_next(this.#cursor, __storedSentinel);
    if (value === null) return { done: true, value: undefined };
    value[1] = __unwrapStored(value[1]);
    return { done: false, value };
  }
}
__webidlTag(ListIterator, "ListIterator");
__webidlPrototype(ListIterator);
class SyncKvStorage {
  // workerd's own object; its state is private, so a Worker reflecting it sees
  // no property at all (#251).
  #storage;
  #root;
  constructor(storage) {
    this.#storage = storage;
    this.#root = storage._transactionRoot;
  }
  get(key) {
    __storageAssertActive(this.#storage, "kv.get");
    key = String(key);
    return __unwrapStored(__readStoredValue(
      this.#storage._scope, key,
      () => __storage_get(this.#storage._scope, key,
                          __storedSentinel),
    ));
  }
  put(key, value) {
    __storageAssertActive(this.#storage, "kv.put");
    key = String(key);
    try {
      __storage_put(this.#storage._scope, key, value);
    } catch (error) {
      __storage_put_serialized(this.#storage._scope, key,
                               __storedBytes(value, error));
    }
  }
  delete(key) {
    __storageAssertActive(this.#storage, "kv.delete");
    return __storage_delete(this.#storage._scope, String(key));
  }
  list(options) {
    __storageAssertActive(this.#storage, "kv.list");
    const request = __storageListRequest(options, "list", "SyncKvStorage");
    const generation = ++this.#root._syncKvListGeneration;
    const cursor = __storage_sync_list_start(
      this.#storage._scope, JSON.stringify(request),
    );
    return new ListIterator(
      this.#root, generation, cursor,
    );
  }
}
__webidlTag(SyncKvStorage, "SyncKvStorage");
__webidlPrototype(SyncKvStorage);
__nativeMethodArities(SyncKvStorage);
// A value as JSG's `kj::String` conversion reads it: V8's ToString, which
// takes any value but refuses a symbol, because a symbol has no string form.
// `String(symbol)` would instead answer "Symbol(...)" and let a typo through.
const __jsString = (value) => {
  if (typeof value === "symbol")
    throw new TypeError("Cannot convert a Symbol value to a string");
  return `${value}`;
};
// One listing's request, converted as workerd's JSG converts the ListOptions
// struct (#239): the four string fields read any value (an absent or
// `undefined` field is absent), `reverse` is the boolean coercion, `limit` is
// an `int` whose positivity is checked when the listing compiles, and the two
// start fields are mutually exclusive. Reading the raw JSON into the store
// reported serde's own text for a mistyped field, which no Worker matches on.
const __storageListRequest = (options, method, target) => {
  const o = __bindingOptions(options, method, target, 1, "ListOptions");
  const request = {};
  const start = o.start === undefined ? undefined : __jsString(o.start);
  const startAfter = o.startAfter === undefined
    ? undefined : __jsString(o.startAfter);
  if (start !== undefined && startAfter !== undefined)
    throw new TypeError(
      "list() cannot be called with both start and startAfter values.",
    );
  if (start !== undefined) request.start = start;
  if (startAfter !== undefined) request.startAfter = startAfter;
  if (o.end !== undefined) request.end = __jsString(o.end);
  if (o.prefix !== undefined) request.prefix = __jsString(o.prefix);
  if (o.reverse !== undefined) request.reverse = !!o.reverse;
  if (o.limit !== undefined) {
    const limit = __boundInt32(o.limit);
    if (limit <= 0) throw new TypeError("List limit must be positive.");
    request.limit = limit;
  }
  return request;
};
// Workerd's `jsg::Date` argument conversion: a Date or a number, and a finite
// value. Every other value is the WebIDL argument refusal, which names the
// method being called. `setAlarm` and `getBookmarkForTime` share it.
const __storageDate = (value, method) => {
  let ms;
  if (value instanceof Date) ms = value.getTime();
  else if (typeof value === "number") ms = value;
  else
    throw new TypeError(
      "Failed to execute '" + method + "' on 'DurableObjectStorage': " +
      "parameter 1 is not of type 'date'.");
  if (!Number.isFinite(ms))
    throw new TypeError(
      "The value cannot be converted because it is not a valid Date.");
  return ms;
};
// `setAlarm` additionally requires a time strictly after the Unix epoch.
const __alarmTime = (value) => {
  const ms = __storageDate(value, "setAlarm");
  if (ms <= 0)
    throw new TypeError("setAlarm() cannot be called with an alarm time <= 0");
  return ms;
};
// A local storage back-end has no point-in-time recovery, and workerd's own
// says so instead of inventing a bookmark: the one answer both methods give
// once their arguments convert (#251).
const __noPointInTimeRecovery = () =>
  new Error(
    "This Durable Object's storage back-end does not implement " +
      "point-in-time recovery.",
  );
// A bookmark's shape, as the local back-end reports it: a zero prefix, the
// cell's own sequence in hex, another zero field and 32 zero hex digits.
// Calling `getCurrentBookmark()` is what advances the sequence (a write does
// not), and `deleteAll()` starts it over, which is what a fixture can observe
// (#251).
const __storageBookmark = (sequence) =>
  "00000000-" + sequence.toString(16).padStart(8, "0") + "-00000000-" +
  "0".repeat(32);
// `setHibernatableWebSocketEventTimeout`'s conversion: `undefined` and `null`
// clear it, any other value is a number (a BigInt keeps V8's own refusal), a
// non-finite one is "not an integer", a negative one is refused as negative,
// and anything past a week is refused by the back-end's own limit.
const __hibernationTimeout = (value) => {
  if (value === undefined || value === null) return null;
  if (typeof value === "bigint")
    throw new TypeError("Cannot convert a BigInt value to a number");
  const number = Number(value);
  if (!Number.isFinite(number))
    throw new TypeError(
      "The value cannot be converted because it is not an integer.");
  const ms = Math.trunc(number);
  if (ms < 0)
    throw new TypeError(
      "The value cannot be converted because it is negative and this API " +
        "expects a positive number.");
  if (ms > 604800000)
    throw new Error("Event timeout should not exceed 604800000 ms.");
  return ms === 0 ? null : ms;
};
// The storage guard `SqlStorage` and the synchronous KV view share with the
// storage class: a static private method is reachable from a static block and
// from nowhere else, so neither the prototype nor the class object publishes
// it (#251).
let __storageAssertActive;
class DurableObjectStorage {
  static {
    __storageAssertActive = (storage, operation) =>
      DurableObjectStorage.#assertTransactionActive(storage, operation);
  }
  constructor(
    scope,
    state = null,
    transactionRoot = null,
    transactionDepth = 0,
    transactionControl = null,
  ) {
    // The host's own fields stay off reflection: workerd's storage exposes
    // `kv` and `sql` as its only own, enumerable properties, so `Object.keys`
    // and `JSON.stringify` of a storage answer exactly that much, and no
    // `_`-prefixed member is left to find (#251). They are defined rather
    // than assigned because assignment is what makes a property enumerable.
    // The scope field is non-writable too: it reaches host ops, and a
    // reassignment must not retarget them (H6).
    __primDefineProp(this, "_scope", {
      value: scope, enumerable: false, configurable: false, writable: false,
    });
    __primDefineProp(this, "_state", {
      value: state, enumerable: false, configurable: true, writable: true,
    });
    __primDefineProp(this, "_transactionRoot", {
      value: transactionRoot || this,
      enumerable: false, configurable: true, writable: true,
    });
    __primDefineProp(this, "_transactionDepth", {
      value: transactionDepth, enumerable: false, configurable: true, writable: true,
    });
    __primDefineProp(this, "_transactionControl", {
      value: transactionControl, enumerable: false, configurable: true, writable: true,
    });
    if (!transactionRoot) {
      __primDefineProp(this, "_transactionSerial", {
        value: 0, enumerable: false, configurable: true, writable: true,
      });
      __primDefineProp(this, "_transactionTail", {
        value: Promise.resolve(),
        enumerable: false, configurable: true, writable: true,
      });
      __primDefineProp(this, "_transactionOwner", {
        value: "", enumerable: false, configurable: true, writable: true,
      });
      __primDefineProp(this, "_activeTransaction", {
        value: null, enumerable: false, configurable: true, writable: true,
      });
      __primDefineProp(this, "_activeSyncTransaction", {
        value: null, enumerable: false, configurable: true, writable: true,
      });
      __primDefineProp(this, "_syncKvListGeneration", {
        value: 0, enumerable: false, configurable: true, writable: true,
      });
      __primDefineProp(this, "_bookmarkSequence", {
        value: 0, enumerable: false, configurable: true, writable: true,
      });
    }
    // workerd's own enumerable properties, in its order.
    this.kv = new SyncKvStorage(this);
    this.sql = new SqlStorage(scope, state, this);
  }

  static #transactionStatus(self) {
    let status = null;
    for (let control = self._transactionControl; control; control = control.parent) {
      if (control.rolledBack) return "rolled back";
      if (control.committed) status = "committed";
    }
    return status;
  }

  static #assertTransactionActive(self, operation) {
    const status = DurableObjectStorage.#transactionStatus(self);
    // workerd's wording, which applications match on.
    if (status === "committed")
      throw new Error(
        "Cannot call " + operation + "() on transaction that has already committed: " +
          "did you move `txn` outside of the closure?",
      );
    if (status) throw new Error("Cannot " + operation + "() on " + status + " transaction");
  }

  static #flushPendingPuts(self) {
    // An admitted put can resume after its boundary flushed and ended the
    // transaction. Its promise completes without flushing a later scope.
    if (DurableObjectStorage.#transactionStatus(self)) return false;
    if (self._state && self._state._aborted) return false;
    const dirty = __cello.__dirtyPutScopes;
    if (dirty !== undefined && !dirty.has(self._scope)) return true;
    __storage_flush_pending_puts(self._scope);
    if (dirty !== undefined) dirty.delete(self._scope);
    return true;
  }
  async get(k, options) {
    DurableObjectStorage.#assertTransactionActive(this, "get");
    // `allowConcurrency`/`noCache` reach the host's own scheduling, which
    // this cell answers from its own storage; the argument is still
    // converted, because a typo in it must not read as "no options".
    __bindingOptions(options, "get", "DurableObjectStorage", 2, "GetOptions");
    // Transaction operations reach SQLite before their caller can roll back.
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return;
    const key = Array.isArray(k) ? JSON.stringify(k) : String(k);
    return __readStoredValue(this._scope, key, () => {
      if (Array.isArray(k))
        return __unwrapStoredMap(
          __storage_get_many(this._scope, k, __storedSentinel));
      return __unwrapStored(
        __storage_get(this._scope, k, __storedSentinel));
    });
  }
  async put(k, val, options) {
    DurableObjectStorage.#assertTransactionActive(this, "put");
    // Workerd's put has one signature, `put(key: string or object, value,
    // options)`, and its WebIDL union decides the form: a non-array object is
    // the batch dictionary (the second argument is then its options), and
    // everything else -- including an array, which the dictionary conversion
    // refuses -- is the single-pair form with a ToString key. The refusal for
    // a call with no argument names that union, not the entries form.
    if (arguments.length === 0)
      throw new TypeError(
        "Failed to execute 'put' on 'DurableObjectStorage': parameter 1 is " +
          "not of type 'string or object'.",
      );
    const kind = typeof k;
    if (kind === "object" || kind === "function") {
      if (k !== null && !Array.isArray(k)) {
        DurableObjectStorage.#putEntries(this, k, val);
        await Promise.resolve();
        DurableObjectStorage.#flushPendingPuts(this);
        return;
      }
    }
    // A symbol has no string form: V8's ToString throws, where String(symbol)
    // would answer "Symbol(...)" and store a key the caller never wrote.
    const key = __jsString(k);
    __bindingOptions(options, "put", "DurableObjectStorage", 3, "PutOptions");
    // Workerd (actor-state.c++ putOne) refuses an undefined value on a
    // single put: it would store nothing and leave any earlier value in
    // place.
    if (val === undefined)
      throw new TypeError("put() called with undefined value.");
    try {
      __storage_queue_put(this._scope, key, val);
    } catch (error) {
      __storage_queue_put_serialized(this._scope, key,
                                     __storedBytes(val, error));
    }
    (__cello.__dirtyPutScopes ??= new Set()).add(this._scope);
    await Promise.resolve();
    DurableObjectStorage.#flushPendingPuts(this);
  }
  // The batch form's writes: the dictionary conversion reads every own
  // enumerable string key, in property order, and drops a pair whose value is
  // undefined (`putMultiple` skips it rather than deleting the key). A Map, a
  // Set or a Date has no such key, so it writes nothing at all.
  static #putEntries(self, entries, options) {
    // Any object is the options dictionary, an array included: workerd's
    // struct conversion reads one positionally, and an array of any shape
    // leaves every PutOptions field at its default, so the write is the same
    // as with `{}` (#249 review).
    const kind = typeof options;
    if (options !== undefined && options !== null && kind !== "object" &&
        kind !== "function") {
      throw new TypeError(
        "put() may only be called with a single key-value pair and optional " +
          "options as put(key, value, options) or with multiple key-value " +
          "pairs and optional options as put(entries, options)",
      );
    }
    const pairs = [];
    for (const key of Object.keys(entries)) {
      const value = entries[key];
      if (value === undefined) continue;
      pairs.push([key, value]);
    }
    if (pairs.length === 0) return;
    try {
      __storage_queue_put_many(self._scope, pairs);
    } catch (error) {
      // A batch with a stub entry: encode every entry first (plain
      // entries keep their native clone bytes, stub entries take
      // the stored-stub envelope), then queue -- so a genuinely
      // uncloneable entry still queues nothing, like the batch op,
      // which serializes fully before queueing.
      const encoded = pairs.map(([key, value]) => {
        try {
          return [key, __scEncodeStrict(value)];
        } catch (error_) {
          return [key, __storedBytes(value, error_)];
        }
      });
      for (const [key, bytes] of encoded)
        __storage_queue_put_serialized(self._scope, key, bytes);
    }
    (__cello.__dirtyPutScopes ??= new Set()).add(self._scope);
  }
  async delete(k, options) {
    DurableObjectStorage.#assertTransactionActive(this, "delete");
    // Workerd's delete names PutOptions in its refusal: the two dictionaries
    // carry the same flags (`allowUnconfirmed`).
    __bindingOptions(options, "delete", "DurableObjectStorage", 2, "PutOptions");
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return;
    if (Array.isArray(k)) {
      if (k.length === 0) return 0;
      return __storage_delete_many(this._scope, k);
    }
    return __storage_delete(this._scope, k);
  }
  async list(options) {
    DurableObjectStorage.#assertTransactionActive(this, "list");
    const request = __storageListRequest(options, "list", "DurableObjectStorage");
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return new Map();
    return __unwrapStoredMap(__storage_list(
      this._scope, JSON.stringify(request), __storedSentinel));
  }
  async deleteAll() {
    DurableObjectStorage.#assertTransactionActive(this, "deleteAll");
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return;
    __storage_delete_all(this._scope, __cell.deleteAllDeletesAlarm);
    // `getCurrentBookmark` describes the storage it is called on, and starts
    // over with it: the sequence advances per call, never per write (#251).
    this._transactionRoot._bookmarkSequence = 0;
  }
  // Resolves once every write this cell committed before the call is
  // proven durable, by the proof the output gate requires before it releases
  // an egress. Workerd resolves when the pending writes have completed; on
  // Cello the local file is a cache, so "completed" is "proven". The host op
  // rejects when that proof fails or times out, so an application never
  // treats a lost write as safe.
  async sync() {
    DurableObjectStorage.#assertTransactionActive(this, "sync");
    await Promise.resolve();
    const status = DurableObjectStorage.#transactionStatus(this);
    // An admitted sync can resume after transactionSync commits or rolls
    // back. Its boundary settled the queued puts, so prove the surviving
    // state without flushing a later transaction through this handle. A
    // new call after that boundary still fails the entry guard above.
    if (this._state?._aborted || (status === null && !DurableObjectStorage.#flushPendingPuts(this)))
      throw new Error(
        "storage.sync: " + this._scope + " was aborted; the object is no " +
        "longer running");
    await __storage_sync(this._scope);
  }
  async setAlarm(t, options) {
    // Arguments convert before the call, so the options refusal precedes the
    // instant's validation and the alarm-handler check.
    __bindingOptions(options, "setAlarm", "DurableObjectStorage", 2, "SetAlarmOptions");
    // Captured synchronously, before the first await: a call from the
    // constructor runs while the instance is not registered yet, and that is
    // exactly workerd's Initializing state, where setAlarm is allowed
    // because the class may still produce an alarm() handler.
    const instance = __cell.instances[this._scope];
    DurableObjectStorage.#assertTransactionActive(this, "setAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return;
    if (this._state?._facetDepth > 0)
      throw new Error("Facets currently cannot set alarms.");
    // Workerd validates the argument, then the instant, then whether the
    // class can ever receive the wake (worker.c++ assertCanSetAlarm).
    const at = __alarmTime(t);
    if (instance !== undefined && typeof instance.alarm !== "function")
      throw new TypeError(
        "Your Durable Object class must have an alarm() handler in order " +
        "to call setAlarm()");
    __alarm_set(this._scope, at);
  }
  async getAlarm() {
    DurableObjectStorage.#assertTransactionActive(this, "getAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return null;
    const v = __alarm_get(this._scope);
    return v === null ? null : v;
  }
  async deleteAlarm(options) {
    __bindingOptions(options, "deleteAlarm", "DurableObjectStorage", 1, "SetAlarmOptions");
    DurableObjectStorage.#assertTransactionActive(this, "deleteAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!DurableObjectStorage.#flushPendingPuts(this)) return;
    __alarm_delete(this._scope);
  }

  static #transactionStart(self) {
    const root = self._transactionRoot;
    const savepoint = "cells_tx_" + (++root._transactionSerial);
    __storage_transaction_control(
      self._scope, "start", self._transactionDepth > 0, savepoint,
    );
    return savepoint;
  }

  static #transactionCommit(self, savepoint) {
    __storage_transaction_control(
      self._scope, "commit", self._transactionDepth > 0, savepoint,
    );
  }

  static #transactionRollback(self, savepoint, explicit = false) {
    __storage_transaction_control(
      self._scope,
      explicit ? "rollback_explicit" : "rollback",
      self._transactionDepth > 0,
      savepoint,
    );
  }

  static #transactionView(self, transactionControl) {
    return new DurableObjectStorage(
      self._scope,
      self._state,
      self._transactionRoot,
      self._transactionDepth + 1,
      transactionControl,
    );
  }
  transactionSync(f) {
    DurableObjectStorage.#assertTransactionActive(this, "transactionSync");
    const root = this._transactionRoot;
    if (this._transactionDepth === 0) {
      // A callback can call a helper that reaches the root `ctx.storage`
      // handle instead of the transaction view, and the helper starts its own
      // synchronous transaction. Workerd nests that one under the open
      // transaction; cello attempted a second top-level BEGIN and failed with
      // "cannot start a transaction within a transaction"
      // (denoland/celld#226). The open view takes the call instead, so it
      // becomes a savepoint: an inner rollback then discards only the inner
      // writes, and an outer rollback discards both layers.
      //
      // The synchronous transaction is preferred over an asynchronous one,
      // because it is the innermost open layer whenever both are open.
      if (root._activeSyncTransaction !== null)
        return root._activeSyncTransaction.transactionSync(f);
      const owner = String(__io_context_id());
      if (owner !== "" && root._transactionOwner === owner &&
          root._activeTransaction !== null)
        return root._activeTransaction.transactionSync(f);
    }
    const savepoint = DurableObjectStorage.#transactionStart(this);
    const control = DurableObjectStorage.#newTransactionControl(this, savepoint);
    const view = DurableObjectStorage.#transactionView(this, control);
    // No owner check guards this slot, unlike `_activeTransaction`, which an
    // asynchronous transaction publishes across awaits and must therefore keep
    // with the event that opened it. The callback below runs to its end before
    // any other event starts, so only that event can read the slot, and the
    // restore below runs at exactly the point the savepoint ends.
    const previousSync = root._activeSyncTransaction;
    root._activeSyncTransaction = view;
    try {
      // workerd hands the callback nothing: the root's own methods write
      // inside the transaction, and a throw rolls it back.
      const value = f();
      if (!control.rolledBack) {
        DurableObjectStorage.#transactionCommit(this, savepoint);
        control.committed = true;
      }
      return value;
    } catch (error) {
      if (!control.rolledBack) {
        try {
          DurableObjectStorage.#transactionRollback(this, savepoint);
          control.rolledBack = true;
        } catch (rollbackError) {
          DurableObjectStorage.#abortAfterFailedRollback(this, rollbackError, error);
        }
      }
      throw error;
    } finally {
      root._activeSyncTransaction = previousSync;
    }
  }

  static #newTransactionControl(self, savepoint) {
    const control = {
      rolledBack: false,
      rollbackPerformed: false,
      committed: false,
      parent: self._transactionControl,
      pending: new Set(),
      rollback: () => {
        DurableObjectStorage.#transactionRollback(self, savepoint, true);
        control.rollbackPerformed = true;
      },
    };
    return control;
  }

  static async #runTransactionWith(self, f, savepoint, control) {
    const view = DurableObjectStorage.#transactionView(self, control);
    const root = self._transactionRoot;
    const owner = String(__io_context_id());
    const installsActive = owner !== "" && root._transactionOwner === owner;
    const previousActive = root._activeTransaction;
    if (installsActive) root._activeTransaction = view;
    try {
      const value = await f(view);
      if (!control.rolledBack) {
        DurableObjectStorage.#transactionCommit(self, savepoint);
        control.committed = true;
      } else if (!control.rollbackPerformed) {
        control.rollback();
      }
      return value;
    } catch (error) {
      if (!control.rollbackPerformed) {
        // The flag records a rollback that happened, not one that was
        // attempted: a rollback that fails leaves the savepoint open, and a
        // later transaction on the same connection would commit its writes.
        // Nothing can be said about the connection then, so the object is
        // aborted rather than left to serve from it.
        try {
          DurableObjectStorage.#transactionRollback(self, savepoint);
          control.rolledBack = true;
          control.rollbackPerformed = true;
        } catch (rollbackError) {
          DurableObjectStorage.#abortAfterFailedRollback(self, rollbackError, error);
        }
      }
      throw error;
    } finally {
      if (installsActive && root._activeTransaction === view)
        root._activeTransaction = previousActive;
    }
  }
  // `cause` is the failure that led to the rollback; the abort's error keeps
  // it, so a debugger can walk back to the callback's own throw. The
  // rollback failure is reported even when the object is already aborted,
  // as it is after a block's limit: the abort then changes nothing, and the
  // log line is the only trace the failure leaves.

  static #abortAfterFailedRollback(self, rollbackError, cause) {
    // Inside a catch, so the log must not become the throw that leaves it:
    // the slot release after the caller's rethrow depends on that.
    try { console.error("transaction rollback failed", rollbackError); } catch {}
    const state = self._transactionRoot._state;
    if (state && !state._aborted) {
      state.abort(
        new Error(
          "a transaction rollback failed: " + __describeFailure(rollbackError),
          { cause },
        ),
      );
    }
  }

  static async #runTransaction(self, f) {
    const savepoint = DurableObjectStorage.#transactionStart(self);
    return DurableObjectStorage.#runTransactionWith(self, f, savepoint, DurableObjectStorage.#newTransactionControl(self, savepoint));
  }
  // The session bookmarks workerd's storage reports. A local back-end has no
  // point-in-time recovery, and workerd's own says so rather than inventing a
  // value, so the two methods that would need it refuse with its message after
  // their arguments convert. `getCurrentBookmark` needs none of that: the
  // local back-end answers a sequence that advances once per call, and
  // `deleteAll` starts it over (#251).
  async getCurrentBookmark() {
    DurableObjectStorage.#assertTransactionActive(this, "getCurrentBookmark");
    const root = this._transactionRoot;
    const sequence = root._bookmarkSequence;
    root._bookmarkSequence = sequence + 1;
    return __storageBookmark(sequence);
  }
  async getBookmarkForTime() {
    DurableObjectStorage.#assertTransactionActive(this, "getBookmarkForTime");
    __storageDate(arguments[0], "getBookmarkForTime");
    throw __noPointInTimeRecovery();
  }
  async onNextSessionRestoreBookmark() {
    DurableObjectStorage.#assertTransactionActive(
      this, "onNextSessionRestoreBookmark");
    // A required argument that is not a string is the WebIDL refusal; every
    // other value coerces and then meets the same missing back-end.
    if (arguments.length === 0)
      throw new TypeError(
        "Failed to execute 'onNextSessionRestoreBookmark' on " +
          "'DurableObjectStorage': parameter 1 is not of type 'string'.",
      );
    __jsString(arguments[0]);
    throw __noPointInTimeRecovery();
  }
  async transaction(f) {
    DurableObjectStorage.#assertTransactionActive(this, "transaction");
    if (this._transactionDepth > 0)
      return DurableObjectStorage.#deferredTransaction(this, f);
    const root = this._transactionRoot;
    const owner = String(__io_context_id());
    if (owner !== "" && root._transactionOwner === owner &&
        root._activeTransaction !== null)
      return DurableObjectStorage.#deferredTransaction(
        root._activeTransaction, f);
    return DurableObjectStorage.#runTopLevelTransaction(this, f);
  }
  // Workerd starts every transaction's callback through a nested
  // blockConcurrencyWhile section, which runs on a later turn. An awaited
  // nested transaction therefore starts while the outer callback is still
  // suspended, as a savepoint inside it; an unawaited one does not, so the
  // outer callback returns and commits before the nested one starts. Cello
  // used to start the nested callback synchronously and drain it before the
  // outer commit, which made an unawaited nested write part of the outer
  // transaction (#380). Deferring to the next driver turn reproduces both
  // observations: awaited nesting still nests, and an unawaited nested call
  // becomes a fresh transaction after the outer one commits.
  static #deferredTransaction(view, f) {
    const outer = view._transactionControl;
    return __block_turn().then(() => {
      if (outer !== null && !outer.committed && !outer.rolledBack) {
        const nested = DurableObjectStorage.#runTransaction(view, f);
        const pending = outer.pending;
        pending.add(nested);
        nested.then(
          () => pending.delete(nested),
          () => pending.delete(nested),
        );
        return nested;
      }
      return DurableObjectStorage.#runTopLevelTransaction(
        view._transactionRoot, f);
    });
  }
  static async #runTopLevelTransaction(self, f) {
    const root = self._transactionRoot;
    const owner = String(__io_context_id());
    // Workerd runs the callback under blockConcurrencyWhile: the input gate
    // shuts, so no other event starts in the object while the transaction is
    // open. Without it another event's reads saw uncommitted rows, its
    // writes joined the open transaction on the same connection, and a
    // rollback discarded a write cello had already acknowledged (#714). The
    // callback's failure is caught inside the block: a failed transaction
    // rolls back and rejects, and must not reset the object the way a failed
    // critical section does.
    //
    // The tail orders transactions one event starts concurrently, which the
    // gate does not separate. Its slot is taken here, in call order: taken
    // inside the block it would be taken in the order the gate woke the
    // callers, which is not theirs to keep. The slot is waited for here as
    // well, before the block takes the gate: the gate wakes waiters
    // asynchronously without transferring ownership, so a transaction the
    // event starts after `await` on an earlier one would otherwise take the
    // gate synchronously ahead of the still-queued earlier one, then wait
    // inside the block for its tail while it waits outside for the gate --
    // a cycle nothing releases until the block limit resets the object
    // (#321). Waiting first keeps the two orders the same: the slot is
    // released inside the block, while the predecessor still holds the
    // gate, so this transaction always queues behind (or nests within) the
    // holder it waits for. The slot is released inside the block, when the
    // callback has settled, and not when the block has: a second
    // transaction the same event starts while the first runs rides the
    // outer hold as a nested block, and the outer block waits for nested
    // ones before it releases, so a slot held until the block's end would
    // wait on itself.
    const previous = root._transactionTail;
    let release;
    root._transactionTail = new Promise((resolve) => { release = resolve; });
    await previous;
    let control = null;
    let started = false;
    let abandoned = null;
    const guarded = async () => {
      started = true;
      let ownsTransaction = false;
      try {
        // The block failed before this started, or the object was reset
        // under it by an enclosing block that failed: the caller has its
        // rejection and the gate is open again, so starting the
        // transaction now would run it beside whatever the object serves.
        if (abandoned !== null) return { error: abandoned };
        if (root._state._aborted) {
          return { error: new Error("the Durable Object was reset before the transaction started") };
        }
        // A callback can compose a helper which reaches the root
        // `ctx.storage` handle instead of the transaction view. The input
        // gate excludes other events, but an event which entered before the
        // gate closed can still be waiting for this slot. Keep the owner with
        // the open transaction so only the callback's event takes the
        // savepoint path; another event still waits on the tail.
        root._transactionOwner = owner;
        ownsTransaction = true;
        // The start is a host op that can fail like any other statement, and
        // a failure there is the transaction's to report, not the block's:
        // a throw that escaped here would reset the object.
        try {
          const savepoint = DurableObjectStorage.#transactionStart(self);
          control = DurableObjectStorage.#newTransactionControl(self, savepoint);
          return { value: await DurableObjectStorage.#runTransactionWith(self, f, savepoint, control) };
        } catch (error) {
          return { error };
        }
      } finally {
        if (ownsTransaction && root._transactionOwner === owner) {
          root._activeTransaction = null;
          root._transactionOwner = "";
        }
        release();
      }
    };
    let outcome;
    try {
      outcome = await root._state.blockConcurrencyWhile(guarded);
    } catch (error) {
      // The block itself failed: its limit ended the callback while it still
      // ran, or the block ahead of it failed and this one never started. A
      // transaction the callback still holds would otherwise stay open on
      // the connection the object's replacement uses, and the callback's
      // late commit would carry the replacement's writes with it. Roll it
      // back now, unless the callback's continuation committed in the same
      // tick the limit won; the callback's own commit is skipped from here
      // on. The slot stays with the callback until it settles: the callback
      // still runs on the connection, and a transaction started beside it
      // would interleave with its remaining statements. A routed child must
      // release its savepoint before this layer rolls back, so a live child
      // leaves the rollback for `_runTransactionWith`. A block that failed
      // before the callback started holds nothing, so its slot is released
      // here or nothing ever would.
      abandoned = error;
      if (control && !control.rolledBack && !control.committed) {
        try {
          if (control.pending.size === 0) control.rollback();
          control.rolledBack = true;
        } catch (rollbackError) {
          DurableObjectStorage.#abortAfterFailedRollback(self, rollbackError, error);
        }
      }
      if (!started) release();
      throw error;
    }
    if ("error" in outcome) throw outcome.error;
    return outcome.value;
  }
}
// The two parts a namespace and the host need from an id, which workerd keeps
// to itself: a private slot has no reader outside the class, and a static block
// is the one place that may hand one out (#251).
let __idClassName;
let __idScope;
__webidlTag(DurableObjectStorage, "DurableObjectStorage");
__webidlPrototype(DurableObjectStorage);
__nativeMethodArities(DurableObjectStorage);
class DurableObjectId {
  static {
    __idClassName = (id) => id.#className;
    __idScope = (id) => id.#className + ":" + id.#value;
  }
  #className;
  #value;
  constructor(className, value, name = undefined) {
    this.#className = className;
    this.#value = value;
    // workerd's own enumerable properties, in its order and read-only: a
    // Worker reads an id's name and jurisdiction, never writes them (#251).
    __primDefineProp(this, "jurisdiction", {
      value: undefined, enumerable: true, configurable: true, writable: false,
    });
    __primDefineProp(this, "name", {
      value: name, enumerable: true, configurable: true, writable: false,
    });
  }
  // `String(id)` reads the hex identity through `toString`, and the tag names
  // the interface, as workerd's does.
  toString() { return this.#value; }
  equals(other) {
    return other instanceof DurableObjectId && other.#value === this.#value;
  }
}
__webidlTag(DurableObjectId, "DurableObjectId");
__webidlPrototype(DurableObjectId);
__nativeMethodArities(DurableObjectId);
// Internal to the runtime: workerd has no such global, and a bundle that
// catches it sees the message and code, not this class.
const DurableObjectRoutingError = class DurableObjectRoutingError
  extends Error {
  constructor(detail = {}) {
    super("The Durable Object owner is currently unreachable");
    this.name = "DurableObjectRoutingError";
    this.code = "owner_unreachable";
    this.retryable = true;
    if (typeof detail.scope === "string") this.scope = detail.scope;
    if (typeof detail.owner === "string") this.owner = detail.owner;
  }
};
const __durableObjectRoutingError = (error) => {
  const marker = "__CELLO_DO_ROUTING_ERROR__:";
  const message = String(error && error.message || error);
  const offset = message.indexOf(marker);
  if (offset < 0) return null;
  try {
    return new DurableObjectRoutingError(
      JSON.parse(message.slice(offset + marker.length)),
    );
  } catch {
    return new DurableObjectRoutingError();
  }
};
// A Durable Object handler's uncaught exception reaches a stub caller as the
// value the handler threw, the way workerd propagates it: a standard error
// class is rebuilt as itself, a DOMException stays one, a non-Error object
// crosses by value, and a primitive becomes an Error with its text. Every
// object answer carries workerd's own `remote` marker, and an error's stack
// is the first line only -- no Cello frames reach the guest.
const __cellErrorCtors = Object.freeze({
  Error, TypeError, RangeError, SyntaxError, ReferenceError, EvalError,
  URIError, AggregateError,
});
const __remoteStackLine = (name, message) =>
  message === "" || message === undefined ? String(name) : `${name}: ${message}`;
// The caller's own frames, without harness frames: workerd's remote stack is
// the guest's call site, and an internal `<anonymous>:...` line would leak the
// host's layout to the guest.
const __callerFrames = () => {
  const stack = new Error().stack;
  if (typeof stack !== "string") return "";
  const frames = stack.split("\n").slice(1)
    .filter((line) => !line.includes("<anonymous>"));
  return frames.length === 0 ? "" : "\n" + frames.join("\n");
};
// Rebuild the value a stub call failed with. The first failure of an event
// crosses as the handler's own error with workerd's `remote` marker; a
// broken stub replays the same class and message for later calls without
// the marker, and an RPC failure never carries it -- that is what workerd
// reports for both.
const __cellHandlerThrow = (details) => __cellHandlerBuild(details, true);
const __cellHandlerReplay = (details) => __cellHandlerBuild(details, false);
const __cellHandlerBuild = (details, remote) => {
  const name = String(details?.name ?? "Error");
  const message = details?.message === undefined ? "" : String(details.message);
  let value;
  switch (details?.kind) {
    case "dom":
      value = new __primDOMException(message, name);
      break;
    case "object":
      try {
        value = __sc_decode(new Uint8Array(details.value ?? []));
      } catch {
        value = new Error(message);
        value.name = name;
      }
      break;
    case "primitive":
      value = new Error(message);
      break;
    default: {
      const ctor = __primHasOwn(__cellErrorCtors, name)
        ? __cellErrorCtors[name] : undefined;
      if (ctor !== undefined) {
        value = new ctor(message);
      } else {
        value = new Error(message);
        value.name = name;
      }
    }
  }
  if (remote && value !== null && typeof value === "object") {
    __primDefineProp(value, "remote", {
      value: true, enumerable: true, configurable: true, writable: true,
    });
    if (value instanceof Error)
      value.stack = __remoteStackLine(value.name, value.message);
  }
  return value;
};
// The marked RPC reply the callee sends instead of a result when the handler
// failed: the same JSON the fetch path sends, prefixed so the caller can
// tell it apart from structured-clone bytes. Must match
// `engine_api::RPC_FAILURE_PREFIX`.
const __rpcFailure = (raw) => {
  let text;
  try {
    text = typeof raw === "string" ? raw : new TextDecoder().decode(raw);
  } catch {
    return undefined;
  }
  const prefix = "__celloRpcFailure:";
  if (!text.startsWith(prefix)) return undefined;
  try {
    return JSON.parse(text.slice(prefix.length));
  } catch {
    return undefined;
  }
};
// A cell's input gate as the isolate sees it, for the one delivery
// point that is inside the isolate rather than in front of it: an
// RPC stub op. `events` records every block that has asked for the
// gate, so no window exists in which a block has started and the
// isolate still thinks the cell is open. `holder` names the block
// actually running; another event can still be queued.
//
// A stub minted while a block runs carries that block's token and
// re-enters it instead of queueing behind it. That is Workerd's
// `IoContext::makeReentryCallback`, and without it a callback the
// block itself sent out could never come back.
const __cellBlocks = new Map();
const __blockEnter = (scope, event, owner) => {
  let settleReady;
  let rejectReady;
  const ready = new Promise((resolve, reject) => {
    settleReady = resolve;
    rejectReady = reject;
  });
  const record = {
    owner,
    reaction: String(__io_context_id()),
    actorEvent: __currentActorEvent(),
    retired: false,
    ready,
    settleReady,
    rejectReady,
  };
  const block = __cellBlocks.get(scope);
  if (block !== undefined) {
    block.events.set(event, record);
    return { block, record };
  }
  const fresh = {
    holder: null,
    events: new Map([[event, record]]),
  };
  __cellBlocks.set(scope, fresh);
  return { block: fresh, record };
};
// The host's refusal of a block whose own event ended first (RETIRED_INPUT_GATE
// in js.rs). One copy, so the harness and the host cannot drift.
const __RETIRED_INPUT_GATE = "the cell event ended before it could acquire an input gate";
const __blockLeave = (scope, block, event) => {
  if (!block.events.delete(event)) return;
  if (block.holder === event) block.holder = null;
  if (block.events.size === 0 && __cellBlocks.get(scope) === block)
    __cellBlocks.delete(scope);
};
const __durableClassMeta = new WeakMap();
let __nextFacetOwner = 1;
// workerd's message for a method whose receiver is not what its interface
// requires, verbatim. One constant: `Fetcher`, a loopback namespace and a
// service stub all refuse this way, and a second copy is how they drift
// (#259).
const __ILLEGAL_INVOCATION =
  "Illegal invocation: function called with incorrect `this` reference. " +
  "See https://developers.cloudflare.com/workers/observability/" +
  "errors/#illegal-invocation-errors for details.";
const __illegalInvocation = () => new TypeError(__ILLEGAL_INVOCATION);
// ---- ctx.exports handle interfaces (#259) -----------------------------------
// workerd gives each handle kind two prototype levels: one holding only an
// own non-enumerable `constructor` and the interface's tag, over the level
// carrying the members. A Worker reflects both, so they are reproduced
// rather than collapsed onto the handle.
//
// Built on first use, because the interfaces they sit over --
// `DurableObjectNamespace` and `__cf.ServiceStub` -- are defined further down
// this file.
const __interfaceConstructor = (name) => ({ [name]: function () {
  throw new TypeError("Illegal constructor");
} })[name];
const __interfaceTag = (proto, tag) =>
  Object.defineProperty(proto, Symbol.toStringTag, {
    value: tag, configurable: true, writable: true, enumerable: false,
  });
let __handlePrototypes;
const __handleProto = (kind) => (__handlePrototypes ??= (() => {
  const specialized = __interfaceConstructor("DurableObjectClass");
  __interfaceTag(specialized.prototype, "DurableObjectClass");
  const plainClass = __interfaceConstructor("LoopbackDurableObjectClass");
  Object.setPrototypeOf(plainClass.prototype, specialized.prototype);
  __interfaceTag(plainClass.prototype, "LoopbackDurableObjectClass");
  const namespace = __interfaceConstructor("LoopbackDurableObjectNamespace");
  Object.setPrototypeOf(namespace.prototype, DurableObjectNamespace.prototype);
  __interfaceTag(namespace.prototype, "LoopbackDurableObjectNamespace");
  const service = __interfaceConstructor("LoopbackServiceStub");
  Object.setPrototypeOf(service.prototype, __cf.ServiceStub.prototype);
  __interfaceTag(service.prototype, "LoopbackServiceStub");
  return {
    namespace: namespace.prototype,
    class: plainClass.prototype,
    specialized: specialized.prototype,
    service: service.prototype,
  };
})())[kind];
// Takes encoded props, not the caller's options bag: an options bag reaching
// here is a bag nothing validated, and reading one key out of it is how every
// other key came to be dropped in silence. The loader stub validates the bag
// and encodes its value before it creates the class.
const __makeDurableObjectClass = (loadPromise, name, propsSc) => {
  // workerd's specialized handle is a `DurableObjectClass` instance: nothing
  // of its own, and its tag and `constructor` come from that level.
  const value = Object.create(__handleProto("specialized"));
  __durableClassMeta.set(value, {
    loadPromise,
    name: name === null || name === undefined ? "default" : String(name),
    propsSc,
  });
  return value;
};
// Loopback classes are callable, and `new` on one specializes exactly as a
// call does: workerd's handle is constructible with no own properties, which
// an arrow (never a constructor) and a plain function (always carrying a
// non-configurable own `prototype`) cannot both be. A bound function forwards
// `new` to its target -- returning the specialized object or throwing the
// call path's refusal -- while carrying no `prototype` of its own. The
// refusals are workerd's own (`callImpl`'s required `Options` dictionary, then
// the `props` field's conversion): `null` and `undefined` are the empty
// dictionary as WebIDL converts them, and `props` is read once. Capture props
// now, so later mutation of the caller's options cannot change startup.
// A specialized class is only a handle: `new` on it stays "not a constructor".
const __loopbackOptionsRefusal = (kind) => new TypeError(
  "Failed to execute '(called as function)' on '" + kind +
  "': parameter 1 is not of type 'Options'.");
const __loopbackPropsRefusal = () => new TypeError(
  "Incorrect type for the 'props' field on 'Options': the provided value " +
  "is not of type 'Object'.");
const __makeLoopbackDurableObjectClass = (name, kind) => {
  const loadPromise = Promise.resolve({ id: 0 });
  const specialize = (function (...args) {
    // A missing argument is refused before the dictionary converts, and
    // calling a loopback handle is the only way it is ever invoked: `new`
    // runs this same body through the bound function's construct trap, so it
    // reports the same refusal or answers the same specialized object.
    if (args.length === 0) throw __loopbackOptionsRefusal(kind);
    const options = args[0];
    if (options !== undefined && options !== null &&
        typeof options !== "object" && typeof options !== "function")
      throw __loopbackOptionsRefusal(kind);
    const props = options == null ? undefined : options.props;
    if (props !== undefined &&
        (props === null ||
         (typeof props !== "object" && typeof props !== "function")))
      throw __loopbackPropsRefusal();
    return __makeDurableObjectClass(
      loadPromise, name, __rpcOut(props === undefined ? {} : props, false));
  }).bind(null);
  // workerd's loopback handles carry no own `name`/`length`/`prototype`, and
  // the interface's tag comes from the prototype level there (#259). The
  // namespace's callable keeps `Function.prototype`: the handle above it
  // carries the level a Worker reflects.
  delete specialize.name;
  delete specialize.length;
  if (kind === "LoopbackDurableObjectClass")
    Object.setPrototypeOf(specialize, __handleProto("class"));
  __durableClassMeta.set(specialize, {
    loadPromise, name, propsSc: __rpcOut({}, false),
  });
  return specialize;
};
// workerd's `ctx.exports` entry for a Durable Object class is its loopback
// namespace: callable (calling it specializes the class for a facet, as a
// DurableObjectClass handle does) and carrying the namespace methods one level
// down, on `DurableObjectNamespace.prototype` itself -- the same function
// objects a real namespace answers with, which is why workerd routes either
// receiver through either method. The namespace's state stays in private
// slots, so the shared method reads a loopback handle's namespace out of a
// WeakMap and lets the class's own brand check accept a genuine one (#259).
let __loopbackNamespaceHandles;
const __loopbackNamespace = (receiver) => {
  const handles = __loopbackNamespaceHandles;
  const namespace = handles === undefined ? undefined : __weakGet(handles, receiver);
  if (namespace !== undefined) return namespace;
  if (receiver instanceof DurableObjectNamespace) return receiver;
  throw __illegalInvocation();
};
const __makeLoopbackNamespace = (name) => {
  __loopbackNamespaceHandles ??= new __primWeakMap();
  const namespace = __cell.makeNamespace(name);
  const specialize = __makeLoopbackDurableObjectClass(
    name, "LoopbackDurableObjectNamespace");
  // A bound function, so `new` on the handle specializes through the same
  // call path: a plain function would carry an own `prototype` workerd's
  // handle does not have.
  const handle = (function (...args) { return specialize(...args); }).bind(null);
  delete handle.name;
  delete handle.length;
  Object.setPrototypeOf(handle, __handleProto("namespace"));
  __weakSet(__loopbackNamespaceHandles, handle, namespace);
  // A facet accepts this handle where it accepts a specialized class.
  __durableClassMeta.set(handle, __durableClassMeta.get(specialize));
  return handle;
};
class DurableObjectFacets {
  constructor(state) {
    this._state = state;
    this._owner = String(__nextFacetOwner++);
    this._next = 1;
    this._running = new Map();
    this._barriers = new Map();
  }
  _validName(name) {
    name = String(name);
    if (new TextEncoder().encode(name).length > 256)
      throw new TypeError("Facet name is too long (max 256 characters).");
    return name;
  }
  get(name, getStartupOptions) {
    name = this._validName(name);
    if (this._state._facetDepth >= 3)
      throw new Error(
        "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
    if (typeof getStartupOptions !== "function")
      throw new TypeError("The facet startup callback must be a function.");
    let record = this._running.get(name);
    if (record !== undefined) return record.stub;
    // Each run gets a distinct host scope. An aborted request can still have
    // a pending continuation, so reusing its scope would let that continuation
    // enter the replacement instance after the abort barrier opens.
    record = {
      aborted: false,
      error: undefined,
      owner: this._owner + ":" + this._next++,
      started: null,
      // The loaded class once the startup callback settled: an abort closes
      // through it without waiting for a reaction, which `ctx.abort()` would
      // never run.
      loaded: undefined,
      stub: null,
    };
    const barrier = this._barriers.get(name);
    const start = () => record.started ??= Promise.resolve(barrier)
      .then(getStartupOptions)
      .then(async (options) => {
        const meta = __durableClassMeta.get(options?.class);
        if (meta === undefined)
          throw new TypeError(
            "FacetStartupOptions.class must be a DurableObjectClass.");
        const { id: loader } = await meta.loadPromise;
        const id = options.id === undefined ? this._state.id : options.id;
        // Keep the ID kind and name in one clone. A string round-trip erases
        // named IDs and turns a literal string ID into a DurableObjectId.
        const idSc = __sc_encode(id instanceof DurableObjectId
          ? [__idClassName(id), id.toString(), id.name] : String(id));
        // Keep the load alive after the startup callback and class are gone.
        return record.loaded = [loader, meta.name, idSc, meta.propsSc, meta];
      });
    const invoke = async (operation) => {
      if (record.aborted) throw record.error;
      const loaded = await start();
      // An abort while the startup callback was settling: the facet never
      // opened its database (only `operation` opens it), and it must not
      // now. That is why `_abort` has nothing to close for an unsettled
      // start, and why this check, not a deferred close, is what stops a
      // run that would otherwise open after its abort.
      if (record.aborted) throw record.error;
      return operation(loaded);
    };
    const target = {};
    // Methods share the loaded-worker RPC transport. A facet stub is not
    // awaitable, and a property is a single callable pipeline node.
    const session = {
      get: () => Promise.reject(new Error(
        "Awaitable properties on facets are not supported yet.")),
      call: (path, args) => invoke(async ([loader, className, id, propsSc]) => {
        if (path.length !== 1)
          throw new Error(
            "Pipelined property paths on facets are not supported yet.");
        return __rpcDes(await __facet_rpc(
          loader, className, this._state._scope, record.owner, name, id,
          propsSc, path[0], __rpcOut(args, false)));
      }),
    };
    // Arrow closures retain the manager because `target.fetch`'s method
    // receiver is the target object, not the DurableObjectFacets instance.
    const manager = this;
    target.fetch = async function(input, init) {
      return invoke(async ([loader, className, id, propsSc]) => {
        const { req, take } = __fetchRequest(input, init);
        take();
        const redirectState = req.redirect === "follow" ? __serviceRedirectState(req) : null;
        const fetchOnce = async (request) => {
          const headers = JSON.stringify(__cello.$$headerList(request.headers));
          const { body, streamId, cancelUpload } = await __subrequestBody(request);
          let response;
          try {
            const rawFacet = await __facet_fetch(
              loader, className, manager._state._scope, record.owner, name, id,
              propsSc, request.url, request.method, body, headers, streamId);
            response = typeof rawFacet === "string" ? JSON.parse(rawFacet) : rawFacet;
          } catch (error) {
            // A stub that throws before the call leaves the pump parked on a
            // write nobody reads: release the producer and the stream entry.
            if (cancelUpload !== undefined) await cancelUpload();
            throw error;
          }
          const responseBody = __hostReplyBody(response.status, response, request.method);
          // The facet's socket lives in the facet's isolate. The target lets
          // the root return the upgrade, or accept the client end that the
          // wrapper binds to the facet's socket.
          return __wrapServiceResponse(new Response(responseBody, {
            status: response.status,
            headers: response.headers,
            __wsTarget: response.wsTarget,
          }), request.url);
        };
        const response = await fetchOnce(req);
        if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) return response;
        return await __followServiceRedirect(response, req, redirectState,
          (url, nextInit) => fetchOnce(new Request(url, nextInit)));
      });
    };
    record.stub = new Proxy(target, {
      get(base, prop) {
        if (prop === "then") return undefined;
        if (Reflect.has(base, prop)) return Reflect.get(base, prop);
        if (typeof prop !== "string") return undefined;
        return __makeNode(session, [prop], null);
      },
    });
    this._running.set(name, record);
    return record.stub;
  }
  _abort(name, reason) {
    name = this._validName(name);
    const record = this._running.get(name);
    if (record === undefined) return Promise.resolve();
    record.aborted = true;
    record.error = reason;
    this._running.delete(name);
    const close = ([loader, className]) =>
      __facet_abort(loader, className, this._state._scope, record.owner, name);
    // A loaded run closes now, not in a reaction: `ctx.abort()` terminates
    // the calling event as soon as this returns. The host runs the close on
    // its own, and the facet's next run waits for it there.
    //
    // An unsettled start has opened nothing to close: the database opens
    // with the call that follows `start()`, and `invoke` refuses that call
    // once the record is aborted. Closing it here would also name a scope
    // a replacement run may already share, so a failure is contained in a
    // rejected barrier rather than thrown at the caller.
    let barrier;
    if (record.loaded === undefined) {
      barrier = Promise.resolve();
    } else {
      try {
        barrier = close(record.loaded);
      } catch (error) {
        barrier = Promise.reject(error);
      }
    }
    this._barriers.set(name, barrier);
    const clear = () => {
      if (this._barriers.get(name) === barrier) this._barriers.delete(name);
    };
    barrier.then(clear, clear);
    return barrier;
  }
  abort(name, reason) {
    this._abort(name, reason);
  }
  // A failed critical section reset the parent, or `ctx.abort()` stopped it.
  // Its facets go with it, as workerd's do, so no run of the old instance
  // keeps its timers, sockets, and database connection beside the run its
  // replacement starts.
  _abortAll(reason) {
    // `#resetAfterConcurrencyFailure` and `abort()` call this before they
    // terminate the event, so a throw here would leave the object neither
    // reset nor terminated. A facet the host refuses (a stale reaction) is
    // logged and dropped; the reset below is what breaks the object.
    for (const name of Array.from(this._running.keys())) {
      try {
        this._abort(name, reason);
      } catch (error) {
        try {
          console.error(`a facet did not abort: ${name}`, error);
        } catch {}
      }
    }
  }
  delete(name) {
    name = this._validName(name);
    const barrier = this._abort(name, new Error("Facet was deleted.")).then(() =>
      __facet_delete(this._state._scope, name));
    this._barriers.set(name, barrier);
    const clear = () => {
      if (this._barriers.get(name) === barrier) this._barriers.delete(name);
    };
    // Keep a failed delete as the name's barrier. Clearing it would let the
    // next get reload the image which the failed operation did not delete.
    barrier.then(clear, () => {});
  }
  _release() {
    // The host closes these facets during give-back. Queuing _abort here
    // leaves an undriven op whose promise retains the manager, its root,
    // and the loaded classes after the root has stopped.
    const reason = new Error("The parent Durable Object was released.");
    for (const record of this._running.values()) {
      record.aborted = true;
      record.error = reason;
    }
    this._running.clear();
    this._barriers.clear();
  }
}
// The reason a failed critical section gives its waiters. It must not throw:
// it runs where a throw would skip the gate's release, and a value with no
// string form, such as `Object.create(null)`, is a legal thing to throw.
function __describeFailure(error) {
  try {
    return String((error && error.message) || error);
  } catch {
    return "critical section failed";
  }
}
