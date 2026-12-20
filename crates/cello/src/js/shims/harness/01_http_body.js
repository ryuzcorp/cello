// Modified by Ryuz Corp (Cello): ctx.container.images; clone() of streaming and disturbed bodies; bodyUsed observes the body stream; body streams reject non-byte chunks (#115, #117); a body is consumed once, including by fetch() (#127); iterable bodies are lazy chunk streams (#126); __cello$do on the service-binding RPC path; container exec pty/resize; cross-isolate RPC stubs and streams; container exec AbortSignal; test-only fake kill completion; exec reads survive their subscribing event; context end aborts finished uploads; tenant egress policy; D1 export; D1 export operator gate; D1 batch; test-only fake close/signal completion; binding-forgery enforcement; Queue/KV operator fetch gate; Queue/KV stub-RPC allowlists; Queue DLQ host-op forward; Queue send/DLQ cell-side validation; trusted-RPC target pin; Queue operator internal re-checks; receiver-held RPC streams.; dropped timer ops fire their callback early so sleepers settle (upstream #317); unrefed AbortSignal.timeout timer (upstream #306); loader-fetch 101 webSocket join (upstream #305); nodejs process.env population (upstream #296); writable request /tmp files (upstream #280); Worker WebSocket close codes (upstream #279); Symbol.dispose on plain RPC results (upstream #260); workflow alarm forgets budget-orphaned drives (upstream #299); env.CELLO_NODE host-wins re-assertion on loader env (upstream #219); getCurrentTraceparent handler trace context (upstream #313).
// The DO object model and the Cloudflare-compatible runtime surface, run
// once per isolate by `js.rs::install_harness` after the Web-API prelude.
// Lived as a 4,000-line raw string inside js.rs until 2026-07-29; it is a
// JavaScript program and belongs in a .js file, like the rest of src/js/.
// Grant-path primordials, captured before tenant code runs: the lifts,
// projection, and table install below use only these, so a tenant that
// replaces `Array.prototype.push`, `WeakMap.prototype.get`,
// `Uint8Array.prototype.set`, `Map`, `Object.keys`, and kin cannot break
// legitimate stub transfers (availability) -- and forgery is closed
// host-side regardless (the brand check, table, and tag live in Rust).
const __primReflectApply = Reflect.apply;
const __primConstruct = Reflect.construct;
const __primArrayIsArray = Array.isArray;
const __primObjectKeys = Object.keys;
const __primGetProto = Object.getPrototypeOf;
const __primHasOwn = Object.hasOwn;
const __primDefineProp = Object.defineProperty;
const __primMap = Map;
const __primSet = Set;
const __primWeakMap = WeakMap;
const __primWeakSet = WeakSet;
const __primMapGet = Map.prototype.get;
const __primMapSet = Map.prototype.set;
const __primSetHas = Set.prototype.has;
const __primSetAdd = Set.prototype.add;
const __primWeakMapGet = WeakMap.prototype.get;
const __primWeakMapHas = WeakMap.prototype.has;
const __primWeakMapSet = WeakMap.prototype.set;
const __primWeakSetHas = WeakSet.prototype.has;
const __primWeakSetAdd = WeakSet.prototype.add;
const __primInstanceOf = Function.prototype[Symbol.hasInstance];
const __primArrPush = Array.prototype.push;
const __primArrSlice = Array.prototype.slice;
const __primArrConcat = Array.prototype.concat;
const __primStartsWith = String.prototype.startsWith;
const __mapGet = (m, k) => __primReflectApply(__primMapGet, m, [k]);
const __mapSet = (m, k, v) => __primReflectApply(__primMapSet, m, [k, v]);
const __setHas = (s, v) => __primReflectApply(__primSetHas, s, [v]);
const __setAdd = (s, v) => __primReflectApply(__primSetAdd, s, [v]);
const __weakGet = (m, k) => __primReflectApply(__primWeakMapGet, m, [k]);
const __weakHas = (m, k) => __primReflectApply(__primWeakMapHas, m, [k]);
const __weakSet = (m, k, v) => __primReflectApply(__primWeakMapSet, m, [k, v]);
const __weakSetHas = (s, v) => __primReflectApply(__primWeakSetHas, s, [v]);
const __weakSetAdd = (s, v) => __primReflectApply(__primWeakSetAdd, s, [v]);
const __instanceOf = (value, constructor) =>
  __primReflectApply(__primInstanceOf, constructor, [value]);
const __arrPush = (a, ...items) => __primReflectApply(__primArrPush, a, items);
const __arrSlice = (a, ...args) => __primReflectApply(__primArrSlice, a, args);
const __arrConcat = (a, ...args) => __primReflectApply(__primArrConcat, a, args);
const __startsWith = (s, prefix) =>
  __primReflectApply(__primStartsWith, s, [prefix]);
function __bodyBytes(body) {
  if (body == null) return new __primUint8Array();
  // A materialized body stream carries its bytes in a private slot. The
  // accessor is installed with CelloBodyStream below, so it is looked up when
  // this runs, never captured: the bytes are not an own property (#170).
  const streamBytes = typeof __cello.$$bodyStreamBytes === "function"
    ? __cello.$$bodyStreamBytes(body) : undefined;
  if (streamBytes instanceof __primUint8Array)
    return streamBytes.slice();
  // A view or buffer takes its window from internal slots only (#130): its
  // own `buffer`/`byteOffset`/`byteLength` are guest-writable, and a forged
  // prototype passes an `instanceof` check. `__bodyChunk` reads through the
  // captured getters and maps a forged receiver to the bytes TypeError.
  if (typeof body === "object" && __bodyChunkKind(body) !== 0)
    return __bodyChunk(body).slice();
  // A template literal (ToString), not String(): a Symbol body is a
  // TypeError in workerd's USVString conversion, and String() would accept
  // it.
  return new TextEncoder().encode(`${body}`);
}
// Bodies that carry their own Content-Type. A Blob's is its `type`, a
// FormData serializes to multipart with a generated boundary, and a
// URLSearchParams to urlencoded. Returns null for every other body so the
// caller falls through to __bodyBytes. Blob, File, FormData and
// URLSearchParams are all installed later in this file; this runs per
// request, long after that.
function __typedBody(body) {
  if (body == null || typeof body !== "object") return null;
  if (globalThis.Blob && body instanceof Blob)
    return { bytes: __cello.$$blobBytes(body).slice(), type: body.type };
  if (globalThis.FormData && body instanceof FormData)
    return __multipartBody(body);
  if (globalThis.URLSearchParams && body instanceof URLSearchParams)
    return {
      bytes: new TextEncoder().encode(String(body)),
      type: "application/x-www-form-urlencoded;charset=UTF-8",
    };
  return null;
}
// The WHATWG escape for a multipart field name or filename. It is one-way:
// a parser does not undo it, so a name containing a quote round-trips as
// `%22` rather than the original character.
function __mimeEscape(value) {
  value = String(value);
  // A trailing backslash would escape the closing quote of the parameter and
  // run the header into the part body, so it is refused rather than encoded.
  // Workerd refuses it with this exact message.
  if (value.endsWith("\\"))
    throw new TypeError("Name or filename can't end with backslash");
  return value
    .replace(/\n/g, "%0A").replace(/\r/g, "%0D").replace(/"/g, "%22");
}
// Serialize a FormData into a multipart/form-data body. The boundary must
// not occur in any part; 16 random bytes make that collision unreachable,
// and the delimiter stays unquoted so a `boundary=` parameter needs no
// quoting.
function __multipartBody(form) {
  const random = new Uint8Array(16);
  if (globalThis.crypto && crypto.getRandomValues) crypto.getRandomValues(random);
  else for (let i = 0; i < random.length; i++)
    random[i] = Math.floor(Math.random() * 256);
  const boundary = "----celloFormBoundary" +
    Array.from(random, (byte) => byte.toString(16).padStart(2, "0")).join("");
  const encoder = new TextEncoder();
  const chunks = [];
  for (const [name, value] of form) {
    let header = `--${boundary}\r\nContent-Disposition: form-data; name="${
      __mimeEscape(name)
    }"`;
    if (value instanceof Blob) {
      header += `; filename="${__mimeEscape(value.name)}"`;
      header += `\r\nContent-Type: ${value.type || "application/octet-stream"}`;
    }
    chunks.push(encoder.encode(`${header}\r\n\r\n`));
    chunks.push(value instanceof Blob
      ? __cello.$$blobBytes(value) : encoder.encode(value));
    chunks.push(encoder.encode("\r\n"));
  }
  chunks.push(encoder.encode(`--${boundary}--\r\n`));
  let total = 0;
  for (const chunk of chunks) total += chunk.byteLength;
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { bytes, type: `multipart/form-data; boundary=${boundary}` };
}
// Workerd's "gen" bodies: every iterable -- sync or async -- becomes a body
// stream that yields its values lazily, one pull per read, so the constructor
// pulls nothing and no Content-Length is set. Measured against workerd: a sync
// generator of 5000 strings reports 0 pulls after the constructor and 1 after
// the first read, an infinite generator constructs, and an all-byte iterable
// is a stream too (no Content-Length), so nothing is concatenated eagerly.
// Called only for object bodies that are not streams or Blobs -- an object
// with a custom toString/@@toPrimitive stringifies instead, unless it is an
// array or async-iterable (Workerd's precedence). The iterable wins whatever
// its chunks are: the constructor does not look at a chunk's type, so an
// iterable holding a string is a body whose every read rejects with the
// body-stream TypeError, not a value stringified into "alpha,beta" (#126).
// Returns null for the string-coercion path.
function __iterableBody(body) {
  if (body instanceof ArrayBuffer || ArrayBuffer.isView(body))
    return null;
  const asyncIter = body[Symbol.asyncIterator];
  if (typeof asyncIter === "function")
    return __chunkBodyStream(asyncIter.call(body));
  if (!Array.isArray(body) &&
      (body.toString !== Object.prototype.toString ||
       body[Symbol.toPrimitive] !== undefined))
    return null;
  if (typeof body[Symbol.iterator] !== "function") return null;
  return __chunkBodyStream(body[Symbol.iterator]());
}
// A body stream over an iterator's raw values, pulled one per read: the shape
// workerd gives an iterable body. The value is enqueued unwrapped, so the
// first consumer validates the chunk (#117, #126), and a cancel returns the
// producer through `iterator.return`.
function __chunkBodyStream(iterator) {
  return new ReadableStream({
    async pull(controller) {
      const result = await iterator.next();
      if (result.done) { controller.close(); return; }
      controller.enqueue(result.value);
    },
    cancel(reason) {
      // Returned, not dropped: a cleanup that rejects must reject cancel()
      // with its reason, as workerd's does.
      if (typeof iterator.return === "function")
        return iterator.return(reason);
    },
  }, { highWaterMark: 0 });
}
// Workerd's message for a body stream that yields a chunk which is not
// bytes. Every Body consumer rejects with this TypeError; without the check
// a string chunk reaches the byte math below as `length +=
// chunk.byteLength` (NaN, so the target array is empty) and fails with
// "RangeError: offset is out of bounds", which names neither the cause nor
// the fix. An ArrayBuffer and every view are bytes, as in workerd (a view
// contributes its visible window, not its backing buffer).
const __BODY_NOT_BYTES = "This ReadableStream did not return bytes.";
// Workerd's message for a Body consumer that takes an already-used body. A
// body is consumed once; the buffered path used to serve `_bodyBytes` again,
// so a second `text()`/`json()`/`arrayBuffer()`/`bytes()` silently returned
// the payload while workerd throws (#127).
const __BODY_USED =
  "Body has already been used. It can only be used once. " +
  "Use tee() first if you need to read it twice.";
// Workerd's refusal for a GET or HEAD request that carries a body: the check
// runs on the init-supplied body and on an input whose method init overrides
// to GET or HEAD, but never on a copy that keeps the prior's method (#339).
const __GET_HEAD_BODY =
  "Request with a GET or HEAD method cannot have a body.";
// A chunk's window is read from internal slots only: a guest can define own
// `buffer`, `byteOffset` and `byteLength` properties on a view, and reading
// them off the chunk pads the body, reads the wrong window, or throws from
// the byte math. The intrinsic getters brand-check the receiver, and the
// prototype walk classifies it without running guest code (a real view cannot
// be a Proxy). The Uint8Array fast path is deliberately not `subarray(0)`:
// subarray runs SpeciesConstructor over `chunk.constructor`, which a guest
// can shadow. Building a view here is the same window over the same buffer
// with no copy.
const __primUint8Array = Uint8Array;
const __primTypedArrayProto = __primGetProto(__primUint8Array.prototype);
const __primDataViewProto = DataView.prototype;
const __primArrayBufferProto = ArrayBuffer.prototype;
const __primAccess = (proto, name) =>
  Object.getOwnPropertyDescriptor(proto, name).get;
const __primTypedArrayBuffer = __primAccess(__primTypedArrayProto, "buffer");
const __primTypedArrayByteOffset =
  __primAccess(__primTypedArrayProto, "byteOffset");
const __primTypedArrayByteLength =
  __primAccess(__primTypedArrayProto, "byteLength");
const __primDataViewBuffer = __primAccess(__primDataViewProto, "buffer");
const __primDataViewByteOffset = __primAccess(__primDataViewProto, "byteOffset");
const __primDataViewByteLength = __primAccess(__primDataViewProto, "byteLength");
// ArrayBuffer's `byteLength` is brand-checked, so it both reads the length and
// proves the receiver is a real buffer: `Object.create(ArrayBuffer.prototype)`
// passes the prototype walk but has no internal slot.
const __primArrayBufferByteLength =
  __primAccess(__primArrayBufferProto, "byteLength");
const __BODY_CHUNK_TYPED = 1;
const __BODY_CHUNK_DATA_VIEW = 2;
const __BODY_CHUNK_BUFFER = 3;
const __bodyChunkKind = (chunk) => {
  if (typeof chunk !== "object" || chunk === null) return 0;
  for (let proto = __primGetProto(chunk); proto !== null;
       proto = __primGetProto(proto)) {
    if (proto === __primTypedArrayProto) return __BODY_CHUNK_TYPED;
    if (proto === __primDataViewProto) return __BODY_CHUNK_DATA_VIEW;
    if (proto === __primArrayBufferProto) return __BODY_CHUNK_BUFFER;
  }
  return 0;
};
// A guest-supplied BufferSource as a Uint8Array over its real window, read
// through the internal slots. Every host-facing API that takes bytes -- a Body
// chunk, an R2 or Queue value, a socket frame, a file write -- goes through
// this: an own `buffer`/`byteOffset`/`byteLength` is guest-writable and would
// otherwise widen the value into neighbouring memory or throw inside the host
// operation. A forged prototype (`Object.create(Uint8Array.prototype)` or
// `Object.create(ArrayBuffer.prototype)`) passes the prototype walk but has no
// internal slot; the brand-checked getter throws, and that maps to the API's
// own TypeError. `message` is the caller's, because "did not return bytes" is
// the Body-stream wording, not R2's or WebSocket's. Returns null for a value
// that is not a buffer or view, so the caller keeps its own fallback.
const __hostChunk = (value, message) => {
  try {
    switch (__bodyChunkKind(value)) {
      case __BODY_CHUNK_TYPED:
        return new __primUint8Array(
          __primTypedArrayBuffer.call(value),
          __primTypedArrayByteOffset.call(value),
          __primTypedArrayByteLength.call(value),
        );
      case __BODY_CHUNK_DATA_VIEW:
        return new __primUint8Array(
          __primDataViewBuffer.call(value),
          __primDataViewByteOffset.call(value),
          __primDataViewByteLength.call(value),
        );
      case __BODY_CHUNK_BUFFER:
        // Read the slot first: `new Uint8Array(forged)` would otherwise
        // succeed with zero bytes.
        __primArrayBufferByteLength.call(value);
        return new __primUint8Array(value);
      default:
        return null;
    }
  } catch {
    throw new TypeError(message);
  }
};
const __bodyChunk = (chunk) => {
  const bytes = __hostChunk(chunk, __BODY_NOT_BYTES);
  if (bytes === null) throw new TypeError(__BODY_NOT_BYTES);
  return bytes;
};
// The Cache API's own body drain reads guest chunks through the same slot
// rules; the export is internal (`__cello`), never a guest member.
__cello.$$bodyChunk = __bodyChunk;
// A guest chunk's window from its internal slots (#130): the socket and KV
// preludes run in their own scope and reach it through `__cello`.
__cello.__hostChunk = __hostChunk;
// The host response pump's chunk reader. A string chunk is UTF-8, as workerd
// writes it; every other chunk must be bytes, read through the internal slots.
// `__bodyBytes` is not used here: its String() fallback would turn a number or
// plain object chunk into text where workerd fails the body, and #130 fixed
// the slot reads so a guest's own `byteLength` cannot widen or break the write.
const __bodyPumpChunk = (chunk) => typeof chunk === "string"
  ? new TextEncoder().encode(chunk)
  : __bodyChunk(chunk);
// Drain a Request/Response body stream, caching the result on the
// instance so later consumers see the materialized bytes.
async function __drainBody(target) {
  const chunks = [];
  let length = 0;
  const reader = target.body.getReader();
  for (;;) {
    const result = await reader.read();
    if (result.done) break;
    const chunk = __bodyChunk(result.value);
    chunks.push(chunk);
    length += chunk.byteLength;
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  const state = __bodyOwnerState(target);
  state.bytes = bytes;
  // text() memoizes into the slot on demand. Decoding here charges every
  // binary passthrough the cost of a string it never reads.
  state.text = undefined;
  return bytes;
}
class CelloBodyStream extends ReadableStream {
  // The coupled bytes, read offset, BYOB buffer and expected length live in
  // a private slot: a body stream is a Web API object, so a worker holding
  // `response.body` must see the ReadableStream surface only (#170, #206).
  #s;
  // Runs at class definition: an arrow body would never execute.
  static #expose = (() => {
    __cello.$$bodyStream = (stream) => stream.#s;
    __cello.$$bodyStreamBytes = (value) => {
      if (value === null || value === undefined) return undefined;
      return __primGetProto(value) === CelloBodyStream.prototype
        ? value.#s.bytes : undefined;
    };
    __cello.$$bodyStreamText = (stream) =>
      new TextDecoder().decode(stream.#s.bytes);
  })();
  constructor(owner) {
    // Couple the stream to its buffered owner, so the bytes and the stream
    // cannot be installed from different arrays. Copying the owner's bytes
    // again here doubles the external memory held for every constructed body.
    const ownerState = __bodyOwnerState(owner);
    if (ownerState === null)
      throw new TypeError("CelloBodyStream requires a buffered body owner");
    const bytes = ownerState.bytes;
    if (!(bytes instanceof Uint8Array))
      throw new TypeError("CelloBodyStream owner requires buffered body bytes");
    const st = { bytes, off: 0 };
    super({
      pull(controller) {
        if (st.off >= st.bytes.byteLength) {
          controller.close();
          return;
        }
        const end = Math.min(st.off + 64 * 1024, st.bytes.byteLength);
        controller.enqueue(st.bytes.subarray(st.off, end));
        st.off = end;
      },
    }, { highWaterMark: 0 });
    // `expectedLength` lets a re-used stream advertise Content-Length; both
    // it and the BYOB cursor live in the stream's private state (#170), so a
    // body stream carries no own fields.
    this.#s = { bytes, st };
    const streamState = __cello.$$readableState(this);
    streamState.expectedLength = bytes.byteLength;
    streamState.buffered = st;
  }
  // Workerd body streams are internal streams, so BYOB readers
  // work on them. Naming ReadableStreamBYOBReader compiles the
  // lazy byte-stream prelude; a worker that never asks for byob
  // mode never pays for it.
  getReader(options) {
    if (options !== undefined && options !== null &&
        options.mode !== undefined) {
      if (String(options.mode) !== "byob")
        throw new TypeError(`Invalid reader mode '${options.mode}'`);
      const state = __cello.$$readableState(this);
      if (state.ictl === undefined) {
        // Reading the global materializes the lazy prelude, which installs
        // the controller factory the next line calls.
        void ReadableStreamBYOBReader;
        state.ictl = __cello.$$bufferedByobController(state.buffered);
      }
      return new ReadableStreamBYOBReader(this);
    }
    return super.getReader(options);
  }
}
class CelloHttpBodyStream extends ReadableStream {
  #s;
  static #expose = (() => {
    __cello.$$httpStreamId = (stream) => {
      if (stream === null || stream === undefined) return undefined;
      return __primGetProto(stream) === CelloHttpBodyStream.prototype
        ? stream.#s.id : undefined;
    };
  })();
  constructor(streamId) {
    const id = Number(streamId);
    super({
      async pull(controller) {
        // A chunk arrives as a Uint8Array. The host moves it in without
        // a copy. The end of the stream arrives as a string.
        const chunk = await __http_stream_read(id);
        if (typeof chunk === "string") controller.close();
        else controller.enqueue(chunk);
      },
      cancel() { __http_stream_cancel(id); },
    }, { highWaterMark: 0 });
    this.#s = { id };
  }
  tee() {
    if (this.locked) throw new TypeError("ReadableStream is locked");
    const state = __cello.$$readableState(this);
    state.locked = true;
    state.disturbed = true;
    const [left, right] = JSON.parse(
      __http_stream_tee(this.#s.id),
    );
    return [
      new CelloHttpBodyStream(left),
      new CelloHttpBodyStream(right),
    ];
  }
}
// Body streams expose the standard constructor to consumers. In particular,
// the Python Workers SDK validates JS body types by constructor.name.
// Keep the internal prototypes and their specialized read/tee behavior.
for (const bodyStream of [CelloBodyStream, CelloHttpBodyStream]) {
  Object.defineProperty(bodyStream.prototype, "constructor", {
    value: ReadableStream, writable: true, configurable: true,
  });
}
// Fetch's clone() refuses a disturbed or locked body (Workerd too): a body
// read through its own reader, even partly, cannot be cloned. Workerd
// reports every refusal with this one message -- its Body consumers leave
// the stream locked to an internal reader, so a consumed body is locked
// there too -- and `scripts/workerd-diff` pins the text. Cello keeps the
// stricter gate rather than copying workerd's behaviour for a manual read
// followed by releaseLock(): workerd lets that clone through and hands both
// sides empty bytes, dropping the payload already read.
const __BODY_LOCKED =
  "This ReadableStream is currently locked to a reader,";
// A reader that holds a body but has read nothing leaves it unused, yet the
// stream cannot be stolen into a second Request. Workerd reports that state
// separately from the used-body error (#140).
const __BODY_LOCKED_REQUEST =
  "The ReadableStream has been locked to a reader.";
const __bodyDisturbed = (message) => message.bodyUsed ||
  (message.body != null &&
    (message.body.locked ||
      __cello.$$readableState(message.body).disturbed));
// The Fetch standard's "parse a MIME type" plus "serialize a MIME type", which
// `blob()` applies to a `content-type` header (workerd calls it through
// MimeType). It is not header copying: the essence is lower-cased, parameters
// are re-serialized, a duplicate parameter keeps its first value, and a value
// that is not a token is quoted. workerd writes `charset` as `;charset=` and
// `boundary` as `; boundary=` (a quirk of its serializer, pinned by
// scripts/workerd-diff), and every other parameter as `;name=`. An unparsable
// type is the empty string. Returning the raw header (lower-cased by Blob)
// made `(await new Response("x", { headers: { "content-type":
// "text/plain; charset=utf-8" } }).blob()).type` differ from workerd's
// (issues #186, #159).
const __MIME_TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const __MIME_TYPE =
  /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+\/[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const __MIME_SPACE = /[\t\n\r ]/;
function __serializeContentType(value) {
  if (value == null) return "";
  const input = String(value);
  let at = input.indexOf(";");
  const essence = (at === -1 ? input : input.slice(0, at))
    .replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "").toLowerCase();
  if (!__MIME_TYPE.test(essence)) return "";
  const names = [];
  const values = [];
  const seen = new Set();
  while (at !== -1 && at < input.length) {
    at++; // the ";"
    while (at < input.length && __MIME_SPACE.test(input[at])) at++;
    if (at < input.length && input[at] === ";") continue;
    const nameStart = at;
    while (at < input.length && input[at] !== "=" && input[at] !== ";")
      at++;
    // A parameter with no "=" ends the type, as in workerd: the parameters
    // collected so far stay, everything after is dropped.
    if (at >= input.length || input[at] === ";") break;
    const name = input.slice(nameStart, at)
      .replace(/[\t\n\r ]+$/, "").toLowerCase();
    at++; // the "="
    if (!__MIME_TOKEN.test(name)) break;
    let parameter;
    if (input[at] === '"') {
      at++;
      parameter = "";
      while (at < input.length) {
        const c = input[at++];
        if (c === "\\" && at < input.length) parameter += input[at++];
        else if (c === '"') break;
        else parameter += c;
      }
      // Once the quoted string ends, everything up to the next ";" is
      // ignored, as the spec's parameter parser does.
      while (at < input.length && input[at] !== ";") at++;
    } else {
      const valueStart = at;
      while (at < input.length && input[at] !== ";") at++;
      parameter = input.slice(valueStart, at).replace(/[\t\n\r ]+$/, "");
    }
    if (!seen.has(name)) {
      seen.add(name);
      names.push(name);
      values.push(parameter);
    }
  }
  let out = essence;
  for (let i = 0; i < names.length; i++) {
    const name = names[i];
    const parameter = values[i];
    const quoted = __MIME_TOKEN.test(parameter) ? parameter
      : '"' + parameter.replace(/\\/g, "\\\\").replace(/"/g, '\\"') + '"';
    out += (name === "charset" ? ";charset="
      : name === "boundary" ? "; boundary="
      : ";" + name + "=") + quoted;
  }
  return out;
}
// A Blob's own `type` is the raw string lower-cased (no parsing), so a Blob
// built from a serialized MIME type must skip that normalization.
const __blobOfType = (bytes, type) => {
  const blob = new Blob([bytes]);
  if (type !== "") __cello.$$setBlobType(blob, type);
  return blob;
};
// A response status that carries no body at all. Workerd's Response reports
// `body === null` for one, and its Content-Type is whatever the init or the
// peer headers said (nothing is inferred), so every path that turns a host
// reply into a Response drops the payload rather than wrapping it (#165).
const __nullBodyStatus = (status) =>
  status === 101 || status === 204 || status === 205 || status === 304;
// A Response body from a host reply: null for a null-body status (cancelling
// a stream handle the host registered anyway), otherwise the stream, the
// inline body or the bytes the reply carries.
const __hostReplyBody = (status, reply, method) => {
  if (__nullBodyStatus(status)) {
    if (reply.streamId !== undefined) __http_stream_cancel(reply.streamId);
    return null;
  }
  if (reply.streamId === undefined) {
    if (reply.body !== undefined) return reply.body;
    if (reply.bodyBytes instanceof Uint8Array) return reply.bodyBytes;
    return Uint8Array.from(reply.bodyBytes || []);
  }
  const stream = new CelloHttpBodyStream(reply.streamId);
  // A forwarded host body uploads with the length its response advertised,
  // as workerd's does: only a definite, undecodable length qualifies. A
  // content coding means the host may decode the bytes (so the advertised
  // length no longer describes them), and a HEAD response describes the GET
  // body rather than the empty stream it carries.
  if (method !== "HEAD" && Array.isArray(reply.headers)) {
    let length;
    let encoded = false;
    for (const [name, value] of reply.headers) {
      const lower = String(name).toLowerCase();
      if (lower === "content-length") length = String(value).trim();
      else if (lower === "content-encoding") encoded = true;
    }
    if (!encoded && length !== undefined && /^(0|[1-9][0-9]*)$/.test(length)) {
      const stated = Number(length);
      if (stated <= Number.MAX_SAFE_INTEGER)
        __cello.$$readableState(stream).expectedLength = stated;
    }
  }
  return stream;
};

// ---- WebIDL reflection helpers ---------------------------------------------
// WebIDL makes every interface prototype member enumerable, which class syntax
// does not; workerd follows the IDL and so must the shape a Worker reflects
// (#206). The constructor stays hidden, and the tag stays non-enumerable.
const __webidlPrototype = (ctor) => {
  for (const key of Object.getOwnPropertyNames(ctor.prototype)) {
    if (key === "constructor") continue;
    const descriptor = Object.getOwnPropertyDescriptor(ctor.prototype, key);
    if (descriptor === undefined || descriptor.enumerable ||
        !descriptor.configurable) continue;
    descriptor.enumerable = true;
    Object.defineProperty(ctor.prototype, key, descriptor);
  }
};
const __webidlStatics = (ctor) => {
  for (const key of Object.getOwnPropertyNames(ctor)) {
    if (key === "length" || key === "name" || key === "prototype") continue;
    const descriptor = Object.getOwnPropertyDescriptor(ctor, key);
    if (descriptor === undefined || descriptor.enumerable ||
        !descriptor.configurable) continue;
    descriptor.enumerable = true;
    Object.defineProperty(ctor, key, descriptor);
  }
};
const __webidlTag = (ctor, name) =>
  Object.defineProperty(ctor.prototype, Symbol.toStringTag, {
    value: name, configurable: true, writable: true, enumerable: false,
  });
// WebIDL reports an interface's `length` as its number of required arguments;
// every Fetch interface in workerd defines none. (A class's `prototype` stays
// non-writable; V8 refuses to redefine it, and no Worker branch depends on it.)
const __webidlLength = (ctor) =>
  Object.defineProperty(ctor, "length", {
    value: 0, configurable: true, writable: false,
  });
// A binding's methods are native functions in workerd, and V8 publishes a
// native function's `length` as the zero parameters its template carries --
// 0 for every JSG interface, whatever its C++ signature reads out of the
// arguments (#239). A JS class body would publish its declared parameters
// instead, so each binding whose interface workerd defines in C++ restates
// the native descriptor. Not applied to an interface workerd defines in
// TypeScript: the D1 binding keeps its declared arities there.
const __nativeMethodArities = (ctor) => {
  for (const key of Object.getOwnPropertyNames(ctor.prototype)) {
    if (key === "constructor") continue;
    const descriptor = Object.getOwnPropertyDescriptor(ctor.prototype, key);
    if (descriptor === undefined || typeof descriptor.value !== "function")
      continue;
    Object.defineProperty(descriptor.value, "length", {
      value: 0, configurable: true, writable: false,
    });
  }
};

// ---- request/response state ------------------------------------------------
// Every field of a Request or Response lives in a private slot; the runtime's
// own modules read it through `__cello.$$...`, which a Worker cannot reach.
// `_bodyUsed` used to be an own field for hidden-class stability; the WeakMap
// alone is the flag now, so a guest cannot un-use a body by assignment (#130).
const __bodyUsedTargets = new __primWeakMap();
const __bodyUsedFlag = (target) => __weakGet(__bodyUsedTargets, target) === true;
const __markBodyUsed = (target) => {
  __weakSet(__bodyUsedTargets, target, true);
};
// The Cache API marks a body it drains host-side; internal only.
__cello.$$markBodyUsed = __markBodyUsed;
let __requestState;
let __responseState;
const __bodyOwnerState = (owner) =>
  owner instanceof globalThis.Request ? __requestState(owner)
    : owner instanceof globalThis.Response ? __responseState(owner)
      : null;
const __bodyProtocol = (receiver) => {
  const state = __bodyOwnerState(receiver);
  if (state === null) throw new TypeError("Illegal invocation");
  return state;
};
// A body can be taken once. `bodyUsed` covers both halves: a buffered body a
// consumer already took and a stream a reader disturbed, including one
// cancelled. A null body has nothing to consume and stays unused, as workerd's
// does.
const __bodyConsume = async (receiver) => {
  const state = __bodyProtocol(receiver);
  if (state.body !== null) {
    if (__bodyUsedFlag(receiver) || __bodyDisturbed(receiver))
      throw new TypeError(__BODY_USED);
    __markBodyUsed(receiver);
  }
  if (state.bytes !== null) {
    // The bytes cross without touching the body stream, so an alias sharing
    // that stream would replay them: disturb the shared stream as the bytes
    // are consumed (#339). A null body has no stream to disturb.
    if (state.body !== null)
      __cello.$$readableState(state.body).disturbed = true;
    return state.bytes;
  }
  return __drainBody(receiver);
};
const __bodyText = async (receiver) => {
  const state = __bodyProtocol(receiver);
  const bytes = await __bodyConsume(receiver);
  // Only Request memoizes: a Response decodes fresh, so a large binary body
  // never keeps a second, string-shaped copy alive. Both classes keep the
  // slot so their hidden class stays stable.
  if (state.memoText) return state.text ??= new TextDecoder().decode(bytes);
  return new TextDecoder().decode(bytes);
};
const __bodyFormData = async (receiver) => {
  // The undecoded bytes, not `text()`: a UTF-8 decode replaces each invalid
  // sequence in a binary file part with one U+FFFD, so both the bytes and
  // the length change.
  const bytes = await __bodyConsume(receiver);
  return __cello.__parseFormData(bytes, receiver.headers.get("content-type"));
};
const __bodyArrayBuffer = async (receiver) =>
  (await __bodyConsume(receiver)).slice().buffer;
// The parsed-and-reserialized MIME type, not the raw header (#186). The
// serializer is workerd's own: lower-cased essence, re-serialized parameters.
const __bodyBlob = async (receiver) =>
  __blobOfType((await __bodyConsume(receiver)).slice().buffer,
    __serializeContentType(receiver.headers.get("content-type")));
// Workerd's Body interface is a global and the shared prototype level under
// Request and Response; its members are the Body mixin's.
globalThis.Body = function Body() {
  throw new TypeError("Illegal constructor");
};
{
  const proto = globalThis.Body.prototype;
  __webidlTag(globalThis.Body, "Body");
  // Method shorthand, not the arrow helpers by reference: a method receives
  // its receiver as `this`, while an arrow closes over the module's (here
  // undefined) `this`.
  const methods = {
    // Each helper takes the owner explicitly; a method must hand it its
    // receiver, which the helper-style arrow definitions above cannot see.
    arrayBuffer: function () { return __bodyArrayBuffer(this); },
    bytes: function () {
      return __bodyConsume(this).then((bytes) => bytes.slice());
    },
    text: function () { return __bodyText(this); },
    json: async function () {
      return JSON.parse(await __bodyText(this));
    },
    formData: function () { return __bodyFormData(this); },
    blob: function () { return __bodyBlob(this); },
  };
  for (const [name, value] of Object.entries(methods))
    __primDefineProp(proto, name, {
      value, writable: true, enumerable: true, configurable: true,
    });
  __primDefineProp(proto, "body", {
    get() { return __bodyProtocol(this).body; },
    enumerable: true, configurable: true,
  });
  // Fetch's `bodyUsed` observes the body stream; it is not stored state. The
  // getter turns true as soon as the stream is disturbed -- a read or a
  // cancel through any reader, including a Worker's own half-read of a live
  // request body -- which is what workerd reports. The explicit half -- a
  // buffered body or a host-stream transfer -- is the WeakMap flag.
  __primDefineProp(proto, "bodyUsed", {
    get() {
      const state = __bodyProtocol(this);
      return __bodyUsedFlag(this) ||
        (state.body != null &&
          __cello.$$readableState(state.body).disturbed);
    },
    enumerable: true, configurable: true,
  });
}
__cello.$$consumeBody = __bodyConsume;
__cello.$$setResponseType = (response, type) => {
  __responseState(response).type = type;
};
__cello.$$responseState = (response) => __responseState(response);
__cello.$$requestState = (request) => __requestState(request);
globalThis.Response = class Response {
  #s;
  static #expose = (__responseState = (response) => response.#s);
  constructor(body, init = {}) {
    // Streaming/iterable detection runs only for object bodies, so
    // the common string path skips every instanceof below.
    let stream = null;
    let typed = null;
    if (body !== null && typeof body === "object") {
      if (body instanceof ReadableStream) stream = body;
      else if ((typed = __typedBody(body)) !== null) { /* bytes and type */ }
      else stream = __iterableBody(body);
    }
    // Workerd's status rules: ToNumber then truncate; 200-599, except that a
    // 101 is reachable only alongside a WebSocket and a WebSocket only
    // alongside a 101. A refused status used to be stored as-is (`"abc"`
    // became null, `201.5` stayed fractional, 0 and 600 left the isolate),
    // which reaches the host as an unrepresentable response instead of the
    // error that names the mistake (#163).
    const webSocket = init.webSocket ?? null;
    if (webSocket !== null &&
        !(globalThis.WebSocket && webSocket instanceof globalThis.WebSocket))
      throw new TypeError(
        "Incorrect type for the 'webSocket' field on 'InitializerDict': " +
        "the provided value is not of type 'WebSocket'.");
    let status = init.status === undefined ? 200 : Number(init.status);
    // NaN and a fractional status both fail the range check / truncate, which
    // is what workerd does: 201.5 is 201, "abc" is a RangeError.
    status = status !== status ? 0 : Math.trunc(status);
    const wsTarget = init.__wsTarget || init._wsTarget || null;
    const __STATUS_RANGE =
      "Responses may only be constructed with status codes in the " +
      "range 200 to 599, inclusive.";
    if (webSocket !== null && status !== 101)
      throw new RangeError("Responses with a WebSocket must have status code 101.");
    if (status === 101) {
      // A 101 needs a WebSocket, or an internal cross-isolate upgrade target:
      // the socket lives in the answering isolate and __wrapServiceResponse
      // binds the caller end, so that response is built before its WebSocket
      // exists.
      if (webSocket === null && wsTarget === null)
        throw new RangeError(__STATUS_RANGE);
    } else if (status < 200 || status > 599) {
      throw new RangeError(__STATUS_RANGE);
    }
    // The status line is written verbatim, so a C0 control (CR and LF above
    // all) must be refused here rather than escaped downstream (#167).
    // Workerd's check is every C0 code point; DEL and above pass.
    const statusText = init.statusText === undefined
      ? "" : String(init.statusText);
    if (/[\u0000-\u001f]/.test(statusText))
      throw new TypeError("Invalid statusText");
    const nullBody = __nullBodyStatus(status);
    const headers = new Headers(init.headers);
    // A null-body status infers nothing from the body: workerd reports no body
    // at all, so an empty typed Blob or URLSearchParams carries no
    // `content-type` either. An explicit header is still kept.
    if (typed && typed.type && !nullBody && !headers.has("content-type"))
      headers.set("content-type", typed.type);
    // A USVString (or any other non-BodyInit value) body carries the
    // Fetch-standard default type. Without it a string body reached the wire
    // and a subrequest with no `content-type` at all (#159). Bytes and
    // buffers must stay header-free, so they are excluded here -- by internal
    // slot, not `instanceof` -- as is every body that became a stream or
    // carries its own type, and a null-body status, which reports no body at
    // all.
    if (body != null && stream === null && typed === null &&
        __bodyChunkKind(body) === 0 && !nullBody &&
        !headers.has("content-type"))
      headers.set("content-type", "text/plain;charset=UTF-8");
    const bytes = stream !== null
      ? null
      : typed ? typed.bytes : __bodyBytes(body);
    // A null-body status refuses a body. Workerd allows a zero-length
    // buffered one (byte-array, string or Blob) and refuses a stream, whose
    // length it cannot know; the internal 101/204 constructors in this file
    // pass either null or an empty body, so they keep working (#165).
    if (nullBody && body != null && (stream !== null || bytes.length !== 0))
      throw new TypeError(
        "Response with null body status (101, 204, 205, or 304) cannot " +
        "have a body.");
    this.#s = {
      // Never decoded eagerly: a whole-body UTF-8 decode costs seconds for a
      // large binary body (an archive, a git pack) and can exceed V8's string
      // length. Workerd accepts a zero-length body on a null-body status and
      // then reports none: an empty read and `body === null`, so a zero-length
      // body is indistinguishable from an absent one, as on Cloudflare.
      bytes: nullBody && body != null ? new Uint8Array(0) : bytes,
      text: undefined,
      // A Response decodes fresh; only a Request memoizes the string.
      memoText: false,
      body: null,
      status,
      statusText,
      headers,
      webSocket,
      wsTarget,
      ok: status >= 200 && status <= 299,
      redirected: false,
      type: "default",
      url: "",
      cf: init.cf,
      // Set by __attachResponseRequestCancellation: the hop's request
      // controllers and whether its body was already wrapped.
      requestControllers: undefined,
      cancellationWrapped: false,
    };
    __weakSetAdd(__responseInstances, this);
    // Hono rebuilds a response after middleware with
    // `new Response(response.body, response)`; the held stream (or a
    // fresh CelloBodyStream) preserves the payload across that
    // standard clone shape. A null-body status owns no stream at all.
    this.#s.body = nullBody || body == null
      ? null
      : stream !== null
        ? stream
        : new CelloBodyStream(this);
  }
  get status() { return this.#s.status; }
  get statusText() { return this.#s.statusText; }
  get headers() { return this.#s.headers; }
  get ok() { return this.#s.ok; }
  get redirected() { return this.#s.redirected; }
  get url() { return this.#s.url; }
  get webSocket() { return this.#s.webSocket; }
  get cf() { return this.#s.cf; }
  get type() { return this.#s.type; }
  static json(data, init = {}) {
    const headers = new Headers(init.headers || {});
    if (!headers.has("content-type"))
      headers.set("content-type", "application/json");
    return new Response(JSON.stringify(data), { ...init, headers });
  }
  static redirect(url, status = 302) {
    const input = String(url);
    const statusCode = Number(status) | 0;
    if (![301, 302, 303, 307, 308].includes(statusCode)) {
      throw new RangeError(
        `${statusCode} is not a redirect status code. ` +
        "It must be one of: 301, 302, 303, 307, or 308.");
    }
    // Workerd's wording for an unparsable target, which is all a relative
    // URL is here (there is no base to resolve against) (#184).
    let target;
    try { target = new URL(input).href; }
    catch { throw new TypeError("Unable to parse URL: " + input); }
    const response = new Response(null, {
      status: statusCode,
      headers: { Location: target },
    });
    // A redirect response owns a guarded header list. Without the guard, an
    // application can rewrite Location after construction, which differs
    // from both Fetch and Workerd even though the initial response is valid.
    __cello.$$sealHeaders(response.headers);
    return response;
  }
  static error() {
    const response = new Response(null);
    response.#s.status = 0;
    response.#s.ok = false;
    response.#s.type = "error";
    return response;
  }

  clone() {
    if (__bodyDisturbed(this))
      throw new TypeError(__BODY_LOCKED);
    // Streaming body: tee, keep one branch, clone the other (as
    // Request.clone does, and as Workerd does for both).
    const state = this.#s;
    let body = state.body === null ? null : state.bytes;
    if (state.bytes === null) {
      const [left, right] = state.body.tee();
      state.body = left;
      body = right;
    }
    // A network-error response has status 0, which the constructor refuses;
    // build the copy at 200 and put the error status back, preserving every
    // other field.
    const error = this.status === 0;
    const response = new Response(
      body,
      {
        status: error ? 200 : state.status,
        statusText: state.statusText, headers: state.headers,
        webSocket: state.webSocket, __wsTarget: state.wsTarget, cf: state.cf,
      },
    );
    if (error) {
      response.#s.status = 0;
      response.#s.ok = false;
    }
    response.#s.type = state.type;
    response.#s.url = state.url;
    response.#s.redirected = state.redirected;
    return response;
  }
};
__webidlPrototype(globalThis.Response);
__webidlStatics(globalThis.Response);
__webidlTag(globalThis.Response, "Response");
__webidlLength(globalThis.Response);
// The Body mixin sits between Request/Response and Object, as workerd's
// interface hierarchy does, so the body members are shared rather than
// duplicated on each prototype.
Object.setPrototypeOf(globalThis.Response.prototype, globalThis.Body.prototype);
// Hoisted: this would otherwise allocate an array and scan it on
// every Request construction, which is the HTTP hot path. TRACE is here
// because workerd normalizes `trace` into it (#190); CONNECT and TRACK are
// not methods this runtime accepts.
const __HTTP_METHODS = new Set(
  ["GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "TRACE"]);
// Server-side Requests that entered over the authenticated operator route.
// The host marks them at dispatch; operator-only cell branches demand
// membership. Script never observes the set itself, only the refusals.
const __operatorIngressRequests = new WeakSet();
// Internal init markers as module-private Symbols, not string keys: tenant
// script cannot spell them, so neither guard is bypassable. `__INCOMING` says
// the host built this request (skip the script-facing URL parse and the
// GET/HEAD body refusal); `__PRIOR_BODY` says the body is a clone's tee'd
// branch or a revived one, not a body a script supplied with GET/HEAD;
// `__PRIOR_COPY` says the copy keeps its own bytes: only `clone()` sets it,
// so a script-facing `new Request(prior)` steals the buffered bytes instead.
const __INCOMING = Symbol("celloIncoming");
const __PRIOR_BODY = Symbol("celloPriorBody");
const __PRIOR_COPY = Symbol("celloPriorCopy");
globalThis.Request = class Request {
  #s;
  static #expose = (__requestState = (request) => request.#s);
  constructor(input, init = {}) {
    const prior = input instanceof Request ? input : null;
    const priorState = prior === null ? null : __requestState(prior);
    // Host-built incoming requests (HTTP ingress and a service-binding
    // target's view of a call) skip the script-facing URL and GET/HEAD body
    // checks: the host guarantees an absolute URL, and workerd hands an
    // incoming GET a body stream. Their headers are immutable.
    const incoming = init[__INCOMING] === true;
    const suppliedSignal = init.signal !== undefined && init.signal !== null;
    if (suppliedSignal && !(init.signal instanceof globalThis.AbortSignal))
      throw new TypeError(
        "Incorrect type for the 'signal' field on 'RequestInitializerDict': " +
        "the provided value is not of type 'AbortSignal'.");
    if (init.integrity !== undefined && String(init.integrity) !== "")
      throw new TypeError(
        "Subrequest integrity checking is not implemented. The integrity " +
        "option must be either undefined or an empty string.");
    // Workerd's cache-disabled surface: `no-store` and `no-cache` are
    // accepted, and every other mode is a TypeError rather than the blanket
    // "not implemented" Error this used to throw for all of them -- which
    // made the ubiquitous `fetch(url, { cache: "no-store" })` fail (#160).
    let callCache;
    if (init.cache !== undefined) {
      const cache = String(init.cache);
      if (cache !== "no-store" && cache !== "no-cache")
        throw new TypeError("Unsupported cache mode: " + cache);
      callCache = cache;
    } else {
      callCache = prior ? priorState.cache : undefined;
    }
    let url;
    if (prior) {
      url = priorState.url;
    } else if (incoming) {
      url = String(input);
    } else {
      // A Request's url is a serialized absolute URL. A relative or
      // unparsable input used to be stored verbatim, so `new URL(r.url)`,
      // `fetch(r)` and `new Request(r.url)` each failed somewhere else
      // (#175).
      const raw = `${input}`;
      let parsed;
      try { parsed = new URL(raw); }
      catch { throw new TypeError("Invalid URL: " + raw); }
      url = parsed.href;
    }
    let method;
    {
      // Workers upper-cases every method (the upper_case_all_http_methods
      // flag) but rejects anything outside the known set, reporting the
      // original casing. Workerd's set includes TRACE and excludes CONNECT
      // and TRACK (#190).
      const raw = String(init.method === undefined
        ? (prior ? priorState.method : "GET") : init.method);
      const upper = raw.toUpperCase();
      if (!__HTTP_METHODS.has(upper))
        throw new TypeError(`Invalid HTTP method string: ${raw}`);
      method = upper;
    }
    // WebIDL reads dictionary members with [[Get]], so a Request used as
    // init exposes `body` through Body.prototype's getter, not an own
    // property (#339). Presence is a non-undefined value: an explicit null
    // is a present empty body, as workerd's is. A single [[Get]]: a
    // side-effectful getter runs once, so the presence decision and the
    // adopted value cannot disagree.
    const initBody = init.body;
    const hasBody = initBody !== undefined;
    let body = hasBody ? initBody : null;
    // The refusal is for a body a script *supplies* with a GET/HEAD. A
    // Request used as the init dict lends its live body, and
    // `new Request(url, request)` is the standard proxy shape -- workerd
    // accepts it for an incoming GET, whose body presence comes from the
    // wire, not from the init. A clone's tee'd branch (`__PRIOR_BODY`) is
    // the same case.
    if (hasBody && body != null && !(init instanceof Request) &&
        init[__PRIOR_BODY] !== true &&
        (method === "GET" || method === "HEAD") && !incoming)
      throw new TypeError(__GET_HEAD_BODY);
    let stream = null;
    let typed = null;
    if (hasBody && body !== null && typeof body === "object") {
      if (body instanceof ReadableStream) {
        // A stream body is one-shot: workerd refuses a disturbed or locked
        // stream at construction, before the input is touched. Disturbance
        // wins over a held reader in both shapes; a Request used as init is
        // then checked as a Request, with its own message for a held
        // reader, while any other stream reports the extraction messages.
        // All three are workerd's, verbatim.
        if (__cello.$$readableState(body).disturbed)
          throw new TypeError(
            "This ReadableStream is disturbed (has already been read from), " +
            "and cannot be used as a body.");
        if (init instanceof Request && body.locked)
          throw new TypeError(
            "This ReadableStream is currently locked to a reader.");
        if (body.locked)
          throw new TypeError(
            "This ReadableStream is locked to a reader, " +
            "and cannot be used as a body.");
        stream = body;
      } else if ((typed = __typedBody(body)) !== null) { /* bytes and type */ }
      else stream = __iterableBody(body);
    }
    // Workerd's copy steals the input's body, so a Request whose buffered
    // body a consumer took, or whose stream a reader disturbed, cannot be
    // handed to a second Request (#140). The check sits after `hasBody` so an
    // explicit `init.body` still replaces the prior's, and before the adopt
    // below, which takes the prior's body once validation passes; `clone()`
    // tees a live stream and copies an unused buffered body, so it never
    // reaches here disturbed.
    if (!hasBody && prior) {
      if (prior.bodyUsed) throw new TypeError(__FETCH_USED);
      // Locked but unread: a reader holds the stream, so the copy cannot
      // steal it, with workerd's own message.
      if (priorState.body != null && priorState.body.locked)
        throw new TypeError(__BODY_LOCKED_REQUEST);
      // Overriding the input's method to GET or HEAD while it still carries
      // a body is refused, as workerd's is. A copy that keeps the prior's
      // method is not, so an incoming GET still copies (#339).
      if ((method === "GET" || method === "HEAD") &&
          init.method !== undefined && priorState.hasBody)
        throw new TypeError(__GET_HEAD_BODY);
    }
    // Only `clone()` copies a buffered body; a script-facing `new
    // Request(prior)` steals the bytes and marks the prior used, as
    // workerd's does. The streaming branch above already worked that way. A
    // bodyless prior carries nothing to steal: fetching it leaves it unused
    // and re-fetchable, so it is never marked (#127).
    const priorCopy = init[__PRIOR_COPY] === true;
    // Taking the prior's body is decided here but applied only once
    // construction has validated everything that can throw, so a refused
    // init leaves the input untouched, as workerd's does (#127).
    let takePriorBody = false;
    if (!hasBody && prior && priorState.bytes === null) {
      // Adopt the prior request's stream; per spec the prior body
      // is disturbed by the new request.
      stream = priorState.body;
      takePriorBody = true;
    } else if (!hasBody && prior && priorState.bytes !== null &&
        priorState.hasBody === true && !priorCopy) {
      takePriorBody = true;
    }
    const bytes = stream !== null
      ? null
      : hasBody
        ? (typed ? typed.bytes : __bodyBytes(body))
        : (prior
          ? (priorCopy ? priorState.bytes.slice() : priorState.bytes)
          : new __primUint8Array());
    // Headers are stored raw and built on the first `.headers` access. The
    // hot paths -- a hello world, a Worker that only forwards to a cell --
    // read none, so `new Headers` and the JSON.parse behind it never run.
    let headersJson;
    let headersInit;
    if (init.__headersJson !== undefined) {
      headersJson = init.__headersJson;
      headersInit = undefined;
    } else if (init.headers === undefined && prior) {
      headersJson = priorState.headersJson;
      // Per spec `new Request(request)` copies the header list. The prior
      // request's `Headers` object cannot stand in for it: `new Headers(h)`
      // reads `h` through its iterator, which sorts, lower-cases and
      // combines, so forwarding a request whose headers were read would
      // undo the wire shape the outbound paths preserve.
      headersInit = priorState.headers !== null
        ? __cello.$$headerList(priorState.headers)
        : priorState.headersInit;
    } else {
      headersJson = undefined;
      headersInit = init.headers;
    }
    // Whether the request carries a body at all. Workerd's `body` is null
    // when none was supplied: a bodyless POST and a GET both report null, a
    // Content-Length: 0 request reports an empty body stream, and
    // `new Request(request)` copies the distinction (#142).
    const hasBodyFlag = stream !== null ||
      (hasBody ? body !== null : prior ? priorState.hasBody : false);
    // Workerd compares "follow" and "manual" case-insensitively for
    // compatibility; "error" is accepted only exact-case once
    // fetch_redirect_error is enabled (#184, #383).
    const rawRedirect = String(init.redirect === undefined
      ? (prior ? priorState.redirect : "follow")
      : init.redirect);
    const lowerRedirect = rawRedirect.toLowerCase();
    let redirect;
    if (lowerRedirect === "follow" || lowerRedirect === "manual") {
      redirect = lowerRedirect;
    } else if (__cell.compat.fetchRedirectError && rawRedirect === "error") {
      redirect = "error";
    } else if (__cell.compat.fetchRedirectError) {
      throw new TypeError(
        'Invalid redirect value, must be one of "follow", "manual", or "error".');
    } else {
      throw new TypeError(
        'Invalid redirect value. Use "follow" or "manual". To use "error", ' +
        'enable the fetch_redirect_error compatibility flag.');
    }
    const signal = suppliedSignal
      ? init.signal
      : (prior ? priorState.signal : new AbortController().signal);
    __weakSetAdd(__requestInstances, this);
    this.#s = {
      url,
      method,
      // Never decoded eagerly: a request whose body is never read never
      // pays the decode.
      bytes,
      text: undefined,
      memoText: true,
      body: null,
      headersJson, headersInit, headers: null,
      // An incoming request's header list is immutable: a middleware that
      // rewrites it must be told, not silently ignored (#169).
      immutableHeaders: incoming,
      hasBody: hasBodyFlag,
      // Whether a fetch wrapper must take the input's body once this
      // construction succeeds: the input carried a body and the init lent
      // none, read from the same snapshot the constructor used, so a
      // side-effectful `body` getter cannot split the decision from the
      // adopted value (#339).
      takeInputBody: !hasBody && prior !== null && priorState.hasBody === true,
      redirect,
      callCache,
      signal,
      signalForSubrequests: init.__celloIncomingSignal
        ? null
        : suppliedSignal
          ? signal
          : (prior ? priorState.signalForSubrequests : null),
      cf: init.cf === undefined
        ? (prior ? priorState.cf : undefined) : init.cf,
    };
    // A typed body's default content-type must land now; only user-built
    // typed bodies reach this, never the incoming request path. A string
    // body gets the Fetch-standard text/plain too (#159): without it a
    // proxied string body reached the origin untyped. Bytes and buffers
    // stay header-free; `__bodyChunkKind` classifies them by internal slot,
    // so a forged view is not mistaken for a string body.
    if (hasBody && body != null && stream === null && typed === null &&
        __bodyChunkKind(body) === 0 &&
        !this.headers.has("content-type")) {
      this.headers.set("content-type", "text/plain;charset=UTF-8");
    } else if (typed && typed.type && !this.headers.has("content-type")) {
      this.headers.set("content-type", typed.type);
    }
    // The body stream stays eager in the private slot: the RPC and storage
    // serializers fall back to the lift-into-marker path only when a value is
    // not directly structured-cloneable, and a Request's un-cloneable body
    // stream (or AbortSignal) is what triggers that. A lazy getter let
    // `__sc_encode` clone the Request into a broken plain object and skip the
    // lift -- the serializeHttpTypes conformance failure.
    // `body === null` is the one rule for "no body was supplied" (#142), so
    // a bodyless POST reports null like a GET; the GET/HEAD body refusal
    // above is about a script-supplied body, and an incoming request is
    // exempt because the host's request can legitimately carry one.
    this.#s.body = hasBodyFlag
      ? stream !== null ? stream : new CelloBodyStream(this)
      : null;
    // Mark the stolen prior only now: every validation above has passed, so
    // a copy that throws on an invalid init never burns its input (#127).
    if (takePriorBody) __markBodyUsed(prior);
    // Operator ingress lives in `__operatorIngressRequests`, which only the
    // host's `__makeRequest` adds to when it builds the server-side Request
    // for a call that entered over the authenticated `/runtime/` route. The
    // constructor honors no init key for it, so tenant script cannot mark
    // even its own local Request objects, and `new Request(prior)` never
    // inherits membership.
  }
  get url() { return this.#s.url; }
  get method() { return this.#s.method; }
  get headers() {
    const state = this.#s;
    if (state.headers === null) {
      const source = state.headersJson !== undefined
        ? JSON.parse(state.headersJson)
        : state.headersInit;
      state.headers = new Headers(source);
      if (state.immutableHeaders) __cello.$$sealHeaders(state.headers);
      state.headersJson = undefined;
      state.headersInit = undefined;
    }
    return state.headers;
  }
  // `headers` is a readonly attribute in workerd and in the Fetch standard. A
  // setter here was also the one way around an incoming request's immutable
  // header list (#169). Workerd reports V8's read-only-property message (its
  // attribute is a read-only data property), not the getter-only accessor
  // text, so the setter throws that instead of leaving V8 to say it.
  set headers(_value) {
    throw new TypeError(
      "Cannot assign to read only property 'headers' of object '#<Request>'");
  }
  get redirect() { return this.#s.redirect; }
  get signal() { return this.#s.signal; }
  get cf() { return this.#s.cf; }
  // Workerd defines these four attributes; a cell has no fetcher, cannot
  // honour an integrity digest, and runs with the cache option disabled, so
  // they carry workerd's own defaults instead of being absent.
  get fetcher() { return null; }
  get integrity() { return ""; }
  get keepalive() { return false; }
  get cache() { return this.#s.callCache; }
  clone() {
    if (__bodyDisturbed(this))
      throw new TypeError(__BODY_LOCKED);
    const state = this.#s;
    if (state.bytes === null) {
      // Streaming body: tee, keep one branch, clone the other. The new
      // branch is not a script-supplied body, so it skips the GET/HEAD
      // body rule -- an incoming GET legitimately carries a body stream.
      const [left, right] = state.body.tee();
      state.body = left;
      return new Request(this, { body: right, [__PRIOR_BODY]: true });
    }
    // A clone copies the buffered bytes and leaves the original usable, as
    // workerd's does; only a script-facing `new Request(this)` steals them.
    return new Request(this, { [__PRIOR_COPY]: true });
  }
};
__webidlPrototype(globalThis.Request);
__webidlStatics(globalThis.Request);
__webidlTag(globalThis.Request, "Request");
__webidlLength(globalThis.Request);
Object.setPrototypeOf(globalThis.Request.prototype, globalThis.Body.prototype);
// Clone-refusal brands: a WeakSet proves a constructed instance, so a forged
// prototype clones as plain data exactly as workerd's does (#221).
const __requestInstances = new __primWeakSet();
const __responseInstances = new __primWeakSet();
__cello.$$isRequestInstance = (value) => __weakSetHas(__requestInstances, value);
__cello.$$isResponseInstance = (value) => __weakSetHas(__responseInstances, value);
// Response attributes are read-only on the prototype (workerd's are too), so
// the two internal transitions go through the state object.
// The persisted codec (storage, queue v8 bodies, socket attachments, signal
// reasons) is plain V8 structured clone with no host-object support: a value
// whose state is all private would be stored as `{}` where it used to be
// refused by an uncloneable function brand. Walk the graph and refuse the
// host instances this codec cannot round-trip.
// Brand-only: every test is a WeakSet/WeakMap membership read through a
// captured intrinsic, so it runs no guest code -- not a Proxy trap, not a
// patched `has`. The host serializer calls this too (through
// `__cello.__storageHostName`), which is why it must never read a property.
const __brandCheck = (name) => (value) =>
  typeof __cello[name] === "function" && __cello[name](value) === true;
const __cloneHostName = (value) => {
  if (value === null || typeof value !== "object") return null;
  // Brands only: WeakSet/WeakMap membership keyed by identity. A stub is not
  // a host here (it crosses through its own envelope) and probing it would
  // run its traps, so nothing below reads a property or a symbol.
  if (__cello.$$isRequestInstance(value)) return "Request";
  if (__cello.$$isResponseInstance(value)) return "Response";
  if (__cello.$$isHeadersInstance(value)) return "Headers";
  if (__cello.$$isFormDataInstance(value)) return "FormData";
  // The URL and URLSearchParams brands are private-field checks, so a forged
  // prototype stays plain data while a real instance is refused instead of
  // stored as `{}` (#233). Workerd's storage refuses both.
  if (__brandCheck("__isUrlInstance")(value)) return "URL";
  if (__brandCheck("__isUrlSearchParamsInstance")(value)) return "URLSearchParams";
  if (__cello.$$isAbortSignalInstance(value)) return "AbortSignal";
  if (__brandCheck("$$isMessagePortInstance")(value)) return "MessagePort";
  if (__cello.__isBlobInstance(value)) return "Blob";
  if (__brandCheck("$$isCryptoKey")(value)) return "CryptoKey";
  if (__brandCheck("$$isReadableStream")(value)) return "ReadableStream";
  if (__brandCheck("$$isWritableStream")(value)) return "WritableStream";
  // The pair state carries the concrete interface name, so a clone refusal
  // reports `FixedLengthStream` as itself, not its `TransformStream` base.
  if (__brandCheck("$$isTransformStream")(value)) {
    return __cello.$$transformTypeName(value);
  }
  if (__brandCheck("$$isR2Bucket")(value)) return "R2Bucket";
  return null;
};
// The storage serializer's host-object predicate: module-private, brand-only,
// and reachable from Rust only through `internal_value` on the harness's own
// internals object. A guest can neither call it nor replace it.
__cello.__storageHostName = __cloneHostName;
// Refuse the host instances the plain codec cannot round-trip, before any
// queueing: `put()`'s single-key path hands the value straight to the Rust
// serializer, which would store `{}` for a private-slot object instead of
// raising workerd's DataCloneError.
const __scRefuseHost = (value) => {
  const seen = new __primSet();
  const stack = [value];
  while (stack.length > 0) {
    const v = stack.pop();
    if (v === null || typeof v !== "object") continue;
    if (__setHas(seen, v)) continue;
    __setAdd(seen, v);
    const host = __cloneHostName(v);
    if (host !== null) {
      // The captured class, not the global: a Worker that replaced
      // `DOMException` must not get a call inside the serializer path, and
      // the caller must still see `name === "DataCloneError"` (#233). This is
      // the batch/queue/attachment site; the single-key path throws the same
      // class from `throw_storage_data_clone_error`.
      throw new __primDOMException(
        'Could not serialize object of type "' + host +
        '". This type does not support serialization.', "DataCloneError");
    }
    // A stub crosses through its own envelope, so neither its traps nor its
    // captured handles are walked here: `instanceof` on one runs guest-visible
    // code inside the storage path.
    if (typeof __stubMeta !== "undefined" &&
        (__weakHas(__stubMeta, v) ||
         __weakHas(__svcMeta, v) ||
         __do_is_stub(v))) continue;
    if (v instanceof Date || v instanceof RegExp || v instanceof Error ||
        v instanceof ArrayBuffer || ArrayBuffer.isView(v) ||
        (typeof SharedArrayBuffer !== "undefined" &&
          v instanceof SharedArrayBuffer) ||
        (typeof WebAssembly !== "undefined" &&
          v instanceof WebAssembly.Module)) continue;
    if (v instanceof Map) {
      for (const [key, entry] of v) stack.push(key, entry);
      continue;
    }
    if (v instanceof Set) {
      for (const entry of v) stack.push(entry);
      continue;
    }
    const keys = __primObjectKeys(v);
    for (let i = 0; i < keys.length; i++) stack.push(v[keys[i]]);
  }
};
const __scEncodeStrict = (value) => {
  __scRefuseHost(value);
  return __sc_encode(value);
};
__cello.$$setResponseUrl = (response, url) => {
  __responseState(response).url = url;
};
const __makeRequest = __cello.__makeRequest = (
  url, method, body, headersJson = "[]", signal = undefined,
  incomingSignal = false, operatorIngress = false,
) => {
  const request = new Request(url, {
    // The raw header JSON, not a parsed object: an incoming request whose
    // handler never reads `.headers` (a hello world, or a Worker that only
    // routes to a cell) then never parses it. See `get headers()`.
    // Cello cannot prove Cloudflare edge metadata, so the object stays empty.
    // In particular, no client-controlled header becomes a country or a colo;
    // the forwarded-authority trust flag does not establish geolocation trust.
    method, body, __headersJson: headersJson, signal, cf: {},
    // An incoming request's redirect mode is `manual`: a Worker that
    // forwards it with `fetch(request)` must see the 3xx, not the target
    // (#161). A deployment config cannot change it.
    redirect: "manual",
    [__INCOMING]: true,
    __celloIncomingSignal: incomingSignal,
  });
  // Marked here, on the host-built server-side Request only: no
  // tenant-visible init field exists, so tenant script cannot forge it.
  if (operatorIngress === true) __operatorIngressRequests.add(request);
  return request;
};
const __fmt = (a) => a.map((x) => {
  if (typeof x === "string") return x;
  if (x instanceof Error) return x.stack || (x.name + ": " + x.message);
  try { return JSON.stringify(x); } catch { return String(x); }
}).join(" ");
const __consoleNoop = () => {};
// Workerd's console: the methods are own properties of one object, tagged
// `console` for Object.prototype.toString, and `context` returns another
// console-like object. Deno's `createTask` has no workerd counterpart and
// is gone, so feature detection agrees.
const __makeConsole = () => ({
  debug: (...a) => __log("debug", __fmt(a)),
  error: (...a) => __log("error", __fmt(a)),
  info: (...a) => __log("info", __fmt(a)),
  log: (...a) => __log("log", __fmt(a)),
  warn: (...a) => __log("warn", __fmt(a)),
  clear: __consoleNoop,
  count: __consoleNoop,
  group: __consoleNoop,
  table: __consoleNoop,
  trace: __consoleNoop,
  assert: __consoleNoop,
  countReset: __consoleNoop,
  dir: __consoleNoop,
  dirxml: __consoleNoop,
  groupCollapsed: __consoleNoop,
  groupEnd: __consoleNoop,
  profile: __consoleNoop,
  profileEnd: __consoleNoop,
  time: __consoleNoop,
  timeEnd: __consoleNoop,
  timeLog: __consoleNoop,
  timeStamp: __consoleNoop,
  context: () => __makeConsole(),
});
globalThis.console = __makeConsole();
Object.defineProperty(globalThis.console, Symbol.toStringTag, {
  value: "console", configurable: true,
});

// async-op shims: outbound fetch + timers, driven by the host event loop.
// Move one request body through a host subrequest seam. A body that already
// names a host stream keeps that stream incremental: the receiver adopts it
// into the request's owned set, so the op's ownership transfer accepts even
// a fetched response's body. An ordinary JavaScript stream uploads through a
// fresh host stream the pump below feeds, with backpressure from the receiver
// instead of the old byte fallback.
const __subrequestBody = async (req, absent = false) => {
  // `body === null` is the Request's own statement that none was supplied
  // (#142): a bodyless POST must cross as an absent body, not as the empty
  // stream it used to carry, or the target sees a present zero-length body.
  if (absent || req.body === null)
    return { body: undefined, streamId: undefined };
  const state = __requestState(req);
  if (state.bytes !== null)
    return { body: state.bytes, streamId: undefined };
  const streamId = __cello.$$httpStreamId(req.body);
  if (streamId !== undefined) {
    // The receiver now owns the one host source. Adopt it first: the op
    // transfers only streams this request owns, and a fetched response's
    // body is not one until now. Lock the wrapper so a later read fails
    // instead of racing the receiver, and expose the transfer through
    // the standard Body flag.
    __request_stream_own(streamId);
    __markBodyUsed(req);
    req.body.getReader();
    return {
      body: new Uint8Array(),
      streamId,
      expectedLength: __streamExpectedLength(req.body),
      // A dispatch refused before it took the stream leaves this host
      // source unread: cancel it, or its upstream connection waits for the
      // stream sweeper. Nothing is parked on it (the wrapper reader above
      // owns the JavaScript side), so this cannot wait on app code.
      cancelUpload: () => { __http_stream_cancel(streamId); },
    };
  }
  return __streamingUpload(req);
};
// The length the host frames a streaming upload with, when the stream
// advertises one: a FixedLengthStream readable, a `new ReadableStream` with
// the `expectedLength` source extension, or a forwarded host body whose
// receipt recorded one. Anything else uploads chunked, as workerd's does.
const __streamExpectedLength = (stream) => {
  const length = __cello.$$readableState(stream).expectedLength;
  return Number.isInteger(length) && length >= 0 &&
      length <= Number.MAX_SAFE_INTEGER
    ? length
    : undefined;
};
// Upload one JavaScript request body as it is read, with backpressure from
// the receiver. `__subrequestBody` calls this for every stream with no host
// owner and returns before the pump finishes, so the send starts while the
// source still produces; the op transfers the stream the pump feeds.
const __streamingUpload = (req) => {
  const body = req.body;
  const expectedLength = __streamExpectedLength(body);
  const streamId = __request_stream_create();
  __markBodyUsed(req);
  const reader = body.getReader();
  // Bytes handed to the host so far, against the advertised length when
  // the stream carries one.
  let sentBytes = 0;
  // Whether the loop is parked in `read()`, and whether the receiver went
  // away: one watch for the whole upload, not a race per read (a reaction
  // per read would retain every chunk until the upload ends). If the
  // receiver goes away while a read is parked on a stalled source, the
  // watch cancels the reader so the parked read fails and the loop below
  // releases the producer instead of parking on a stream nobody reads.
  let reading = false;
  let gone = false;
  // Cancel the producer without waiting on it. The stream's cancel
  // algorithm is arbitrary application code: a `cancel()` that returns a
  // promise which never settles must not keep a refused or aborted upload
  // pending, so the caller settles now and the producer's own cleanup runs
  // detached, its rejection observed here so it is never unhandled. The
  // reader stays locked, as workerd leaves a body that was cancelled: a
  // later `getReader()` on it is a TypeError, not a fresh reader.
  //
  // The receiver-gone watch and the pump's own exit can both reach here; the
  // stream treats a second cancel of a closed stream as a no-op (#371), so
  // calling through twice never re-enters the producer's `cancel()`. The
  // flag only marks that this pump cancelled, so `endBody` below keeps the
  // reader locked.
  let producerCancelled = false;
  const cancelReaderDetached = (reason) => {
    producerCancelled = true;
    try {
      const cancelled = reader.cancel(reason);
      if (cancelled && typeof cancelled.then === "function")
        cancelled.then(() => {}, () => {});
    } catch {}
  };
  __response_stream_closed(streamId).then(
    (status) => status === "cancelled" ? { gone: true } : new Promise(() => {}),
    () => ({ gone: true }),
  ).then((outcome) => {
    if (outcome?.gone === true) {
      gone = true;
      if (reading) {
        cancelReaderDetached(new Error("The client has disconnected"));
      }
    }
  });
  const cancelProducer = () =>
    cancelReaderDetached(new Error("The client has disconnected"));
  const endBody = async () => {
    const short = expectedLength !== undefined && sentBytes < expectedLength;
    try { await __response_stream_close(streamId, short ? "fetch: the request body ended before its advertised length" : ""); } catch {}
    // A cancelled producer stays locked, so a refused upload whose parked
    // read resumes `{done}` settles into `endBody` without unlocking the
    // app's body. Only a producer this pump never cancelled is released.
    try { if (!producerCancelled) reader.releaseLock(); } catch {}
  };
  (async () => {
    try {
      for (;;) {
        // The gone watch is one-shot: a receiver that went away while the
        // pump was writing may have let that write succeed, so check again
        // before a read parks on a producer nobody will consume.
        if (gone) {
          cancelProducer();
          return;
        }
        // One direct read, not a race: the receiver watch above cancels a
        // parked read, and a cancelled read fails instead of hanging.
        let value;
        reading = true;
        try {
          const read = await reader.read();
          reading = false;
          if (gone) {
            await cancelProducer();
            return;
          }
          if (read.done) {
            await endBody();
            return;
          }
          value = read.value;
        } catch {
          reading = false;
          if (gone) {
            await cancelProducer();
            return;
          }
          await endBody();
          return;
        }
        let bytes;
        try {
          bytes = __bodyPumpChunk(value);
        } catch {
          await endBody();
          return;
        }
        let delivered = true;
        for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
          // Cap the wire bytes at the advertised length: hyper truncates to
          // Content-Length over HTTP/1, but no layer does over HTTP/2, so
          // the pump enforces the same prefix on every protocol. The rest
          // stays unread; the producer parks on its buffer instead of
          // hanging the upload or seeing a spurious cancel.
          let piece = bytes.subarray(offset, offset + 64 * 1024);
          if (expectedLength !== undefined) {
            const remaining = expectedLength - sentBytes;
            if (remaining <= 0) break;
            if (piece.byteLength > remaining) piece = piece.subarray(0, remaining);
          }
          try {
            await __request_stream_write(streamId, piece);
          } catch {
            delivered = false;
            break;
          }
          sentBytes += piece.byteLength;
        }
        if (!delivered) {
          await cancelProducer();
          return;
        }
      }
    } catch {
      await endBody();
    }
  })();
  // Ends a dispatch that never took the receiver: a rejected dispatch
  // leaves the pump parked on a write nobody reads, so fail the parked
  // write by closing the host stream, then cancel the producer. Only the
  // pump's own stream carries this: an adopted host body stays the
  // caller's to use.
  const cancelUpload = async () => {
    try { await __response_stream_close(streamId, "the request body was never sent"); } catch {}
    await cancelProducer();
  };
  return { body: new Uint8Array(), streamId, expectedLength, cancelUpload };
};
// A data: URL carries its response inline; RFC 2397 percent-decoding
// happens byte-wise, so a payload that is deliberately invalid UTF-8
// survives to the consumer (HTMLRewriter's own suite depends on it).
const __dataUrlResponse = (url) => {
  // The URL parser strips leading and trailing C0 controls and spaces
  // before doing anything else; a literal trailing space in a data: URL
  // is therefore not part of the payload, while an encoded %20 is.
  url = url.replace(/^[\x00-\x20]+/, "").replace(/[\x00-\x20]+$/, "");
  const match = /^data:([^,]*),([\s\S]*)$/.exec(url);
  if (!match) throw new TypeError("Invalid data: URL");
  let [, meta, payload] = match;
  const base64 = /;base64$/i.test(meta);
  if (base64) meta = meta.replace(/;base64$/i, "");
  let bytes;
  if (base64) {
    // The data: URL processor percent-decodes the body before it decodes the
    // base64, so `data:text/plain;base64,YQ%3D%3D` carries the padding of
    // "YQ==". Decode byte-wise, as the non-base64 branch below does: a `%`
    // that does not start a valid escape stays literal and the base64 decode
    // rejects it.
    payload = payload.replace(
      /%([0-9a-f]{2})/gi,
      (_, hex) => String.fromCharCode(parseInt(hex, 16)),
    );
    const bin = atob(payload);
    bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
  } else {
    const out = [];
    for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (c === "%" && /^[0-9A-Fa-f]{2}$/.test(payload.slice(i + 1, i + 3))) {
        out.push(parseInt(payload.slice(i + 1, i + 3), 16));
        i += 2;
      } else {
        out.push(payload.charCodeAt(i) & 0xff);
      }
    }
    bytes = Uint8Array.from(out);
  }
  return new Response(bytes, {
    headers: { "content-type": meta || "text/plain;charset=US-ASCII" },
  });
};
// Must match the host's `egress::FETCH_REFUSAL_MARKER` exactly.
const __EGRESS_REFUSAL_MARKER = "CELLO_EGRESS_REFUSED:";
// Must match the host's `js::FETCH_TYPE_ERROR_MARKER` exactly.
const __FETCH_TYPE_ERROR_MARKER = "CELLO_FETCH_TYPE_ERROR:";
// `fetch(request)` consumes the request's body: workerd's Request copy steals
// it, so the input reports `bodyUsed` afterwards and a second fetch is
// refused with Request's reconstruction error. The constructor already marks
// a stolen prior used, so every fetch surface that forwards the body without
// constructing a copy takes it here (#127). A request with no body (a GET) is
// not consumed, and an `init` that carries its own `body` leaves the input
// alone, both as workerd behaves. Presence is a [[Get]] for a non-undefined
// value, so a Request init counts, exactly as in the constructor (#339).
const __FETCH_USED = "Cannot reconstruct a Request with a used body.";
const __fetchAdoptsBody = (input, init) =>
  input instanceof Request && __requestState(input).hasBody === true &&
  !(init !== null && typeof init === "object" && init.body !== undefined);
// `usedBefore` is snapshotted before the Request copy: constructing it marks a
// streaming prior as it adopts its stream, and a copy that throws on an
// invalid init must leave the input untouched, as workerd's does.
const __fetchTakeBody = (input, usedBefore) => {
  if (usedBefore) throw new TypeError(__FETCH_USED);
  __markBodyUsed(input);
  // A buffered prior's bytes cross without touching its stream, so a
  // Request-as-init alias sharing that stream would replay them: disturb
  // the shared stream at take time (#339). A streaming prior's send reads
  // (and disturbs) the stream itself, so only the buffered path needs this.
  // `__markBodyUsed` itself is untouched: it still marks only the wrapper.
  const state = __requestState(input);
  if (state.bytes !== null && state.body !== null)
    __cello.$$readableState(state.body).disturbed = true;
};
// Single-snapshot fetch construction: the constructor reads `init.body`
// exactly once, and the take decision comes from the snapshot it used, so a
// side-effectful getter cannot split the two (#339). Returns the built
// request with a `take` that forwards the input's body exactly where the old
// inline sequence took it: a failed construction never reaches it, leaving
// the input untouched, as workerd's does.
const __fetchRequest = (input, init) => {
  const prior = input instanceof Request ? input : null;
  const usedBefore = prior === null ? false : prior.bodyUsed;
  const req = new Request(input, init);
  return { req, take: () => {
    if (__requestState(req).takeInputBody) __fetchTakeBody(input, usedBefore);
  } };
};
const __fetchImpl = async (input, init, chainDeadline) => {
  // Whose section this call belongs to: a nested section that is still open
  // when the response arrives holds the response until it drains (#268).
  const hold = __captureNestedHold();
  const rawUrl = typeof input === "string" ? input : input?.url;
  // A data: URL never builds a Request: adoption stays a standalone single
  // [[Get]] with no constructor to disagree with (#339).
  if (typeof rawUrl === "string" && rawUrl.startsWith("data:")) {
    const adoptsBody = __fetchAdoptsBody(input, init);
    const usedBefore = adoptsBody && input.bodyUsed;
    if (adoptsBody) __fetchTakeBody(input, usedBefore);
    // Even a data: URL waits: workerd holds every subrequest completion
    // while a deeper section is open, not just network ones (#268). With
    // nothing open the response returns directly, free of extra awaits.
    if (hold === undefined) return __dataUrlResponse(rawUrl);
    const response = await __dataUrlResponse(rawUrl);
    await __holdNestedSections(hold);
    return response;
  }
  const { req, take } = __fetchRequest(input, init);
  take();
  // `fetch(url, { headers: { Upgrade: "websocket" } })` is the other way
  // Cloudflare opens an outbound socket, and the one most examples use.
  if ((req.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
    // Like every other completion, the upgrade waits for open deeper
    // sections on resolve and reject alike (#268).
    try {
      const upgraded = await __fetchWebSocketUpgrade(req);
      if (hold !== undefined) await __holdNestedSections(hold);
      return upgraded;
    } catch (error) {
      if (hold !== undefined) await __holdNestedSections(hold);
      throw error;
    }
  }
  // The caller's signal, never the incoming request's own.
  const signal = __requestState(req).signalForSubrequests;
  if (signal?.aborted) throw signal.reason;
  // The bytes go to the host as a typed array, the same way every other
  // subrequest op takes a body. Encoding them as a JSON number array cost
  // roughly ten times the body in transient allocation, and it corrupted
  // nothing only because the host decoded the same shape back.
  const { body, streamId, expectedLength, cancelUpload } = await __subrequestBody(
    req, ["GET", "HEAD"].includes(req.method));
  // The header list, not the iterator: the iterator sorts, lower-cases and
  // combines, so `Array.from(req.headers)` would send one `X-Trace: a, b`
  // for two appends and put cello's casing on the wire in place of the
  // author's. `op_fetch` builds the request with `RequestBuilder::header`,
  // which appends, so repeats survive.
  // Every fetch path shares the same redirect loop: the host returns the
  // first hop's response and the JS follower sends each follow-up through
  // this same private implementation, so method, header and hop-limit rules
  // match workerd and a user wrapper around `globalThis.fetch` runs only for
  // the call it was handed.
  const hostRedirect = req.redirect === "follow" ? "manual" : req.redirect;
  // The host issues one CELLO_FETCH_TIMEOUT_S deadline on the first hop and
  // returns it in the reply; follow-up hops echo only that host value back.
  let raw;
  try {
    const dispatch = __op_fetch(
      req.method, req.url, body,
      JSON.stringify(__cello.$$headerList(req.headers)), hostRedirect,
      streamId, signal != null, expectedLength, chainDeadline,
    );
    if (signal) {
      // An abort and the response can cross, leaving a body stream nobody
      // reads holding its upstream connection until the sweeper expires it.
      // Every arm is silenced because the caller already owns both outcomes.
      dispatch.then((late) => {
        if (!signal.aborted) return;
        const abandoned = JSON.parse(late).streamId;
        if (abandoned !== undefined) __http_stream_cancel(abandoned);
      }, () => {}).catch(() => {});
    }
    raw = await (signal ? __awaitCancellableDoCall(dispatch, signal) : dispatch);
    // A nested section that is still open holds the response until it
    // drains, the way it holds the enclosing body's timers (#268). An abort
    // throws above and never reaches this wait.
    if (hold !== undefined) await __holdNestedSections(hold);
  } catch (error) {
    // A dispatch that never answered leaves the pump parked on a write
    // nobody reads (`raw` stays unset): close its stream and cancel the
    // producer so neither waits for expiry. Past this point the upload
    // already went out, and ending it would corrupt the send.
    if (raw === undefined && cancelUpload !== undefined) await cancelUpload();
    // An abort is the caller's reason, not a network error, so it skips
    // every translation below -- and the hold above: the caller asked out.
    if (signal?.aborted && error === signal.reason) throw error;
    // A failed subrequest waits the same way a response does: workerd holds
    // the completion while a deeper section is open, then rejects (#268).
    if (hold !== undefined) await __holdNestedSections(hold);
    // A tenant-egress refusal rejects as TypeError, the way workerd
    // surfaces a network failure. The marker comes from the host
    // (`egress::FETCH_REFUSAL_MARKER`); only the detail crosses to JS.
    const refusal = error?.message ?? String(error);
    if (typeof refusal === "string" && refusal.startsWith(__EGRESS_REFUSAL_MARKER)) {
      throw new TypeError(refusal.slice(__EGRESS_REFUSAL_MARKER.length));
    }
    // Fetch-scoped host TypeError marker (#383, #393).
    if (typeof refusal === "string" && refusal.startsWith(__FETCH_TYPE_ERROR_MARKER)) {
      throw new TypeError(refusal.slice(__FETCH_TYPE_ERROR_MARKER.length));
    }
    throw error;
  }
  const r = typeof raw === "string" ? JSON.parse(raw) : raw;
  // Direct network responses always carry a stream id. A transferred
  // globalOutbound Fetcher can answer with an inline body, as service
  // bindings do, so preserve both response representations -- except for a
  // null-body status, where workerd's response has no body at all (#165).
  const responseBody = __hostReplyBody(r.status, r, req.method);
  const response = new Response(
    responseBody,
    { status: r.status, headers: r.headers },
  );
  // A followed redirect reports where it landed (#173). The host compares
  // its final URL with the one it sent; a manual response keeps the
  // requested URL, as workerd's does.
  __cello.$$responseState(response).url =
    r.url !== undefined ? r.url : __requestState(req).url;
  __cello.$$responseState(response).redirected = r.redirected === true;
  if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) return response;
  const hostDeadline =
    typeof r.fetchDeadlineMs === "number" && Number.isFinite(r.fetchDeadlineMs)
      ? r.fetchDeadlineMs
      : chainDeadline;
  return await __followServiceRedirect(
    response,
    req,
    req.redirect === "follow" ? () => __serviceRedirectState(req) : null,
    (url, nextInit, nextChainDeadline) =>
      __fetchImpl(url, nextInit, nextChainDeadline),
    hostDeadline,
  );
};
globalThis.fetch = {
  // Method shorthand keeps fetch non-constructable like workerd, with length
  // 0; only the two public arguments are forwarded.
  fetch() {
    return __fetchImpl(arguments[0], arguments[1]);
  },
}.fetch;
const __fetchWebSocketUpgrade = __cello.__fetchWebSocketUpgrade =
  async (req) => {
  const scope = __currentActorScope();
  const id = __ws_alloc();
  const socket = __makeSocket(id);
  const socketState = __wsState(socket);
  socketState.outbound = true;
  socketState.polled = !scope;
  // Cell events can arrive before the upgrade promise resolves. Keep them
  // on the socket, never on the transport that must still read peer EOF.
  socketState.beforeAccept = { messages: [], bytes: 0, close: null };
  socketState.url = req.url;
  socketState.connecting = true;
  __wsSyncState(socketState);
  __sockets.set(id, socket);
  // A fetch-upgrade dial is not accepted yet, so its reply policy is
  // announced by accept(); announcing the compat default here would auto-echo
  // a Close that arrives before accept({allowHalfOpen: true}).
  let raw;
  try {
    raw = JSON.parse(await __ws_upgrade(
      id,
      scope,
      req.url,
      // The iterator, not the header list, unlike every other outbound
      // path. The handshake builder on the host side puts these into a
      // `HeaderMap` with `insert`, which replaces, and it reads the
      // offered subprotocols with a first-match `find`. Both would drop
      // every repeat but one. Sending the combined form keeps
      // `Sec-WebSocket-Protocol: a` plus `: b` meaning `a, b`, which is
      // what the peer must see. Moving this to the header list needs the
      // host to append instead, so it is a separate change.
      JSON.stringify(Array.from(req.headers)),
    ));
  } catch (error) {
    __sockets.delete(id);
    throw error;
  }
  if (!raw.upgraded) {
    // The server answered without upgrading. That is an ordinary response,
    // not a connection error, and it is returned unchanged.
    __sockets.delete(id);
    const response = new Response(new Uint8Array(raw.body), {
      status: raw.status,
      headers: raw.headers,
    });
    __cello.$$setResponseUrl(response, req.url);
    return response;
  }
  socketState.protocol = raw.protocol ?? "";
  // The upgrade is established. workerd's adapter is now waiting for
  // accept()/state.acceptWebSocket(), which still reports OPEN until it is
  // claimed (send()/close() refuse like every unaccepted socket).
  socketState.connecting = false;
  __wsSyncState(socketState);
  // The host decides who drains the socket: it registered a pull queue only
  // for a socket no cell owns, and recovered the dial's cell for a
  // post-response continuation (#254). Adopt that answer instead of the
  // actor-scope guess, which is empty exactly there.
  socketState.polled = raw.pull === true;
  // Polled sockets are never host-pushed: the host registered their pull
  // queue, so frames and the close arrive through `__ws_next` on the pump,
  // and the pump starts at `accept()` already holding them. Only the
  // cell-pushed path buffers here, and its cell names the backlog budget.
  if (socketState.polled) socketState.beforeAccept = null;
  else __wsRebindScope(socketState, raw.scope ?? scope);
  // The socket is already bound to the host id, so it can ride the
  // constructor: a 101 without a WebSocket (or an internal upgrade target)
  // is refused, and setting it afterwards threw there (#165).
  const response = new Response(null, { status: 101, webSocket: socket });
  __cello.$$setResponseUrl(response, req.url);
  return response;
};
__cello.__makeAssetsBinding = (script) => ({
  async fetch(input, init) {
    const req = input instanceof Request ? new Request(input, init) : new Request(input, init);
    const rawAsset = await __asset_fetch(
      script,
      req.method,
      req.url,
      JSON.stringify(Array.from(req.headers)),
    );
    const r = typeof rawAsset === "string" ? JSON.parse(rawAsset) : rawAsset;
    // An asset 304 answers with no body, as workerd's does (#165).
    const responseBody = __hostReplyBody(r.status, r, req.method);
    const response = new Response(
      responseBody,
      { status: r.status, headers: r.headers },
    );
    __cello.$$setResponseUrl(response, req.url);
    return response;
  },
});
// An `r2_buckets` binding, served out of the fleet bucket under the
// reserved `r2/<bucketName>/` prefix. cello runs on blob storage rather
// than providing it, so a binding gets the store the node already holds
// credentials for; a node started without a bucket has nowhere to put a
// blob and every method says so.
//
// The whole `R2Bucket` surface is here: `head`, `get`, `put`, `delete`,
// `list`, `createMultipartUpload` and `resumeMultipartUpload`, with
// `httpMetadata`, `customMetadata`, `checksums`, `storageClass`, `onlyIf`
// and every range spelling. What Cello cannot honor still fails loudly
// rather than pretending -- a silent gap is the failure mode the binding
// is written to avoid. Those are `ssecKey` (cello has no customer-key
// encryption), a conditional `put` of a body too big for one request, and
// a multipart upload resumed on a node other than the one that opened it.
const __r2Reject = (bucket, method, detail) => {
  throw new Error(
    `R2 ${method} is not implemented in Cello (binding ${bucket})` +
      (detail ? `: ${detail}` : ""),
  );
};
// R2's own error shape: `<method>: <text> (<code>)`. A Worker matches the
// code and the text, so an error R2 defines is rendered exactly, not in
// Cello's own words.
const __r2Failure = (method, text, code) =>
  new Error(`${method}: ${text} (${code})`);
// An options dictionary, converted as workerd's JSG converts one: an absent
// or null argument is the empty dictionary, an object (a plain one, an array,
// a Date, a function) is the dictionary its own properties spell, and any
// other argument is the WebIDL refusal. Interpreting a string or a number as
// "no options" turned a typo into a silently different read or write.
const __bindingOptions = (value, method, target, position, type) => {
  if (value === undefined || value === null) return {};
  const kind = typeof value;
  if (kind === "object" || kind === "function") return value;
  throw new TypeError(
    `Failed to execute '${method}' on '${target}': parameter ${position} ` +
      `is not of type '${type}'.`,
  );
};
// One field of an options dictionary, converted as JSG converts a
// non-coercible field: a present value of another type is refused, and a
// missing one leaves the default.
const __boundStringField = (options, field, type, absent) => {
  const value = options[field];
  if (value === undefined) return absent;
  if (typeof value !== "string") throw __boundFieldType(field, type);
  return value;
};
const __boundFieldType = (field, type) =>
  new TypeError(
    `Incorrect type for the '${field}' field on 'ListOptions': the provided ` +
      `value is not of type '${type}'.`,
  );
// One numeric field of an options dictionary, converted as JSG converts an
// `int`: a non-finite value becomes 0 (a JS bitwise conversion would), a
// finite value outside int32 is refused, and a fractional one truncates.
const __boundInt32 = (value) => {
  // WebIDL's number conversion refuses a BigInt; `Number(5n)` would answer 5.
  if (typeof value === "bigint")
    throw new TypeError("Cannot convert a BigInt value to a number");
  const number = Number(value);
  if (!Number.isFinite(number)) return 0;
  if (number < -2147483648 || number > 2147483647) {
    throw new TypeError(
      "Value out of range. Must be between -2147483648 and 2147483647 " +
        "(inclusive).",
    );
  }
  return Math.trunc(number);
};
// R2's key rules, checked here so a key the real thing refuses is refused
// here too rather than quietly written.
const __r2Key = (binding, method, key) => {
  const text = String(key);
  // A `.` or `..` segment is not an object name to R2: the key is mapped
  // into the store as `r2/<bucket>/<key>`, so a segment the store would
  // resolve is refused here, before any write. Checked before the length,
  // because R2 reports a long key holding one as an invalid name too.
  if (text.split("/").some((segment) => segment === "." || segment === "..")) {
    throw __r2Failure(method, "The specified object name is not valid.", 10020);
  }
  const length = new TextEncoder().encode(text).length;
  if (length === 0 || length > 1024) {
    throw new Error(
      `R2 ${method} (binding ${binding}): a key is 1 to 1024 bytes, not ${length}`,
    );
  }
  return text;
};
const __r2Hex = (value) => {
  if (typeof value === "string") return value.trim().toLowerCase();
  const bytes = __hostChunk(
    value, "an R2 checksum is an ArrayBuffer or a typed array");
  if (!bytes) return null;
  let out = "";
  for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
  return out;
};
const __r2Bytes = (hex) => {
  const out = new Uint8Array(hex.length >> 1);
  for (let at = 0; at < out.length; at++) {
    out[at] = parseInt(hex.substr(at * 2, 2), 16);
  }
  return out.buffer;
};
// Read a `ReadableStream` to one `Uint8Array`. Bodies drained this way
// are the ones the caller asked to have whole.
const __r2Drain = async (stream) => {
  const reader = stream.getReader();
  const chunks = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    total += value.length;
  }
  const out = new Uint8Array(total);
  let at = 0;
  for (const chunk of chunks) {
    out.set(chunk, at);
    at += chunk.length;
  }
  return out;
};
const __r2Ms = (value) => {
  if (value === undefined || value === null) return undefined;
  const ms = value instanceof Date ? value.getTime() : Number(value);
  return Number.isFinite(ms) ? ms : undefined;
};
// `httpMetadata` is either an `R2HTTPMetadata` or a `Headers`, and R2
// takes both on the way in.
const __r2Http = (value) => {
  if (value === undefined || value === null) return {};
  const from = (name, key) =>
    typeof value.get === "function" ? value.get(name) ?? undefined : value[key];
  const http = {
    contentType: from("content-type", "contentType"),
    contentLanguage: from("content-language", "contentLanguage"),
    contentDisposition: from("content-disposition", "contentDisposition"),
    contentEncoding: from("content-encoding", "contentEncoding"),
    cacheControl: from("cache-control", "cacheControl"),
    cacheExpiry: __r2Ms(
      typeof value.get === "function" ? value.get("expires") : value.cacheExpiry,
    ),
  };
  for (const [name, entry] of Object.entries(http)) {
    if (entry === undefined || entry === null) delete http[name];
    else if (name !== "cacheExpiry") http[name] = String(entry);
  }
  return http;
};
// `onlyIf` is either an `R2Conditional` or a `Headers`; the header
// spelling of "only if it has not changed since" is If-Unmodified-Since,
// which is `uploadedBefore`.
const __r2OnlyIf = (value) => {
  if (value === undefined || value === null) return undefined;
  const only = typeof value.get === "function"
    ? {
      etagMatches: value.get("if-match") ?? undefined,
      etagDoesNotMatch: value.get("if-none-match") ?? undefined,
      uploadedAfter: __r2Ms(Date.parse(value.get("if-modified-since") ?? "")),
      uploadedBefore: __r2Ms(Date.parse(value.get("if-unmodified-since") ?? "")),
    }
    : {
      etagMatches: value.etagMatches,
      etagDoesNotMatch: value.etagDoesNotMatch,
      uploadedAfter: __r2Ms(value.uploadedAfter),
      uploadedBefore: __r2Ms(value.uploadedBefore),
    };
  for (const [name, entry] of Object.entries(only)) {
    if (entry === undefined || entry === null || Number.isNaN(entry)) {
      delete only[name];
    } else if (name.startsWith("etag")) {
      const etag = String(entry);
      // `R2Object.etag` is unquoted; `httpEtag` is the quoted spelling for
      // HTTP headers, which a conditional takes unquoted. R2 refuses the
      // quoted form rather than quietly accepting a value a deployed node
      // rejects.
      if (etag.length >= 2 && etag.startsWith('"') && etag.endsWith('"')) {
        throw new TypeError(
          `Conditional ETag should not be wrapped in quotes (${etag}).`,
        );
      }
      only[name] = etag;
    }
  }
  return Object.keys(only).length ? only : undefined;
};
// A range is an `R2Range` or a `Headers` carrying a Range header. R2
// takes `offset` alone, `length` alone, both, or `suffix`.
const __r2Range = (binding, value) => {
  if (value === undefined || value === null) return undefined;
  if (typeof value.get === "function") {
    const header = value.get("range");
    if (!header) return undefined;
    const parsed = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
    if (!parsed) {
      __r2Reject(binding, "get(range)", `cello cannot parse ${header}`);
    }
    const [, first, last] = parsed;
    if (first === "") return { suffix: Number(last) };
    if (last === "") return { offset: Number(first) };
    return { offset: Number(first), length: Number(last) - Number(first) + 1 };
  }
  const range = {};
  if (value.suffix !== undefined && value.suffix !== null) {
    range.suffix = Number(value.suffix);
  }
  if (value.offset !== undefined && value.offset !== null) {
    range.offset = Number(value.offset);
  }
  if (value.length !== undefined && value.length !== null) {
    range.length = Number(value.length);
  }
  for (const [name, entry] of Object.entries(range)) {
    if (!Number.isFinite(entry) || entry < 0) {
      __r2Reject(binding, "get(range)", `\`${name}\` must be a whole number`);
    }
  }
  return Object.keys(range).length ? range : undefined;
};
// R2 hashes an object's bytes and hands the digests back as
// `ArrayBuffer`s, with a `toJSON()` that spells them in hex.
const __r2Checksums = (hex) => {
  const checksums = {
    toJSON() {
      const json = {};
      for (const [name, digest] of Object.entries(hex)) json[name] = digest;
      return json;
    },
  };
  for (const [name, digest] of Object.entries(hex)) {
    checksums[name] = __r2Bytes(digest);
  }
  return checksums;
};
// One object as R2 describes it. `object` is the host's record; `body`,
// when there is one, makes this an `R2ObjectBody`.
const __r2Object = (object, body) => {
  const http = { ...object.http };
  if (http.cacheExpiry !== undefined) {
    http.cacheExpiry = new Date(http.cacheExpiry);
  }
  const etag = object.etag ? String(object.etag).replace(/^"|"$/g, "") : "";
  const r2 = {
    key: object.key,
    version: object.version ?? etag,
    size: object.size,
    etag,
    httpEtag: etag ? `"${etag}"` : "",
    uploaded: new Date(object.uploaded),
    httpMetadata: http,
    customMetadata: object.custom ?? {},
    checksums: __r2Checksums(object.checksums ?? {}),
    storageClass: object.storageClass ?? "Standard",
    // R2 fills the response headers from the object's own metadata, which
    // is what makes `return new Response(object.body, { headers })` serve
    // a stored file correctly.
    writeHttpMetadata(headers) {
      const write = (name, value) => {
        if (value !== undefined && value !== null) headers.set(name, value);
      };
      write("content-type", http.contentType);
      write("content-language", http.contentLanguage);
      write("content-disposition", http.contentDisposition);
      write("content-encoding", http.contentEncoding);
      write("cache-control", http.cacheControl);
      if (http.cacheExpiry !== undefined) {
        headers.set("expires", http.cacheExpiry.toUTCString());
      }
    },
  };
  if (object.range) r2.range = { ...object.range };
  if (!body) return r2;
  const drain = () => __r2Drain(body);
  r2.body = body;
  Object.defineProperty(r2, "bodyUsed", {
    get: () => body.locked ||
      __cello.$$readableState(body).disturbed,
  });
  r2.arrayBuffer = async () => (await drain()).buffer;
  r2.bytes = drain;
  r2.text = async () => new TextDecoder().decode(await drain());
  r2.json = async () => JSON.parse(new TextDecoder().decode(await drain()));
  r2.blob = async () => new Blob([await drain()]);
  return r2;
};
// The write-side options every writing method shares, in the shape the
// host ops read.
const __r2WriteOptions = (binding, method, options) => {
  const o = options ?? {};
  if (o.ssecKey !== undefined) {
    __r2Reject(
      binding,
      `${method}(ssecKey)`,
      "cello has no customer-key encryption",
    );
  }
  const custom = {};
  let customBytes = 0;
  const encoder = new TextEncoder();
  for (const [name, value] of Object.entries(o.customMetadata ?? {})) {
    custom[name] = String(value);
    customBytes += encoder.encode(name).length +
      encoder.encode(custom[name]).length;
  }
  // R2 caps the user metadata headers; past the cap a real bucket refuses
  // the write, so the local store must too rather than answer a put that
  // only ever worked in development.
  if (customBytes > 8192) {
    throw __r2Failure(
      method,
      "Your metadata headers exceed the maximum allowed metadata size.",
      10012,
    );
  }
  const verify = {};
  for (const name of ["md5", "sha1", "sha256", "sha384", "sha512"]) {
    if (o[name] === undefined || o[name] === null) continue;
    const hex = __r2Hex(o[name]);
    if (hex === null) {
      __r2Reject(
        binding,
        `${method}(${name})`,
        "a checksum is hex or an ArrayBuffer",
      );
    }
    verify[name] = hex;
  }
  const storageClass = o.storageClass === undefined || o.storageClass === null
    ? undefined
    : String(o.storageClass);
  if (storageClass !== undefined &&
    !["Standard", "InfrequentAccess"].includes(storageClass)
  ) {
    __r2Reject(
      binding,
      `${method}(storageClass)`,
      `${storageClass} is not an R2 storage class`,
    );
  }
  return {
    http: __r2Http(o.httpMetadata),
    custom,
    storageClass,
    onlyIf: __r2OnlyIf(o.onlyIf),
    verify,
  };
};
// A `put` body, as either the bytes to send in one request or the stream
// to feed the host chunk by chunk. R2 takes all of these.
const __r2Value = async (binding, value) => {
  if (value === undefined || value === null) return new Uint8Array(0);
  if (typeof value === "string") return new TextEncoder().encode(value);
  const bytes = __hostChunk(
    value, "an R2 body is an ArrayBuffer or a typed array");
  if (bytes !== null) return bytes;
  if (typeof Blob !== "undefined" && value instanceof Blob) {
    return new Uint8Array(await value.arrayBuffer());
  }
  if (value && typeof value.getReader === "function") return value;
  return __r2Reject(
    binding,
    "put",
    "a body is a string, an ArrayBuffer, a view, a Blob, a ReadableStream, or null",
  );
};
// Feed a `ReadableStream` body to the host one chunk at a time. The host
// writes one request when the whole body fits in a part and a multipart
// upload when it does not, so a Worker can stream a body far larger than
// its heap.
const __r2PutStream = async (bucketName, key, stream, options) => {
  const id = Number(await __r2_put_begin(bucketName, key, JSON.stringify(options)));
  const reader = stream.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      const bytes = __hostChunk(
        value, "an R2 body stream must yield bytes");
      if (bytes === null)
        throw new TypeError("an R2 body stream must yield bytes");
      if (bytes.byteLength === 0) continue;
      await __r2_put_chunk(id, bytes);
    }
  } catch (error) {
    await __r2_put_end(id, true);
    throw error;
  }
  return JSON.parse(await __r2_put_end(id, false));
};
// One open multipart upload. `id` resolves to the host's upload id, so
// `resumeMultipartUpload` can hand back a handle without awaiting -- as R2
// does -- and surface a bad id on the first method that uses it.
const __r2Multipart = (binding, bucketName, key, id) => ({
  key,
  get uploadId() {
    return String(id.value ?? "");
  },
  async uploadPart(partNumber, value, options) {
    if (options?.ssecKey !== undefined) {
      __r2Reject(binding, "uploadPart(ssecKey)", "cello has no customer-key encryption");
    }
    const body = await __r2Value(binding, value);
    const bytes = body instanceof Uint8Array ? body : await __r2Drain(body);
    const r = JSON.parse(await __r2_mp_part(await id.host, partNumber | 0, bytes));
    // The object store owns the part list this completion acts on, so it
    // never hands back a part etag to name one with.
    return { partNumber: r.partNumber, etag: "" };
  },
  async complete(parts) {
    const numbers = (parts ?? []).map((part) => part.partNumber | 0);
    return __r2Object(JSON.parse(
      await __r2_mp_complete(await id.host, JSON.stringify(numbers)),
    ));
  },
  async abort() {
    await __r2_mp_abort(await id.host);
  },
});
// R2 bucket state is a module-private WeakMap, and the seven R2 operations
// are prototype members: workerd's binding has no own property and no host
// helper in its shape (#206).
const __r2BucketStates = new __primWeakMap();
// A module-private token: the interface is guest-constructible by name (as
// workerd's is), but only the host's factory can mint one, so a tenant cannot
// forge a bucket for a name its script was never granted.
const __r2Create = Symbol("cello.R2Bucket.create");
