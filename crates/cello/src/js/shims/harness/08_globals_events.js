// ---- Performance ---------------------------------------------------------
// Workerd's clock is I/O-bound: `Date.now()` and `performance.now()` both
// read the turn's last-I/O timestamp, so neither advances while JavaScript
// runs. The entry/observer surface is bookkeeping on top of that clock.
const __perfData = new WeakMap();
const __perfEntries = [];
const __perfToken = Symbol("cello.Performance");
const __perfEntryToken = Symbol("cello.PerformanceEntry");
const __perfListToken = Symbol("cello.PerformanceObserverEntryList");
const __perfMarkToken = Symbol("cello.PerformanceMark");
// The read-only attributes of the PerformanceTiming interface. The User
// Timing spec resolves these names from navigation timing, which exists only
// in a Window, so measure() rejects them even when a mark of that name exists.
const __perfTimingNames = new Set([
  "navigationStart", "unloadEventStart", "unloadEventEnd", "redirectStart",
  "redirectEnd", "fetchStart", "domainLookupStart", "domainLookupEnd",
  "connectStart", "connectEnd", "secureConnectionStart", "requestStart",
  "responseStart", "responseEnd", "domLoading", "domInteractive",
  "domContentLoadedEventStart", "domContentLoadedEventEnd", "domComplete",
  "loadEventStart", "loadEventEnd",
]);
const __perfToNumber = (value) => +value;
const __perfRequireTimestamp = (time, what) => {
  if (time < 0) throw new TypeError(`The ${what} cannot be negative.`);
  return time;
};
// User Timing detail is `any`: a structured clone is stored on the entry, an
// uncloneable value throws DataCloneError before any entry is recorded, and
// an absent (undefined) detail reads back as null.
const __perfCloneDetail = (detail) =>
  detail === undefined ? undefined : __internalStructuredClone(detail);
const __perfMarkFields = (options) => {
  const detail = options.detail;
  const startRaw = options.startTime;
  const startTime = startRaw === undefined
    ? __ioTimestamp : __perfToNumber(startRaw);
  __perfRequireTimestamp(startTime, "startTime");
  return { startTime, detail: __perfCloneDetail(detail) };
};
const __perfConvertMark = (mark) => {
  if (__perfTimingNames.has(mark))
    throw new TypeError(
      `Cannot convert "${mark}" to a timestamp: PerformanceTiming ` +
      "attributes exist only in a Window.");
  const found = __perfEntries.find(
    (entry) => entry.entryType === "mark" && entry.name === mark);
  if (found === undefined)
    throw new __primDOMException(
      `The mark "${mark}" does not exist.`, "SyntaxError");
  return found.startTime;
};
const __perfRecord = (entry) => __perfData.get(entry);

class PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken)
      throw new TypeError("Illegal constructor");
  }
  get name() { return __perfRecord(this).name; }
  get entryType() { return __perfRecord(this).entryType; }
  get startTime() { return __perfRecord(this).startTime; }
  get duration() { return __perfRecord(this).duration; }
  toJSON() {
    const entry = __perfRecord(this);
    return {
      name: entry.name, entryType: entry.entryType,
      startTime: entry.startTime, duration: entry.duration,
    };
  }
  get [Symbol.toStringTag]() { return "PerformanceEntry"; }
}

// Workerd's PerformanceMark is the one constructible entry (mark() builds its
// entry through this class too, as workerd does).
class PerformanceMark extends PerformanceEntry {
  constructor(...args) {
    if (args[0] === __perfMarkToken) {
      super(__perfEntryToken);
      __perfData.set(this, args[1]);
      return;
    }
    if (args.length === 0)
      throw new TypeError(
        "Failed to construct 'PerformanceMark': constructor parameter 1 " +
        "is not of type 'string'.");
    const name = __jsString(args[0]);
    if (args[1] !== undefined && args[1] !== null &&
        typeof args[1] !== "object" && typeof args[1] !== "function")
      throw new TypeError(
        "Failed to construct 'PerformanceMark': constructor parameter 2 " +
        "is not of type 'Options'.");
    const options = args[1] == null ? {} : args[1];
    const fields = __perfMarkFields(options);
    super(__perfEntryToken);
    __perfData.set(this, {
      name,
      entryType: "mark",
      startTime: fields.startTime,
      duration: 0,
      detail: fields.detail,
    });
  }
  get detail() {
    const detail = __perfRecord(this).detail;
    return detail === undefined ? null : detail;
  }
  toJSON() {
    const entry = __perfRecord(this);
    const out = {
      name: entry.name, entryType: entry.entryType,
      startTime: entry.startTime, duration: entry.duration,
    };
    if (entry.detail !== undefined) out.detail = entry.detail;
    return out;
  }
  get [Symbol.toStringTag]() { return "PerformanceMark"; }
}

class PerformanceMeasure extends PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken)
      throw new TypeError("Illegal constructor");
    super(__perfEntryToken);
  }
  get detail() {
    const detail = __perfRecord(this).detail;
    return detail === undefined ? null : detail;
  }
  toJSON() {
    const entry = __perfRecord(this);
    const out = {
      name: entry.name, entryType: entry.entryType,
      startTime: entry.startTime, duration: entry.duration,
    };
    if (entry.detail !== undefined) out.detail = entry.detail;
    return out;
  }
  get [Symbol.toStringTag]() { return "PerformanceMeasure"; }
}

class PerformanceResourceTiming extends PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken)
      throw new TypeError("Illegal constructor");
    super(__perfEntryToken);
  }
  get initiatorType() { return __perfRecord(this).initiatorType; }
  get nextHopProtocol() { return ""; }
  get workerStart() { return 0; }
  get redirectStart() { return 0; }
  get redirectEnd() { return 0; }
  get fetchStart() { return 0; }
  get domainLookupStart() { return 0; }
  get domainLookupEnd() { return 0; }
  get connectStart() { return 0; }
  get connectEnd() { return 0; }
  get secureConnectionStart() { return 0; }
  get requestStart() { return 0; }
  get responseStart() { return 0; }
  get responseStatus() { return 0; }
  get responseEnd() { return 0; }
  get transferSize() { return 0; }
  get encodedBodySize() { return 0; }
  get decodedBodySize() { return 0; }
  get [Symbol.toStringTag]() { return "PerformanceResourceTiming"; }
}

// Workerd's nodeTiming is a PerformanceNodeTiming whose fields carry zeros
// (there is no libuv loop here); the shape is what code reads.
class PerformanceNodeTiming extends PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken)
      throw new TypeError("Illegal constructor");
    super(__perfEntryToken);
    const fields = {
      nodeStart: 0, v8Start: 0, bootstrapComplete: 0, environment: 0,
      loopStart: 0, loopExit: 0, idleTime: 0,
      uvMetricsInfo: { loopCount: 0, events: 0, eventsWaiting: 0 },
    };
    __perfData.set(this, {
      name: "node", entryType: "node", startTime: 0, duration: 0, ...fields,
    });
    for (const key of Object.keys(fields)) {
      Object.defineProperty(this, key, {
        value: fields[key], enumerable: true, writable: false,
        configurable: true,
      });
    }
  }
  toJSON() {
    const entry = __perfRecord(this);
    return {
      name: entry.name, entryType: entry.entryType,
      startTime: entry.startTime, duration: entry.duration,
      nodeStart: entry.nodeStart, v8Start: entry.v8Start,
      bootstrapComplete: entry.bootstrapComplete,
      environment: entry.environment, loopStart: entry.loopStart,
      loopExit: entry.loopExit, idleTime: entry.idleTime,
      uvMetricsInfo: entry.uvMetricsInfo,
    };
  }
  get [Symbol.toStringTag]() { return "PerformanceNodeTiming"; }
}

// An EventCounts is a Map in shape only; the prototype members are its own,
// as workerd's are.
class EventCounts {
  #map = new Map();
  get size() { return this.#map.size; }
  get(key) { return this.#map.get(key); }
  has(key) { return this.#map.has(key); }
  entries() { return this.#map.entries(); }
  keys() { return this.#map.keys(); }
  values() { return this.#map.values(); }
  forEach(callback, thisArg) { this.#map.forEach(callback, thisArg); }
  get [Symbol.toStringTag]() { return "EventCounts"; }
}

class PerformanceObserverEntryList {
  #entries;
  constructor(...args) {
    if (args[0] !== __perfListToken)
      throw new TypeError("Illegal constructor");
  }
  getEntries() { return (this.#entries ?? []).slice(); }
  getEntriesByType(type) {
    return (this.#entries ?? []).filter(
      (entry) => entry.entryType === String(type));
  }
  getEntriesByName(name, type) {
    return (this.#entries ?? []).filter(
      (entry) => entry.name === String(name) &&
        (type === undefined || entry.entryType === String(type)));
  }
  get [Symbol.toStringTag]() { return "PerformanceObserverEntryList"; }
}

// Workerd's PerformanceObserver never delivers a callback inside a request
// (measured: a mark, a real timer turn and a takeRecords all leave the
// callback unrun), so this one records nothing and hands back an empty
// array. Feature detection and construction are what code exercises.
// supportedEntryTypes is installed natively by the bootstrap as a
// non-writable accessor returning a fresh array, matching workerd's JSG
// static property without a user-detectable wrapper.
class PerformanceObserver {
  #callback;
  constructor(...args) { this.#callback = args[0]; }
  observe() {}
  disconnect() {}
  takeRecords() { return []; }
  get [Symbol.toStringTag]() { return "PerformanceObserver"; }
}

class Performance extends EventTarget {
  #nodeTiming;
  constructor(...args) {
    if (args[0] !== __perfToken)
      throw new TypeError("Illegal constructor");
    super();
    this.#nodeTiming = new PerformanceNodeTiming(__perfEntryToken);
  }
  get timeOrigin() { return 0; }
  now() { return __ioTimestamp; }
  get eventCounts() { return __eventCounts; }
  clearMarks(name) {
    __perfClear("mark", name);
  }
  clearMeasures(name) {
    __perfClear("measure", name);
  }
  clearResourceTimings() {
    __perfClear("resource", undefined);
  }
  getEntries() { return __perfEntries.slice(); }
  getEntriesByName(name, type) {
    return __perfEntries.filter(
      (entry) => entry.name === String(name) &&
        (type === undefined || entry.entryType === String(type)));
  }
  getEntriesByType(type) {
    return __perfEntries.filter(
      (entry) => entry.entryType === String(type));
  }
  mark(...args) {
    if (args.length === 0)
      throw new TypeError(
        "Failed to execute 'mark' on 'Performance': parameter 1 is not " +
        "of type 'string'.");
    const name = __jsString(args[0]);
    const options =
      __bindingOptions(args[1], "mark", "Performance", 2, "Options");
    const fields = __perfMarkFields(options);
    const entry = new PerformanceMark(__perfMarkToken, {
      name,
      entryType: "mark",
      startTime: fields.startTime,
      duration: 0,
      detail: fields.detail,
    });
    __perfEntries.push(entry);
    return entry;
  }
  measure(...args) {
    if (args.length === 0)
      throw new TypeError(
        "Failed to execute 'measure' on 'Performance': parameter 1 is " +
        "not of type 'string'.");
    const name = __jsString(args[0]);
    const second = args[1];
    let options = null;
    let startMark;
    if (second === undefined || second === null) {
      // No options and no start mark.
    } else if (typeof second === "object" || typeof second === "function") {
      options = second;
    } else {
      startMark = __jsString(second);
    }
    let startVal;
    let endVal;
    let durationVal;
    let hasStart = false;
    let hasEnd = false;
    let hasDuration = false;
    let hasDetail = false;
    let detailRaw;
    if (options !== null) {
      detailRaw = options.detail;
      const startRaw = options.start;
      const durationRaw = options.duration;
      const endRaw = options.end;
      hasDetail = detailRaw !== undefined;
      hasStart = startRaw !== undefined;
      hasEnd = endRaw !== undefined;
      hasDuration = durationRaw !== undefined;
      if (hasStart) startVal = __perfToNumber(startRaw);
      if (hasEnd) endVal = __perfToNumber(endRaw);
      if (hasDuration) durationVal = __perfToNumber(durationRaw);
    }
    // Workerd converts the options dictionary before the end-mark argument.
    const endMark = args[2] === undefined ? undefined : __jsString(args[2]);
    if (options !== null && (hasStart || hasEnd || hasDuration || hasDetail)) {
      if (endMark !== undefined)
        throw new TypeError(
          "measure() cannot take both an options object and an end mark.");
      if (!hasStart && !hasEnd)
        throw new TypeError(
          "The measure options must include start or end.");
      if (hasStart && hasEnd && hasDuration)
        throw new TypeError(
          "The measure options cannot include start, end and duration " +
          "together.");
    }
    if (hasStart) __perfRequireTimestamp(startVal, "start");
    if (hasEnd) __perfRequireTimestamp(endVal, "end");
    if (hasDuration) __perfRequireTimestamp(durationVal, "duration");
    let endTime;
    if (endMark !== undefined) endTime = __perfConvertMark(endMark);
    else if (hasEnd) endTime = endVal;
    else if (hasStart && hasDuration) endTime = startVal + durationVal;
    else endTime = __ioTimestamp;
    let startTime;
    if (hasStart) startTime = startVal;
    else if (hasDuration && hasEnd) startTime = endVal - durationVal;
    else if (startMark !== undefined)
      startTime = __perfConvertMark(startMark);
    else startTime = 0;
    const detail = hasDetail ? __perfCloneDetail(detailRaw) : undefined;
    const duration = endTime >= startTime ? endTime - startTime : 0;
    const entry = new PerformanceMeasure(__perfEntryToken);
    __perfData.set(entry, {
      name, entryType: "measure", startTime, duration, detail,
    });
    __perfEntries.push(entry);
    return entry;
  }
  setResourceTimingBufferSize() {}
  toJSON() { return { timeOrigin: 0 }; }
  get nodeTiming() { return this.#nodeTiming; }
  eventLoopUtilization() {
    return { idle: 0, active: 0, utilization: 0 };
  }
  markResourceTiming() {}
  timerify(...args) {
    const fn = args[0];
    if (typeof fn !== "function")
      throw new TypeError(
        "Failed to execute 'timerify' on 'Performance': parameter 1 is " +
        "not of type 'function'.");
    const wrapped = function (...inner) { return fn.apply(this, inner); };
    Object.defineProperty(wrapped, "name", { value: "", configurable: true });
    Object.defineProperty(wrapped, "length", {
      value: fn.length, configurable: true,
    });
    return wrapped;
  }
  get [Symbol.toStringTag]() { return "Performance"; }
}
const __perfClear = (entryType, name) => {
  for (let index = __perfEntries.length - 1; index >= 0; index--) {
    const entry = __perfEntries[index];
    if (entry.entryType !== entryType) continue;
    if (name !== undefined && entry.name !== String(name)) continue;
    __perfEntries.splice(index, 1);
  }
};
const __eventCounts = new EventCounts();
globalThis.PerformanceEntry = PerformanceEntry;
globalThis.PerformanceMark = PerformanceMark;
globalThis.PerformanceMeasure = PerformanceMeasure;
globalThis.PerformanceResourceTiming = PerformanceResourceTiming;
globalThis.PerformanceObserverEntryList = PerformanceObserverEntryList;
globalThis.PerformanceObserver = PerformanceObserver;
globalThis.Performance = Performance;
globalThis.performance = new Performance(__perfToken);
__cello.__advanceIoTime = (timestamp) => {
  __ioTimestamp = timestamp;
};
// Workerd ServiceWorkerGlobalScope: `self` is the global scope, as a writable,
// enumerable data property. Libraries probe it to find the global, and
// @cloudflare/worker-bundler throws when it is absent.
globalThis.self = globalThis;
// Navigator: the five values are own, non-writable data properties of the
// one instance, and `sendBeacon` is the only prototype member (workerd
// installs it that way). `platform` is the empty string there.
const __navigatorToken = Symbol("cello.Navigator");
class Navigator {
  constructor(...args) {
    if (args[0] !== __navigatorToken)
      throw new TypeError("Illegal constructor");
    const own = (value) => ({
      value, enumerable: true, writable: false, configurable: true,
    });
    Object.defineProperties(this, {
      languages: own(["en"]),
      language: own("en"),
      platform: own(""),
      hardwareConcurrency: own(1),
      userAgent: own("Cloudflare-Workers"),
    });
  }
  // Workerd queues a POST and reports whether it was queued; the request's
  // own failure never reaches the caller. A data: URL stays inside the
  // isolate, so a probe of the return value sends nothing outward.
  sendBeacon(...args) {
    if (args.length === 0)
      throw new TypeError(
        "Failed to execute 'sendBeacon' on 'Navigator': parameter 1 is " +
        "not of type 'string'.");
    const url = String(args[0]);
    try {
      Promise.resolve(fetch(url, { method: "POST", body: args[1] ?? null }))
        .catch(() => {});
    } catch { /* queueing never throws */ }
    return true;
  }
  get [Symbol.toStringTag]() { return "Navigator"; }
}
globalThis.Navigator = Navigator;
globalThis.navigator = new Navigator(__navigatorToken);
// The remaining interface constructors workerd exposes. Each exists so
// feature detection and `instanceof` agree; only PerformanceMark and
// PerformanceObserver are constructible from script.
const __illegal = () => {
  throw new TypeError("Illegal constructor");
};
const __interfaceToken = Symbol("cello.interface");
class FetchEvent extends ExtendableEvent {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  respondWith() {}
  passThroughOnException() {}
  get [Symbol.toStringTag]() { return "FetchEvent"; }
}
class ScheduledEvent extends ExtendableEvent {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  noRetry() {}
  get [Symbol.toStringTag]() { return "ScheduledEvent"; }
}
class TailEvent extends ExtendableEvent {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  get [Symbol.toStringTag]() { return "TailEvent"; }
}
class TraceEvent extends ExtendableEvent {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  get [Symbol.toStringTag]() { return "TailEvent"; }
}
class PromiseRejectionEvent extends Event {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  get [Symbol.toStringTag]() { return "PromiseRejectionEvent"; }
}
class WorkerGlobalScope extends EventTarget {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  get [Symbol.toStringTag]() { return "WorkerGlobalScope"; }
}
class ServiceWorkerGlobalScope extends WorkerGlobalScope {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  get [Symbol.toStringTag]() { return "ServiceWorkerGlobalScope"; }
}
class Crypto {
  constructor(...args) { if (args[0] !== __interfaceToken) __illegal(); }
  get [Symbol.toStringTag]() { return "Crypto"; }
}
globalThis.FetchEvent = FetchEvent;
globalThis.ScheduledEvent = ScheduledEvent;
globalThis.TailEvent = TailEvent;
globalThis.TraceEvent = TraceEvent;
// Workerd's TraceEvent carries TailEvent's name (a copy/paste in its
// interface table); the surface dump compares the function name, so match it.
Object.defineProperty(TraceEvent, "name", {
  value: "TailEvent", configurable: true,
});
globalThis.PromiseRejectionEvent = PromiseRejectionEvent;
globalThis.WorkerGlobalScope = WorkerGlobalScope;
globalThis.ServiceWorkerGlobalScope = ServiceWorkerGlobalScope;
// `Body` is the real mixin installed with Request/Response; assigning the
// empty stub here would orphan it, leaving `instanceof Body` false and
// `Body.prototype` with no members (#206).
globalThis.Crypto = Crypto;
// `origin` is a global string on workerd, not the per-request URL.
Object.defineProperty(globalThis, "origin", {
  value: "null", enumerable: true, writable: false, configurable: true,
});
// `reportError`'s message is workerd's `"Uncaught "` plus V8's no-side-effects
// describer (#228). The text comes from the host op `__detail_string`, which
// calls V8's `Object::NoSideEffectsToString`: it reads only data properties --
// never a guest `toString`, never a getter, never a Proxy trap -- and caps a
// long `Symbol.toStringTag` at 1000 characters. Describing the value here in
// JS would have to walk the prototype chain with `getOwnPropertyDescriptor`
// and `getPrototypeOf`, which a Proxy turns into guest code inside an API
// whose contract is that it runs none.
// reportError hands a value to the global "error" event. It is not a
// constructor and takes one required Value.
globalThis.reportError = function reportError(...args) {
  if (args.length === 0)
    throw new TypeError(
      "Failed to execute 'reportError' on 'ServiceWorkerGlobalScope': " +
      "parameter 1 is not of type 'Value'.");
  const value = args[0];
  const described = __detail_string(value);
  globalThis.dispatchEvent(new ErrorEvent("error", {
    // Workerd carries the value itself, whatever its type; only the message
    // is a description of it.
    error: value,
    message: "Uncaught " + (typeof described === "string" ? described : ""),
  }));
};
// Object URLs need a blob registry workerd does not implement either: both
// statics exist and throw its own message.
Object.defineProperties(URL, {
  createObjectURL: {
    value: function createObjectURL() {
      throw new Error("URL.createObjectURL() is not implemented");
    },
    enumerable: true, writable: true, configurable: true,
  },
  revokeObjectURL: {
    value: function revokeObjectURL() {
      throw new Error("URL.revokeObjectURL() is not implemented");
    },
    enumerable: true, writable: true, configurable: true,
  },
});
// The global object is a ServiceWorkerGlobalScope in workerd; a library that
// sniffs the tag (or Object.prototype.toString.call(globalThis)) expects it.
Object.defineProperty(globalThis, Symbol.toStringTag, {
  value: "ServiceWorkerGlobalScope", configurable: true,
});
if (!globalThis.queueMicrotask)
  globalThis.queueMicrotask = (f) => Promise.resolve().then(f);
if (!globalThis.scheduler)
  globalThis.scheduler = {
    wait: (ms) => new Promise((resolve) => setTimeout(resolve, Number(ms) || 0)),
  };
if (!globalThis.structuredClone) {
  // Module-private registry: prototype -> { serialize, brand }. There is no
  // symbol on a prototype, so a guest can neither discover the serializer nor
  // make an object look like a host object. `brand` is an internal-slot or
  // constructor-brand check, so `Object.create(Blob.prototype)` is plain data
  // and only a constructed instance is serialized as its host type.
  const hostRegistry = new __primWeakMap();
  const defineHostType = (prototype, serialize, brand) => {
    if (!__weakHas(hostRegistry, prototype)) {
      __weakSet(hostRegistry, prototype, { serialize, brand });
    }
  };
  const hostEntryOf = (value) => {
    if (value === null || typeof value !== "object") return undefined;
    let prototype = __primGetProto(value);
    while (prototype !== null) {
      const entry = __weakGet(hostRegistry, prototype);
      if (entry !== undefined) return entry;
      prototype = __primGetProto(prototype);
    }
    return undefined;
  };
  const isHostObject = (value) => {
    const entry = hostEntryOf(value);
    if (entry === undefined) return false;
    try {
      return entry.brand(value) === true;
    } catch {
      return false;
    }
  };
  const writeHostObject = (value) => {
    const entry = hostEntryOf(value);
    if (entry === undefined || entry.brand(value) !== true) {
      throw new DOMException(
        'Could not serialize object of type "Object". This type does not ' +
          "support serialization.", "DataCloneError");
    }
    if (entry.serialize === null) {
      throw new DOMException("Unsupported object type", "DataCloneError");
    }
    // The serializers read the instance through `this`.
    return entry.serialize.call(value);
  };
  const deserializers = {
    Blob: (data) => new Blob([data.bytes], { type: data.mimeType }),
    File: (data) => new File([data.bytes], data.name, {
      type: data.mimeType,
      lastModified: data.lastModified,
    }),
    DOMException: (data) => {
      const exception = new DOMException(data.message, data.name);
      if (data.stack !== undefined)
        __primDefineProp(exception, "stack", {
          value: data.stack, configurable: true, writable: true,
        });
      return exception;
    },
  };
  const reviveHostObject = (data) => {
    const type = data !== null && typeof data === "object"
      ? data.type : undefined;
    const revive = typeof type === "string" && __primHasOwn(deserializers, type)
      ? deserializers[type] : undefined;
    if (typeof revive !== "function") {
      throw new DOMException(
        `Could not serialize object of type "${String(type)}". This type ` +
          "does not support serialization.", "DataCloneError");
    }
    return revive(data);
  };
  // A brand helper for a type whose constructor records membership in a
  // module-private WeakSet. A runtime without that set falls back to the
  // captured `instanceof`, which is still enough to refuse, never to serialize
  // guest state.
  const brandOf = (name, constructor) =>
    typeof __cello[name] === "function"
      ? __cello[name]
      : (value) => __instanceOf(value, constructor);

  defineHostType(Blob.prototype, function() {
    return {
      type: "Blob", bytes: __cello.$$blobBytes(this),
      mimeType: this.type,
    };
  }, brandOf("__isBlobInstance", Blob));
  defineHostType(File.prototype, function() {
    return {
      type: "File", bytes: __cello.$$blobBytes(this),
      mimeType: this.type, name: this.name,
      lastModified: this.lastModified,
    };
  }, brandOf("__isFileInstance", File));
  defineHostType(DOMException.prototype, function() {
    return {
      type: "DOMException", message: this.message,
      name: this.name, stack: this.stack,
    };
  }, brandOf("__isDOMExceptionInstance", DOMException));

  globalThis.structuredClone = function(value, options) {
    if (arguments.length < 1)
      throw new TypeError(
        "Failed to execute 'structuredClone': 1 argument required");
    const transfer = options?.transfer === undefined
      ? [] : Array.from(options.transfer);
    const seen = new Set();
    for (let index = 0; index < transfer.length; index++) {
      const item = transfer[index];
      if (!(item instanceof ArrayBuffer))
        throw new DOMException(
          `Value at index ${index} is not transferable`, "DataCloneError");
      if (item.detached)
        throw new DOMException(
          `ArrayBuffer at index ${index} is already detached`,
          "DataCloneError");
      if (seen.has(item))
        throw new DOMException(
          `ArrayBuffer at index ${index} is a duplicate`, "DataCloneError");
      seen.add(item);
    }

    // Crypto and MessagePort load after this harness, so register the late
    // types on every call (registration is idempotent) before V8 traverses
    // the graph.
    if (typeof CryptoKey === "function") {
      // Workerd refuses a CryptoKey outright: a clone of a key would be a
      // second handle to the same material. The brand is the slot map, so a
      // guest `Object.create(CryptoKey.prototype)` is not affected.
      defineHostType(CryptoKey.prototype, function() {
        throw new DOMException(
          'Could not serialize object of type "CryptoKey". This type does ' +
            "not support serialization.", "DataCloneError");
      }, (key) => __cello.$$isCryptoKey(key));
    }
    // Types the runtime refuses to clone. They carry a constructor brand, so
    // a forged prototype clones as plain data as workerd does; a genuine
    // instance keeps the runtime's "Unsupported object type" refusal.
    // A tuple's optional third entry is the refusal text: a stream and a
    // bucket have their own in workerd, everything else answers the generic
    // "Unsupported object type" (#206).
    const brandFn = (name) => (v) =>
      typeof __cello[name] === "function" && __cello[name](v) === true;
    const unsupported = [
      [Request, (v) => __cello.$$isRequestInstance(v)],
      [Response, (v) => __cello.$$isResponseInstance(v)],
      [Headers, (v) => __cello.$$isHeadersInstance(v)],
      [FormData, (v) => __cello.$$isFormDataInstance(v)],
      [URL, brandOf("__isUrlInstance", URL)],
      [URLSearchParams, brandOf("__isUrlSearchParamsInstance", URLSearchParams)],
      [typeof MessagePort === "function" ? MessagePort : undefined,
        (v) => typeof __cello.$$isMessagePortInstance === "function" &&
          __cello.$$isMessagePortInstance(v)],
      [AbortSignal, (v) => __cello.$$isAbortSignalInstance(v)],
      // The interfaces whose state moved into private slots without a brand
      // entry: a genuine instance must refuse, not flatten to `{}` (#206).
      [globalThis.ReadableStream, brandFn("$$isReadableStream"),
        "ReadableStream can only be serialized for RPC"],
      [globalThis.WritableStream, brandFn("$$isWritableStream"),
        "WritableStream can only be serialized for RPC"],
      [globalThis.TransformStream, brandFn("$$isTransformStream"),
        (value) => 'Could not serialize object of type "' +
          __cello.$$transformTypeName(value) + '". This type does not ' +
          "support serialization."],
      [globalThis.R2Bucket, brandFn("$$isR2Bucket"),
        "An R2 bucket binding cannot be serialized."],
    ];
    for (const [constructor, brand, message] of unsupported) {
      if (typeof constructor !== "function") continue;
      // A message may be a function of the value: the subclass refuses under
      // its own interface name, as workerd reports it.
      defineHostType(constructor.prototype,
        message === undefined ? null : function() {
          throw new DOMException(
            typeof message === "function" ? message(this) : message,
            "DataCloneError");
        }, brand);
    }

    let result;
    try {
      result = __structured_clone(
        value, isHostObject, writeHostObject, reviveHostObject);
    } catch (error) {
      if (error instanceof TypeError)
        throw new DOMException(error.message, "DataCloneError");
      throw error;
    }
    // Validate the complete list and clone the value before detaching any
    // source. A later invalid entry therefore cannot leave an earlier buffer
    // detached after the operation fails.
    for (const item of transfer) item.transfer();
    return result;
  };
}
// Internal callers keep the runtime's clone even if a Worker replaces the
// global (user-timing detail uses this, as workerd's C++ path does).
const __internalStructuredClone = globalThis.structuredClone;
// Web Crypto is installed after the rest of the harness so it can use
// DOMException, structuredClone, and Buffer. Internal callers reach Buffer
// through __ensure_buffer even when nodejs_compat_v2 hides the global.
const __internalBuffer = () =>
  __cello.__buffer?.Buffer ?? __ensure_buffer();
// `maxOutputLength` bounds one decompression call the way Node's does; the
// host caps it further (see MAX_DECOMPRESSED_BYTES), so a larger value, or
// none at all, still refuses a bomb instead of growing the process.
const __zlibSync = (mode, data, options) =>
  __internalBuffer().from(
    __zlib(mode, __internalBuffer().from(data), options?.maxOutputLength));
__cello.__zlibModule = {
  constants: {
    Z_NO_FLUSH: 0,
    Z_PARTIAL_FLUSH: 1,
    Z_SYNC_FLUSH: 2,
    Z_FULL_FLUSH: 3,
    Z_FINISH: 4,
    Z_BLOCK: 5,
  },
  gzipSync: (data, options) => __zlibSync("gzip", data, options),
  gunzipSync: (data, options) => __zlibSync("gunzip", data, options),
  deflateSync: (data, options) => __zlibSync("deflate", data, options),
  inflateSync: (data, options) => __zlibSync("inflate", data, options),
  deflateRawSync: (data, options) => __zlibSync("deflateRaw", data, options),
  inflateRawSync: (data, options) => __zlibSync("inflateRaw", data, options),
};
// A Node dependency reads a `process` field at module scope and passes it
// straight to something that rejects `undefined` -- `dirname(process.execPath)`
// is one such case. Workerd defines every field
// below with a neutral value, so the same bundle evaluates there. A missing
// field therefore fails the whole Worker at load, which is why each one is
// defined even though nothing in a cell has an executable path, a parent
// process, or a real exit code. The values match workerd's
// `src/node/internal/public_process.ts` at workerd revision 04a08513a419
// (2026-09-04), including the 28-key `versions` record and the `/bundle` cwd
// (#210): a dependency that reads them -- undici's feature checks do -- is
// comparing them to what workerd reports. cello does not invent its own.
// `version` and `versions.node` follow the `nodejs_process_version_24`
// compatibility flag (default on for dates >= 2026-11-24), matching workerd's
// Node 24 identity (`v24.22.2` / `24.22.2`) instead of Node 22. `cwd()` is
// `/bundle` there, and cello's own `/bundle` projection is the same read-only
// view of the deployed modules, so a relative path still resolves onto the
// worker's files. A field whose workerd implementation throws at that
// revision -- `kill`, `binding`, `dlopen`, `cpuUsage` -- stays absent, because
// it fails on both runtimes and a stub here would only change the message.
const __processNodeVersion =
  globalThis.Cloudflare?.compatibilityFlags?.nodejs_process_version_24
    ? "24.22.2" : "22.23.4";
const __processGlobal = {
  env: {}, platform: "linux", arch: "x64",
  version: `v${__processNodeVersion}`,
  // The same keys, in workerd's (Node's) order. Every value but `node` is
  // empty on workerd, which is what a library sees, so cello reports the same
  // rather than a version this runtime does not have.
  versions: {
    node: __processNodeVersion, v8: "", modules: "", zlib: "", brotli: "", zstd: "",
    ares: "", napi: "", llhttp: "", nghttp2: "", acorn: "", ada: "",
    simdutf: "", nbytes: "", ncrypto: "", uvwasi: "", uv: "", openssl: "",
    sqlite: "", icu: "", undici: "", simdjson: "", unicode: "", cldr: "",
    tz: "", cjs_module_lexer: "", amaro: "", merve: "",
  },
  cwd: () => "/bundle",
  title: "workerd", argv: ["workerd"], argv0: "workerd", execArgv: [],
  execPath: "", pid: 1, ppid: 0, exitCode: undefined,
  allowedNodeEnvironmentFlags: new Set(),
  release: { name: "node", lts: true, sourceUrl: "", headersUrl: "" },
  channel: null, connected: false, debugPort: 0, domain: null,
  noDeprecation: false, traceDeprecation: false, throwDeprecation: false,
  sourceMapsEnabled: false, moduleLoadList: [],
  stdin: { fd: 0, isTTY: false },
  stdout: { fd: 1, isTTY: false, write: (s) => { __log(String(s)); return true; } },
  stderr: { fd: 2, isTTY: false, write: (s) => { __log(String(s)); return true; } },
  nextTick: (f, ...a) => queueMicrotask(() => f(...a)),
  on() {}, once() {}, off() {}, emit() {}, hrtime: () => [0, 0],
  // Workerd routes a warning to the process 'warning' event, and this
  // process emits nothing, so a no-op keeps the two runtimes equivalent.
  emitWarning() {},
  ref() {}, unref() {}, uptime: () => 0,
  constrainedMemory: () => 0, availableMemory: () => 0,
  memoryUsage: () => ({
    rss: 0, heapTotal: 0, heapUsed: 0, external: 0, arrayBuffers: 0,
  }),
};
__processGlobal.exit = (code = 0) => {
  const actorScope = __currentActorScope();
  if (actorScope) {
    const instance = __cell.instances[actorScope];
    if (instance?.__celloState)
      __stateFailBlock(instance.__celloState);
  }
  __process_exit(Number(code) || 0, actorScope);
};
__processGlobal.getBuiltinModule =
  (id) => __builtin_module(String(id));
// `node:process` always resolves to this object; the user-facing `process`
// and `global` globals exist only under nodejs_compat_v2, as in workerd.
// The same object is exposed either way, so a named `env` import stays live.
__cello.__processGlobal = __processGlobal;
if (globalThis.Cloudflare?.compatibilityFlags?.nodejs_compat_v2) {
  if (!globalThis.process) globalThis.process = __processGlobal;
  if (!globalThis.global) globalThis.global = globalThis;
}
// Events belong to the request, and the host owns the request. `__event_*`
// and `__wait_until` operate on whichever context the host has made current
// for this turn, so nothing here has to know which request is running -- and
// two requests sharing an isolate cannot pop each other's events.
const __registerWaitUntil = __cello.__registerWaitUntil = (promise) => {
  const tracked = Promise.resolve(promise).catch((error) => {
    console.error("waitUntil rejected", error);
  });
  __wait_until(tracked);
};
// A response body is response work, not `waitUntil` work: it streams for as
// long as the client stays connected and the body keeps producing, which
// outlasts the post-response background budget by design. Its own hold keeps
// the event (and the ops its body needs) alive, so the budget never seals the
// pump the response is made of.
const __holdResponseStream = (promise) => {
  __response_stream_hold(Promise.resolve(promise).catch((error) => {
    console.error("response body pump failed", error);
  }));
};
// `props` are the per-stub props a loopback service stub carries
// (ctx.props); `exports` is built once, on first access.
const __defaultProps = {};
const __entrypointContext = (props = __defaultProps) => ({
  waitUntil: __registerWaitUntil,
  passThroughOnException() {},
  abort: __ctxAbortCurrent,
  props,
  get exports() { return __ctxExports(); },
});
const __beginEvent = __cello.__beginEvent = (props = __defaultProps) => {
  __rpcSignalRefresh();
  __refreshRetainedWaits("");
  __event_begin();
  return __entrypointContext(props);
};
const __endEvent = __cello.__endEvent = () => __event_end();
// Workerd's writable filesystem is memory-backed and request-scoped. The
// native IoContext owns the directory tree; this facade supplies Node's path,
// error, Promise, and Stats shapes without exposing a host filesystem.
const __fsPath = (value) => {
  if (value instanceof URL) {
    if (value.protocol !== "file:") {
      const error = new TypeError('The URL must be of scheme file');
      error.code = "ERR_INVALID_URL_SCHEME";
      throw error;
    }
    value = decodeURIComponent(value.pathname);
  } else if (__internalBuffer().isBuffer(value)) {
    value = value.toString();
  } else if (typeof value !== "string") {
    const error = new TypeError(
      'The "path" argument must be of type string or an instance of Buffer or URL',
    );
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (value.includes("\0")) {
    const error = new TypeError('The argument "path" must not contain null bytes');
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  const absolute = value.startsWith("/") ? value : __processGlobal.cwd() + "/" + value;
  const parts = [];
  for (const part of absolute.split("/")) {
    if (!part || part === ".") continue;
    if (part === "..") parts.pop();
    else parts.push(part);
  }
  return "/" + parts.join("/");
};
const __fsError = (code, syscall, path) => {
  const e = new Error(`${code}: ${syscall} '${path}'`);
  e.errno = { EPERM: -1, ENOENT: -2, ENOSPC: -28, EEXIST: -17, ENOTDIR: -20 }[code];
  e.code = code;
  e.syscall = syscall;
  e.path = path;
  return e;
};
const __enoent = (path = "") => { throw __fsError("ENOENT", "open", path); };
const __fsStatsBadge = Symbol("fs.Stats");
class __FsStats {
  constructor(badge, kind, size, bigint) {
    if (badge !== __fsStatsBadge) throw new TypeError("Illegal constructor");
    const file = kind === 3 || kind === 4;
    this.dev = 0;
    this.ino = 0;
    // A bundle file is 0o100444, a request `/tmp` file 0o100666, and a
    // writable temporary directory 0o40666, matching the mode values
    // workerd's fs-stat-test.js asserts.
    this.mode = (file ? 0o100000 : 0o40000) | 0o444 | (kind === 2 || kind === 4 ? 0o222 : 0);
    this.nlink = 1;
    this.uid = 0;
    this.gid = 0;
    this.rdev = 0;
    this.size = size;
    this.blksize = 0;
    this.blocks = 0;
    this.atimeMs = this.mtimeMs = this.ctimeMs = this.birthtimeMs = 0;
    this.atime = new Date(0);
    this.mtime = new Date(0);
    this.ctime = new Date(0);
    this.birthtime = new Date(0);
    Object.defineProperty(this, "__kind", { value: file ? "file" : "directory" });
    if (bigint) {
      for (const name of [
        "dev", "ino", "mode", "nlink", "uid", "gid", "rdev", "size",
        "blksize", "blocks", "atimeMs", "mtimeMs", "ctimeMs", "birthtimeMs",
      ]) this[name] = BigInt(this[name]);
      this.atimeNs = 0n;
      this.mtimeNs = 0n;
      this.ctimeNs = 0n;
      this.birthtimeNs = 0n;
    }
  }
  isFile() { return this.__kind === "file"; }
  isDirectory() { return this.__kind === "directory"; }
  isBlockDevice() { return false; }
  isCharacterDevice() { return false; }
  isSymbolicLink() { return false; }
  isFIFO() { return false; }
  isSocket() { return false; }
}
const __fsOptions = (options, names) => {
  if (options === undefined) return {};
  if (options === null || typeof options !== "object") {
    const error = new TypeError('The "options" argument must be of type object');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  for (const name of names) {
    if (options[name] !== undefined && typeof options[name] !== "boolean") {
      const error = new TypeError(`The "options.${name}" property must be of type boolean`);
      error.code = "ERR_INVALID_ARG_TYPE";
      throw error;
    }
  }
  return options;
};
const __fsMkdirSync = (value, options = {}) => {
  const path = __fsPath(value);
  if (typeof options === "number") options = { mode: options };
  options = __fsOptions(options, ["recursive"]);
  const result = __vfs_mkdir(path, options.recursive === true);
  if (result && !result.startsWith("/")) throw __fsError(result, "mkdir", path);
  return result || undefined;
};
const __fsStatSync = (value, options, syscall = "stat") => {
  const path = __fsPath(value);
  options = __fsOptions(options, ["bigint", "throwIfNoEntry"]);
  const [kind, size] = __vfs_stat(path);
  if (!kind) {
    if (options.throwIfNoEntry === false) return undefined;
    throw __fsError("ENOENT", syscall, path);
  }
  return new __FsStats(__fsStatsBadge, kind, size, options.bigint === true);
};
const __fsLstatSync = (value, options) => __fsStatSync(value, options, "lstat");
const __fsRealpathSync = (value) => {
  const path = __fsPath(value);
  if (!__vfs_stat(path)[0]) throw __fsError("ENOENT", "realpath", path);
  return path;
};
const __fsExistsSync = (value) => {
  try { return __vfs_stat(__fsPath(value))[0] !== 0; }
  catch { return false; }
};
// Node returns a Buffer unless an encoding is given, as a string or as
// `options.encoding`. Only `utf8` is decoded here; any other encoding falls
// through to Buffer's own decoder.
const __fsReadFileSync = (value, options) => {
  const path = __fsPath(value);
  const encoding = typeof options === "string" ? options : options?.encoding;
  const bytes = __vfs_read_file(path);
  if (bytes === undefined) {
    // A directory read fails differently from a missing path, so the stat
    // decides which error the caller sees.
    if (__vfs_stat(path)[0]) throw __fsError("EISDIR", "read", path);
    throw __fsError("ENOENT", "open", path);
  }
  const buffer = __internalBuffer().from(bytes);
  return encoding ? buffer.toString(encoding) : buffer;
};
// `writeFile` data is a string or a binary view, as Node accepts. Anything
// else is an argument error, thrown synchronously by every form.
const __fsWriteData = (data, encoding) => {
  if (typeof data === "string") return __internalBuffer().from(data, encoding);
  const bytes = __hostChunk(
    data, "The \"data\" argument must be a string or bytes");
  if (bytes !== null) return bytes;
  const error = new TypeError(
    "The \"data\" argument must be of type string or an instance of " +
    "Buffer, TypedArray, or DataView",
  );
  error.code = "ERR_INVALID_ARG_TYPE";
  throw error;
};
// Only `/tmp` is writable; the host answers `""` on success and a Node
// error code otherwise, so the syscall name is the only thing added here.
// A write that would push the request past `CELLO_TMP_MAX_BYTES` fails with
// `ENOSPC`. `writeFile` truncates (`"w"`) unless an append flag (`"a"`)
// appends like `appendFile`; an exclusive flag (`"x"`) fails with `EEXIST`
// when the path already exists, as Node's `O_EXCL` does. The tree has no
// read handles, so a read-mode flag (`"r"`) would write through a
// descriptor Node opened read-only: it is refused loudly instead of
// silently truncating.
const __fsParseFlag = (options, fallback) => {
  const flag = options?.flag ?? fallback;
  if (typeof flag !== "string") {
    const error = new TypeError(
      `The "flag" option must be of type string. Received ${flag}`);
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (flag[0] !== "w" && flag[0] !== "a") {
    const error = new TypeError(
      `The flag "${flag}" is not supported for /tmp files`);
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  return { append: flag[0] === "a", exclusive: flag.includes("x") };
};
// The exclusive half of the flag: fail before any mutation when the path
// already exists. Pure validation lives in `__fsParseFlag`, so callback
// forms can throw argument errors synchronously while this filesystem
// error reaches the callback.
const __fsCheckExclusive = (path, exclusive, syscall) => {
  if (exclusive && __vfs_stat(path)[0]) throw __fsError("EEXIST", syscall, path);
};
const __fsWriteFileSync = (value, data, options = {}) => {
  const path = __fsPath(value);
  const encoding = typeof options === "string" ? options : options?.encoding ?? "utf8";
  const bytes = __fsWriteData(data, encoding);
  const { append, exclusive } = __fsParseFlag(options, "w");
  __fsCheckExclusive(path, exclusive, "open");
  const result = __vfs_write_file(path, bytes, append);
  if (result && !result.startsWith("/")) throw __fsError(result, "open", path);
};
const __fsAppendFileSync = (value, data, options = {}) => {
  const path = __fsPath(value);
  const encoding = typeof options === "string" ? options : options?.encoding ?? "utf8";
  const bytes = __fsWriteData(data, encoding);
  const { append, exclusive } = __fsParseFlag(options, "a");
  __fsCheckExclusive(path, exclusive, "open");
  const result = __vfs_write_file(path, bytes, append);
  if (result && !result.startsWith("/")) throw __fsError(result, "open", path);
};
const __fsWriteFile = (value, data, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => {
      __fsPath(value);
      __fsWriteData(data, typeof options === "string" ? options : options?.encoding);
      __fsParseFlag(options, "w");
    },
    () => __fsWriteFileSync(value, data, options),
    callback,
  );
};
const __fsAppendFile = (value, data, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => {
      __fsPath(value);
      __fsWriteData(data, typeof options === "string" ? options : options?.encoding);
      __fsParseFlag(options, "a");
    },
    () => __fsAppendFileSync(value, data, options),
    callback,
  );
};
// `node:stream` classes for the file streams below, loaded on first use:
// the fs surface is eager but an isolate that never opens a file stream
// must not pay for the stream bundle.
const __fsStreamClasses = () => __processGlobal.getBuiltinModule("node:stream");
// A writable `/tmp` file. Chunks reach the host as they arrive: the first
// truncates unless the flags ask to append, every later chunk appends, so
// the per-request cap applies as data arrives instead of at `final`. `mode`
// is accepted and ignored, as the tree has no modes. `start` throws: the
// tree has no positioned writes, so silently writing at offset 0 would be
// silently wrong bytes rather than a loud failure.
const __fsCreateWriteStream = (value, options = {}) => {
  const path = __fsPath(value);
  if (options !== undefined && (options === null || typeof options !== "object")) {
    const error = new TypeError("The \"options\" argument must be of type object");
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (options.start !== undefined) {
    const error = new TypeError("The \"start\" option is not supported for /tmp streams");
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  const { append: appendFlag, exclusive } = __fsParseFlag(
    { flag: options.flags ?? options.flag ?? "w" }, "w");
  // A string chunk decodes with this encoding; the Writable validates it
  // here, so `end("4142", ...)` under `"hex"` is two bytes, not four.
  const encoding = options.encoding ?? "utf8";
  if (!__internalBuffer().isEncoding(encoding)) {
    const error = new TypeError(`Unknown encoding: ${encoding}`);
    error.code = "ERR_UNKNOWN_ENCODING";
    throw error;
  }
  const { Writable } = __fsStreamClasses();
  let opened = false;
  let openFailed = false;
  // Chunks that arrive before `open`, as a synchronous `end("data")` does:
  // Node holds them until the async open completes, so an `open` listener
  // still reads the just-created (or just-truncated) file. Each entry keeps
  // its callback, so a failed open fails the buffered writes too instead of
  // confirming bytes that never landed.
  let pendingChunks = [];
  const failPending = (error) => {
    const queued = pendingChunks;
    pendingChunks = [];
    for (const { cb } of queued) cb(error);
  };
  const onWrite = (chunk, chunkEncoding, cb) => {
    try {
      // An exclusive stream never mutates a file it did not create.
      // Buffered chunks have landed nothing yet, so any file present
      // before `open` is someone else's.
      if (exclusive && !opened && __vfs_stat(path)[0]) {
        throw __fsError("EEXIST", "open", path);
      }
      const bytes = __internalBuffer().isBuffer(chunk) ? chunk : __internalBuffer().from(chunk, chunkEncoding);
      if (!opened) {
        pendingChunks.push({ bytes, cb });
        return;
      }
      // Past `open` the file is the stream's own: every chunk appends.
      const result = __vfs_write_file(path, bytes, true);
      if (result && !result.startsWith("/")) throw __fsError(result, "write", path);
      cb();
    } catch (error) { cb(error); }
  };
  const onFinal = (cb) => {
    // `final` can run before the queued open did (a synchronous `end`),
    // so it waits its turn behind it: the open microtask was queued at
    // construction and therefore runs first. The open microtask already
    // created (or truncated) the file, so there is nothing left to do
    // here: an untouched stream keeps the open-time file, and a written
    // one keeps its appended chunks.
    if (!opened && !openFailed) {
      queueMicrotask(() => onFinal(cb));
      return;
    }
    cb();
  };
  const stream = new Writable({
    defaultEncoding: encoding,
    write: onWrite,
    final: onFinal,
  });
  stream.path = path;
  stream.pending = true;
  queueMicrotask(() => {
    stream.pending = false;
    // The file is created (or truncated) before `open`, as Node's async
    // open does: an `open` listener that reads the path must see the new
    // file, not `ENOENT` or the pre-truncate bytes. Initialization errors
    // destroy the stream instead of emitting `open`, and fail the chunks
    // buffered above. `open` fires before the buffered chunks flush, so
    // the listener never observes them.
    if (exclusive && __vfs_stat(path)[0]) {
      openFailed = true;
      const error = __fsError("EEXIST", "open", path);
      failPending(error);
      stream.destroy(error);
      return;
    }
    const result = __vfs_write_file(path, new Uint8Array(0), appendFlag);
    if (result && !result.startsWith("/")) {
      openFailed = true;
      const error = __fsError(result, "open", path);
      failPending(error);
      stream.destroy(error);
      return;
    }
    opened = true;
    stream.emit("open");
    const queued = pendingChunks;
    pendingChunks = [];
    for (const { bytes, cb } of queued) {
      try {
        const flushed = __vfs_write_file(path, bytes, true);
        if (flushed && !flushed.startsWith("/")) throw __fsError(flushed, "write", path);
        cb();
      } catch (error) { cb(error); }
    }
  });
  return stream;
};
// A readable `/tmp` (or `/bundle`) file. The whole file is read up front
// and pushed in 64 KiB chunks; `start`/`end` ranges and `encoding` throw,
// because serving the whole file under a range request would be silently
// wrong bytes rather than a loud failure. A missing path destroys the
// stream with `ENOENT` (or `EISDIR` for a directory), asynchronously like Node.
const __fsCreateReadStream = (value, options = {}) => {
  const path = __fsPath(value);
  if (options !== undefined && (options === null || typeof options !== "object")) {
    const error = new TypeError("The \"options\" argument must be of type object");
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (options.start !== undefined || options.end !== undefined ||
      typeof options.encoding === "string") {
    const error = new TypeError("The \"start\", \"end\" and \"encoding\" options are not supported for /tmp streams");
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  const { Readable } = __fsStreamClasses();
  const stream = new Readable({ read() {} });
  stream.path = path;
  stream.pending = true;
  queueMicrotask(() => {
    stream.pending = false;
    const data = __vfs_read_file(path);
    if (data === undefined) {
      const [kind] = __vfs_stat(path);
      stream.destroy(kind ? __fsError("EISDIR", "read", path) : __fsError("ENOENT", "open", path));
      return;
    }
    stream.emit("open");
    const bytes = new Uint8Array(data);
    for (let offset = 0; offset < bytes.byteLength; offset += 65536) {
      stream.push(bytes.subarray(offset, offset + 65536));
    }
    stream.push(null);
  });
  return stream;
};
// `fs.constants`, with the four access modes from workerd's
// `src/node/internal/internal_fs_constants.ts`. The table carries only the
// modes `access` reads. Every other constant belongs to an operation the
// virtual filesystem does not implement, and that operation already fails
// loudly at the unimplemented-builtin stub, so publishing its constants would
// only make a caller build a mode for a call it cannot make.
const __fsConstants = Object.freeze({ F_OK: 0, X_OK: 1, W_OK: 2, R_OK: 4 });
// Node validates a mode before it reaches the filesystem, so a bad mode is an
// argument error and never a filesystem error. The range is the union of the
// four access modes, which is what workerd's `validateMode` allows.
const __fsMode = (mode) => {
  if (mode === undefined) return __fsConstants.F_OK;
  if (typeof mode !== "number") {
    const error = new TypeError('The "mode" argument must be of type number');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (!Number.isInteger(mode) || mode < 0 || mode > 7) {
    const error = new RangeError(
      `The value of "mode" is out of range. It must be >= 0 && <= 7. Received ${mode}`,
    );
    error.code = "ERR_OUT_OF_RANGE";
    throw error;
  }
  return mode;
};
// `access` reports what the virtual filesystem can do and not a POSIX
// permission, so it follows workerd's `accessSyncImpl`: no file is executable,
// therefore `X_OK` always fails, and an unwritable path fails exactly like a
// missing one, so a caller cannot tell the two apart. Kinds 2 and 4 are the
// writable tree (directory and file); see `op_vfs_stat`.
const __fsAccessSync = (value, mode) => {
  const path = __fsPath(value);
  mode = __fsMode(mode);
  const [kind] = __vfs_stat(path);
  const denied = mode & __fsConstants.X_OK
    || !kind
    || (mode & __fsConstants.W_OK && kind !== 2 && kind !== 4);
  if (denied) throw __fsError("ENOENT", "access", path);
};
// The callback forms run the same synchronous core as `fs.promises`.
// Validation and the operation are separate arguments, not one function,
// because they fail differently: an argument error throws, and only a
// filesystem error reaches the callback. One combined body would route both to
// the callback and hide a caller's bug behind an error it did not expect.
//
// `validate()` runs before the callback check, which is workerd's order: each
// entry point in `internal_fs_callback.ts` validates its path and its options,
// and only then calls `callWithSingleArgCallback`. Node checks the callback
// first, so a call that has a bad path and no callback reports the path here
// and reports the callback in Node. Both are `ERR_INVALID_ARG_TYPE`, and the
// runtime follows workerd.
const __fsDeliver = (validate, run, callback, deliver) => {
  validate();
  if (typeof callback !== "function") {
    const error = new TypeError('The "cb" argument must be of type function');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  let result;
  try {
    result = run();
  } catch (error) {
    // A callback delivered in this turn would let a caller observe the result
    // before its own call returned, which Node never does.
    queueMicrotask(() => callback(error));
    return;
  }
  queueMicrotask(() => deliver(result));
};
// An operation with a result calls back with `(error, result)`, and one
// without calls back with `(error)` alone. Workerd splits the two the same way
// (`callWithSingleArgCallback` and `callWithErrorOnlyCallback`), because a
// caller can read `arguments.length` and see the difference.
const __fsCallback = (validate, run, callback) =>
  __fsDeliver(validate, run, callback, (result) => callback(null, result));
const __fsErrorOnlyCallback = (validate, run, callback) =>
  __fsDeliver(validate, run, callback, () => callback(null));
// Node accepts `(path, callback)` or `(path, options, callback)` everywhere.
const __fsCallbackArgs = (options, callback) =>
  typeof options === "function" ? [undefined, options] : [options, callback];
const __fsAccess = (value, mode, callback) => {
  [mode, callback] = __fsCallbackArgs(mode, callback);
  __fsErrorOnlyCallback(
    () => { __fsPath(value); __fsMode(mode); },
    () => __fsAccessSync(value, mode),
    callback,
  );
};
const __fsStat = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsOptions(options, ["bigint", "throwIfNoEntry"]); },
    () => __fsStatSync(value, options),
    callback,
  );
};
const __fsLstat = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsOptions(options, ["bigint", "throwIfNoEntry"]); },
    () => __fsLstatSync(value, options),
    callback,
  );
};
const __fsRealpath = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => __fsPath(value),
    () => __fsRealpathSync(value),
    callback,
  );
};
const __fsReadFile = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => __fsPath(value),
    () => __fsReadFileSync(value, options),
    callback,
  );
};
const __fsMkdir = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => {
      __fsPath(value);
      // A number is the mode, which `mkdirSync` validates but does not apply.
      if (typeof options !== "number") __fsOptions(options, ["recursive"]);
    },
    () => __fsMkdirSync(value, options),
    callback,
  );
};
const __fsPromisesSurface = {
  // The promise form validates inside the promise, so an argument error
  // rejects instead of throwing. Workerd makes the same split, because a
  // caller of a promise API has no synchronous frame to catch.
  async access(...args) { return __fsAccessSync(...args); },
  async mkdir(...args) { return __fsMkdirSync(...args); },
  async stat(...args) { return __fsStatSync(...args); },
  async lstat(...args) { return __fsLstatSync(...args); },
  async realpath(...args) { return __fsRealpathSync(...args); },
  async readFile(...args) { return __fsReadFileSync(...args); },
  async writeFile(...args) { return __fsWriteFileSync(...args); },
  async appendFile(...args) { return __fsAppendFileSync(...args); },
};
// A namespace import gets a fixed export set when V8 links the module, so a
// partial module must enumerate unsupported Node exports too. A get trap alone
// keeps default and named imports loud but silently omits these names from a
// namespace. Keep the unsupported names lazy: materializing every stub in
// every isolate would charge Workers that use only the implemented subset.
const __fsNamespaceProxy = (surface, path, names, enoentNames = []) => {
  const namespaceNames = new Set([...Reflect.ownKeys(surface), ...names]);
  const enoentNameSet = new Set(enoentNames);
  return new Proxy(surface, {
    get: (target, p) => {
      if (Reflect.has(target, p)) return Reflect.get(target, p);
      if (enoentNameSet.has(p)) return __enoent;
      if (typeof p !== "string") return undefined;
      return __nodeStubFor(path + "." + p);
    },
    ownKeys: () => [...namespaceNames],
    // A lazy name has no descriptor on the target, so the synthetic one below
    // completes to `writable: false`. Without this trap an assignment would
    // reach OrdinarySet, read that descriptor off the proxy as the receiver,
    // and throw "Cannot redefine property". CommonJS dependencies patch a
    // builtin at module scope, so the throw takes the whole Worker down at
    // load. Write through to the surface instead, which also promotes the name
    // to a real own property and keeps the descriptor honest from then on.
    // Materializing a complete descriptor in the trap below would fix the
    // assignment too, but it would charge every Worker for all the stubs the
    // moment anything enumerates the namespace.
    set: (target, p, value) => Reflect.set(target, p, value),
    getOwnPropertyDescriptor: (target, p) =>
      Reflect.getOwnPropertyDescriptor(target, p) ??
        (namespaceNames.has(p)
          ? { configurable: true, enumerable: true }
          : undefined),
  });
};
const __fsPromises = __cello.__fsPromises = __fsNamespaceProxy(
  __fsPromisesSurface,
  "node:fs/promises",
  [
    "chmod", "chown", "copyFile", "cp", "lchmod", "lchown",
    "link", "lutimes", "mkdtemp", "open", "opendir", "readdir", "readlink",
    "rename", "rm", "rmdir", "statfs", "symlink", "truncate", "unlink",
    "utimes", "watch",
  ],
);
const __fsSurface = {
  Stats: __FsStats,
  constants: __fsConstants,
  promises: __fsPromises,
  accessSync: __fsAccessSync,
  access: __fsAccess,
  existsSync: __fsExistsSync,
  mkdirSync: __fsMkdirSync,
  statSync: __fsStatSync,
  lstatSync: __fsLstatSync,
  realpathSync: __fsRealpathSync,
  readFileSync: __fsReadFileSync,
  writeFileSync: __fsWriteFileSync,
  appendFileSync: __fsAppendFileSync,
  stat: __fsStat,
  lstat: __fsLstat,
  realpath: __fsRealpath,
  readFile: __fsReadFile,
  mkdir: __fsMkdir,
  writeFile: __fsWriteFile,
  appendFile: __fsAppendFile,
  createWriteStream: __fsCreateWriteStream,
  createReadStream: __fsCreateReadStream,
};
const __fsNamespaceNames = [
  "Dir", "Dirent", "ReadStream", "WriteStream", "_toUnixTimestamp",
  "chmod", "chmodSync", "chown", "chownSync",
  "close", "closeSync", "copyFile", "copyFileSync", "cp", "cpSync",
  "exists", "fchmod", "fchmodSync",
  "fchown", "fchownSync", "fdatasync", "fdatasyncSync", "fstat", "fstatSync",
  "fsync", "fsyncSync", "ftruncate", "ftruncateSync", "futimes", "futimesSync",
  "lchmod", "lchmodSync", "lchown", "lchownSync", "link", "linkSync",
  "lutimes", "lutimesSync", "mkdtemp", "mkdtempSync", "open", "openSync",
  "opendir", "opendirSync", "read", "readSync", "readdir", "readdirSync",
  "readlink", "readlinkSync", "readv", "readvSync", "rename", "renameSync",
  "rm", "rmSync", "rmdir", "rmdirSync", "statfs", "statfsSync", "symlink",
  "symlinkSync", "truncate", "truncateSync", "unlink", "unlinkSync",
  "unwatchFile", "utimes", "utimesSync", "watch", "watchFile", "write",
  "writeSync", "writev", "writevSync",
];
// Writable file contents and every mutation remain explicit unsupported
// surfaces until a failing application seam requires them. These two reads
// use ENOENT so dependencies can take their no-filesystem fallback path.
__cello.__fs = __fsNamespaceProxy(
  __fsSurface,
  "node:fs",
  __fsNamespaceNames,
  ["readdirSync", "readlinkSync"],
);
const __bridgeResponseStream = (body, requestControllers, onSettle) => {
  let streamId;
  try {
    streamId = __response_stream_create();
  } catch (error) {
    onSettle?.();
    throw error;
  }
  const pump = (async () => {
    try {
      const reader = body.getReader();
      const consumerClosed = __response_stream_closed(streamId)
        .then((status) => status === "cancelled"
          ? { consumerClosed: true }
          : new Promise(() => {}));
      const cancelProducer = async () => {
        const reason = new Error("The client has disconnected");
        for (const controller of requestControllers || []) {
          if (!controller.signal.aborted) controller.abort(reason);
        }
        // The consumer is already gone, so the host stream closes first: a
        // body whose cancel() never settles must not keep this pump (and the
        // entry behind it) alive, and the close is the host work the driver
        // can still drive. The producer's cancel still runs; nothing awaits
        // it past this point.
        await __response_stream_close(streamId, "");
        void reader.cancel(reason).catch(() => {});
      };
      try {
        for (;;) {
          const result = await Promise.race([
            reader.read().then((read) => ({ read })),
            consumerClosed,
          ]);
          if (result.consumerClosed) {
            await cancelProducer();
            return;
          }
          if (result.read.done) {
            await __response_stream_close(streamId, "");
            return;
          }
          const bytes = __bodyPumpChunk(result.read.value);
          for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
            await __response_stream_write(
              streamId,
              bytes.subarray(offset, offset + 64 * 1024),
            );
          }
        }
      } catch (error) {
        if (String(error).includes("response stream consumer canceled")) {
          await cancelProducer();
          return;
        }
        await __response_stream_close(streamId, String(error));
      }
    } finally {
      // A live body holds its fetch's stubs until it settles: the pump
      // pulls through their handles, so ending the context earlier
      // would disconnect the body mid-stream.
      onSettle?.();
    }
  })();
  // Response work, not background work: the pump outlives the response head
  // and the post-response budget, and ends when the body ends, the client
  // disconnects, or the runtime stops.
  __holdResponseStream(pump);
  return streamId;
};
__cello.__readResponse = (r) => {
  // The fetch context that produced this response, if any: end it once
  // the body no longer needs it. Bytes bodies end here; a live body ends
  // when its bridge pump settles (below); a host-stream body needs no JS
  // handles and ends here too.
  const fetchCtx = (r !== null &&
      (typeof r === "object" || typeof r === "function"))
    ? __fetchCtxs.get(r)
    : undefined;
  if (fetchCtx !== undefined) __fetchCtxs.delete(r);
  const endFetchCtx = () => {
    if (fetchCtx !== undefined) __ctxEnd(fetchCtx);
  };
  if (!(r instanceof Response)) {
    endFetchCtx();
    return {
      status: 200,
      bodyBytes: new TextEncoder().encode(String(r)),
      bodyStreamId: 0,
      headersJson: "[]",
      wsTargetJson: "null",
      workerSocketId: 0,
    };
  }
  // Keep the network-error marker out of the HTTP response fields. If status
  // zero reaches Rust as an ordinary response, the outer server can report
  // only a generic invalid status instead of the Worker contract failure.
  if (r.type === "error" || r.status === 0) {
    endFetchCtx();
    return { error: __ERROR_RESPONSE_MESSAGE };
  }
  if (r.status === 101 && r.webSocket)
    __wsState(r.webSocket).released = true;
  let workerSocketId = 0;
  let wsTarget = __responseState(r).wsTarget ||
    (r.webSocket && __wsState(r.webSocket).target) || null;
  if (r.status === 101 && r.webSocket && wsTarget === null) {
    const server = __wsState(r.webSocket).peer;
    if (server && __wsState(server).accepted) {
      const serverState = __wsState(server);
      workerSocketId = serverState.id;
      // Install the host queue before the pump asks for its first frame. The
      // target marker makes sends use that queue instead of remaining in the
      // pair's pre-upgrade buffer.
      __ws_policy(workerSocketId, serverState.allowHalfOpen);
      __ws_prepare_worker_handoff(workerSocketId);
      serverState.target = { id: workerSocketId, scope: "" };
      serverState.polled = true;
      __sockets.set(workerSocketId, server);
      __wsHooks.startPump(server);
      __wsHooks.flushPending(server);
    }
  }
  let bodyStreamId;
  let pumpEndsCtx = false;
  if (__responseState(r).bytes === null) {
    // The controllers live in the response's private state now (#206):
    // `__attachResponseRequestCancellation` records them there, and reading
    // the removed own field here left the pump with none, so a client
    // disconnect never aborted the producer behind a streamed response.
    const responseState = __responseState(r);
    const hostStreamId = __cello.$$httpStreamId(r.body);
    if (typeof hostStreamId === "number" &&
        responseState.requestControllers === undefined) {
      bodyStreamId = hostStreamId;
    } else {
      bodyStreamId = __bridgeResponseStream(
        r.body,
        responseState.requestControllers,
        endFetchCtx,
      );
      pumpEndsCtx = true;
    }
  } else {
    bodyStreamId = 0;
  }
  if (bodyStreamId) {
    if (!pumpEndsCtx) endFetchCtx();
    return {
      status: r.status,
      bodyBytes: new Uint8Array(),
      bodyStreamId,
      headers: Array.from(r.headers),
      wsTargetJson: wsTarget ? JSON.stringify(wsTarget) : null,
      workerSocketId,
    };
  }
  const bytes = __responseState(r).bytes;
  endFetchCtx();
  return {
    status: r.status,
    bodyBytes: bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
    bodyStreamId: 0,
    headers: Array.from(r.headers),
    wsTargetJson: wsTarget ? JSON.stringify(wsTarget) : null,
    workerSocketId,
  };
};

// ---- Workers AI, EmailMessage and version metadata bindings ----------------
// Binding implementations for the `ai`, `send_email` and `version_metadata`
// config keys. The AI class follows workerd's Workers AI JavaScript surface
// (InferenceUpstreamError, AiInternalError, ToMarkdownService); `env.AI` uses
// the cohosted Noite proxy wire (`POST /ai/<action>`) through a service
// binding while `new Ai(fetcher)` from `cloudflare:ai` keeps the native
// fetcher protocol for differential tests.
(() => {
  const bytesToBase64 = (bytes) => {
    let binary = "";
    const chunk = 0x8000;
    for (let i = 0; i < bytes.length; i += chunk) {
      binary += String.fromCharCode.apply(
        null,
        bytes.subarray(i, Math.min(i + chunk, bytes.length)),
      );
    }
    return btoa(binary);
  };
  const blobToBase64 = async (blob) =>
    bytesToBase64(new Uint8Array(await blob.arrayBuffer()));
  const readContentType = (response) =>
    (response.headers.get("content-type") || "").toLowerCase();
  const aiLimitError = async (response) => {
    let body = null;
    try {
      body = await response.clone().json();
    } catch {}
    const error = new Error(
      (body && typeof body.message === "string" && body.message) ||
        "AI usage limit exceeded",
    );
    error.name = "UsageLimit";
    error.code = "usage_limit";
    error.status = 429;
    if (body && typeof body === "object") {
      if (body.resource !== undefined) error.resource = body.resource;
      if (body.reason !== undefined) error.reason = body.reason;
      if (body.retryAt !== undefined) error.retryAt = body.retryAt;
    }
    return error;
  };

  class InferenceUpstreamError extends Error {
    constructor(message, name = "InferenceUpstreamError") {
      super(message);
      this.name = name;
    }
  }
  class AiInternalError extends Error {
    constructor(message, name = "AiInternalError") {
      super(message);
      this.name = name;
    }
  }

  const isReadableStream = (obj) => obj instanceof ReadableStream;
  const isFormData = (obj) => typeof FormData !== "undefined" && obj instanceof FormData;
  const findReadableStreamKeys = (inputs) => {
    const keys = [];
    for (const [key, value] of Object.entries(inputs)) {
      const hasReadableStreamBody =
        value &&
        typeof value === "object" &&
        "body" in value &&
        (isReadableStream(value.body) || isFormData(value.body));
      if (hasReadableStreamBody || isReadableStream(value) || isFormData(value)) {
        keys.push(key);
      }
    }
    return keys;
  };

  const noiteAiBindings = new __primWeakSet();
  const AI_ENDPOINT = "https://workers-binding.ai";
  const noiteEnv = () => __cello.__cell.env || {};

  class Ai {
    #fetcher;
    #noite = null;
    #options = {};
    lastRequestId = null;
    aiGatewayLogId = null;
    lastRequestHttpStatusCode = null;
    lastRequestInternalStatusCode = null;

    constructor(fetcher) {
      if (__weakSetHas(noiteAiBindings, fetcher)) {
        this.#noite = fetcher;
        this.#fetcher = fetcher.fetcher;
      } else {
        this.#fetcher = fetcher;
      }
    }

    fetch(input, init) {
      return this.#fetcher.fetch(input, init);
    }

    async #noiteSend(action, payload, signal) {
      const env = noiteEnv();
      const body = {
        action,
        ...payload,
        projectId: env.__PROJECT_ID,
        aiToken: env.__VOID_PROXY_TOKEN,
      };
      const service = this.#noite.service;
      return this.#noite.fetcher.fetch(`https://${service}/ai/${action}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
        ...(signal ? { signal } : {}),
      });
    }

    async #parseError(res) {
      const content = await res.text();
      try {
        const parsedContent = JSON.parse(content);
        if (parsedContent.internalCode) {
          this.lastRequestInternalStatusCode = parsedContent.internalCode;
          return new InferenceUpstreamError(
            `${parsedContent.internalCode}: ${parsedContent.description}`,
            parsedContent.name,
          );
        } else if (
          parsedContent.errors &&
          parsedContent.errors.length > 0 &&
          parsedContent.errors[0]
        ) {
          return new InferenceUpstreamError(
            `${parsedContent.errors[0].code}: ${parsedContent.errors[0].message}`,
          );
        } else {
          return new InferenceUpstreamError(content);
        }
      } catch {
        return new InferenceUpstreamError(content);
      }
    }

    async #nativeFetch(inputs, cleanedOptions, model) {
      const body = JSON.stringify({
        inputs,
        options: cleanedOptions,
      });
      const fetchOptions = {
        method: "POST",
        body,
        headers: {
          ...this.#options.sessionOptions?.extraHeaders,
          ...this.#options.extraHeaders,
          "content-type": "application/json",
          "cf-consn-sdk-version": "2.0.0",
          "cf-consn-model-id": `${this.#options.prefix ? `${this.#options.prefix}:` : ""}${model}`,
        },
      };
      if (this.#options.signal) fetchOptions.signal = this.#options.signal;
      let endpointUrl = `${AI_ENDPOINT}/run?version=3`;
      if (cleanedOptions.gateway?.id) {
        endpointUrl = `${AI_ENDPOINT}/ai-gateway/run?version=3`;
      }
      return await this.#fetcher.fetch(endpointUrl, fetchOptions);
    }

    async #nativeStreamFetch(inputs, cleanedOptions, model, streamKeys) {
      const streamKey = streamKeys[0] ?? "";
      const stream = streamKey ? inputs[streamKey] : null;
      const contentType = stream.contentType;
      const fetchOptions = {
        method: "POST",
        body: stream.body,
        headers: {
          ...this.#options.sessionOptions?.extraHeaders,
          ...this.#options.extraHeaders,
          "content-type": contentType,
          "cf-consn-sdk-version": "2.0.0",
          "cf-consn-model-id": `${this.#options.prefix ? `${this.#options.prefix}:` : ""}${model}`,
        },
      };
      if (this.#options.signal) fetchOptions.signal = this.#options.signal;
      const { [streamKey]: streamInput, ...userInputs } = inputs;
      const query = {
        ...cleanedOptions,
        version: "3",
        userInputs: JSON.stringify({ ...userInputs }),
      };
      const aiEndpoint = new URL(`${AI_ENDPOINT}/run`);
      for (const [key, value] of Object.entries(query)) {
        aiEndpoint.searchParams.set(key, value);
      }
      return await this.#fetcher.fetch(aiEndpoint, fetchOptions);
    }

    async #nativeWebsocketFetch(inputs, cleanedOptions, model) {
      const body = JSON.stringify({
        inputs,
        options: cleanedOptions,
      });
      const fetchOptions = {
        headers: {
          ...this.#options.sessionOptions?.extraHeaders,
          ...this.#options.extraHeaders,
          "cf-consn-sdk-version": "2.0.0",
          "cf-consn-model-id": `${this.#options.prefix ? `${this.#options.prefix}:` : ""}${model}`,
          Upgrade: "websocket",
        },
      };
      if (this.#options.signal) fetchOptions.signal = this.#options.signal;
      const aiEndpoint = new URL(`${AI_ENDPOINT}/run`);
      aiEndpoint.searchParams.set("version", "3");
      aiEndpoint.searchParams.set("body", body);
      return await this.#fetcher.fetch(aiEndpoint, fetchOptions);
    }

    async run(model, inputs, options = {}) {
      this.#options = options;
      this.lastRequestId = "";
      const cleanedOptions = (({
        prefix,
        extraHeaders,
        sessionOptions,
        signal,
        ...object
      }) => object)(this.#options);
      let res;
      if (this.#noite) {
        const streamKeys = findReadableStreamKeys(inputs);
        if (streamKeys.length > 1) {
          throw new AiInternalError(
            `Multiple ReadableStreams are not supported. Found streams in keys: [${streamKeys.join(", ")}]`,
          );
        }
        if (streamKeys.length === 1) {
          const stream = inputs[streamKeys[0]];
          if (cleanedOptions.gateway?.id) {
            throw new AiInternalError(
              "AI Gateway does not support ReadableStreams yet.",
            );
          }
          if (!stream || !stream.contentType) {
            throw new AiInternalError(
              "Content-Type is required with ReadableStream inputs",
            );
          }
        }
        const {
          returnRawResponse = false,
          signal,
          ...rest
        } = this.#options || {};
        res = await this.#noiteSend(
          "run",
          { model, inputs, options: rest },
          signal,
        );
        this.lastRequestId = res.headers.get("cf-ai-req-id");
        this.aiGatewayLogId = res.headers.get("cf-aig-log-id");
        this.lastRequestHttpStatusCode = res.status;
        if (returnRawResponse) return res;
        if (res.status === 429) throw await aiLimitError(res);
        if (!res.ok) throw await this.#parseError(res);
        if (inputs && typeof inputs === "object" && inputs.stream === true) {
          return res.body;
        }
        const type = readContentType(res);
        if (type.includes("json")) return res.json();
        return res.blob();
      }
      if (this.#options.websocket) {
        res = await this.#nativeWebsocketFetch(inputs, cleanedOptions, model);
      } else {
        const streamKeys = findReadableStreamKeys(inputs);
        if (streamKeys.length === 0) {
          res = await this.#nativeFetch(inputs, cleanedOptions, model);
        } else if (streamKeys.length > 1) {
          throw new AiInternalError(
            `Multiple ReadableStreams are not supported. Found streams in keys: [${streamKeys.join(", ")}]`,
          );
        } else {
          const stream = inputs[streamKeys[0]];
          if (cleanedOptions.gateway?.id) {
            throw new AiInternalError(
              "AI Gateway does not support ReadableStreams yet.",
            );
          }
          if (!stream || !stream.contentType) {
            throw new AiInternalError(
              "Content-Type is required with ReadableStream inputs",
            );
          }
          res = await this.#nativeStreamFetch(
            inputs,
            cleanedOptions,
            model,
            streamKeys,
          );
        }
      }
      this.lastRequestId = res.headers.get("cf-ai-req-id");
      this.aiGatewayLogId = res.headers.get("cf-aig-log-id");
      this.lastRequestHttpStatusCode = res.status;
      if (this.#options.returnRawResponse || this.#options.websocket) {
        return res;
      }
      if (!res.ok || !res.body) {
        throw await this.#parseError(res);
      }
      const contentType = res.headers.get("content-type");
      if (contentType === "application/json") {
        return await res.json();
      }
      return res.body;
    }

    async models(params = {}) {
      const query = new URLSearchParams();
      for (const [key, value] of Object.entries(params)) {
        query.set(key, value.toString());
      }
      if (!this.#noite) {
        const url = new URL(`${AI_ENDPOINT}/ai-api/models/search`);
        for (const [key, value] of query) {
          url.searchParams.set(key, value);
        }
        const res = await this.#fetcher.fetch(url, { method: "GET" });
        switch (res.status) {
          case 200: {
            const data = await res.json();
            return data.result;
          }
          default: {
            const data = await res.json();
            throw new AiInternalError(data.errors[0]?.message || "Internal Error");
          }
        }
      }
      const res = await this.#noiteSend("models", { inputs: params });
      if (res.status === 429) throw await aiLimitError(res);
      if (!res.ok) {
        let content = null;
        try {
          content = await res.json();
        } catch {}
        throw new AiInternalError(
          content?.errors?.[0]?.message ||
            (typeof content?.message === "string" && content.message) ||
            "Internal Error",
        );
      }
      const data = await res.json();
      return Array.isArray(data)
        ? data
        : data && Array.isArray(data.result)
          ? data.result
          : data;
    }

    toMarkdown(files, options) {
      const service = new ToMarkdownService(this.#noite || this.#fetcher);
      if (arguments.length < 1 || !files) return service;
      return service.transform(files, options);
    }

    gateway() {
      throw new Error(
        "AI binding gateway() is not supported on this platform.",
      );
    }

    autorag() {
      throw new Error(
        "AI binding autorag() is not supported on this platform.",
      );
    }

    getLogs() {
      return [];
    }
  }

  class ToMarkdownService {
    #fetcher;
    #noite = null;

    constructor(fetcher) {
      if (__weakSetHas(noiteAiBindings, fetcher)) {
        this.#noite = fetcher;
        this.#fetcher = fetcher.fetcher;
      } else {
        this.#fetcher = fetcher;
      }
    }

    async transform(files, options) {
      const input = Array.isArray(files) ? files : [files];
      const processedFiles = [];
      for (const file of input) {
        processedFiles.push({
          name: file.name,
          mimeType: file.blob.type,
          data: await blobToBase64(file.blob),
        });
      }
      if (this.#noite) {
        const env = noiteEnv();
        const inputs = processedFiles.map((file) => ({
          name: file.name,
          mimeType: file.mimeType,
          blob: {
            __voidFile: true,
            data: file.data,
            type: file.mimeType,
          },
        }));
        const response = await this.#noite.fetcher.fetch(
          `https://${this.#noite.service}/ai/toMarkdown`,
          {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              action: "toMarkdown",
              inputs,
              options,
              projectId: env.__PROJECT_ID,
              aiToken: env.__VOID_PROXY_TOKEN,
            }),
          },
        );
        if (response.status === 429) throw await aiLimitError(response);
        if (!response.ok) {
          let content = null;
          try {
            content = await response.json();
          } catch {}
          throw new AiInternalError(
            content?.errors?.at?.(0)?.message ||
              (typeof content?.message === "string" && content.message) ||
              "Internal Error",
          );
        }
        const data = await response.json();
        let result;
        if (Array.isArray(data)) result = data;
        else if (data && Array.isArray(data.result)) result = data.result;
        else if (!Array.isArray(files) && data && typeof data === "object") {
          return data;
        } else result = null;
        if (result === null) {
          throw new AiInternalError(
            "Internal Error Converting files into Markdown",
          );
        }
        if (Array.isArray(files)) return result;
        if (result.length === 0) {
          throw new AiInternalError(
            "Internal Error Converting files into Markdown",
          );
        }
        const obj = result.at(0);
        if (!obj) {
          throw new AiInternalError(
            "Internal Error Converting files into Markdown",
          );
        }
        return obj;
      }
      const fetchOptions = {
        method: "POST",
        body: JSON.stringify({
          files: processedFiles,
          options: options,
        }),
        headers: {
          ...options?.extraHeaders,
          "content-type": "application/json",
        },
      };
      const res = await this.#fetcher.fetch(
        `${AI_ENDPOINT}/to-everything/markdown/transformer`,
        fetchOptions,
      );
      if (!res.ok) {
        const content = await res.json();
        throw new AiInternalError(
          content.errors.at(0)?.message || "Internal Error",
        );
      }
      const data = await res.json();
      if (Array.isArray(files)) return data.result;
      if (data.result.length === 0) {
        throw new AiInternalError(
          "Internal Error Converting files into Markdown",
        );
      }
      const obj = data.result.at(0);
      if (!obj) {
        throw new AiInternalError(
          "Internal Error Converting files into Markdown",
        );
      }
      return obj;
    }

    async supported() {
      if (this.#noite) return [];
      const fetchOptions = {
        method: "GET",
        headers: {
          "content-type": "application/json",
        },
      };
      const res = await this.#fetcher.fetch(
        `${AI_ENDPOINT}/to-everything/markdown/supported`,
        fetchOptions,
      );
      const { result: extensions } = await res.json();
      return extensions;
    }
  }

  __cello.__makeAiBinding = (service) => {
    const transport = {
      service,
      fetcher: __makeServiceBinding(service),
    };
    __weakSetAdd(noiteAiBindings, transport);
    return new Ai(transport);
  };
  __cello.__cfAi = { InferenceUpstreamError, Ai, ToMarkdownService };

  class EmailMessage {
    #from;
    #to;
    #raw;

    constructor(from, to, raw) {
      if (arguments.length < 3) {
        throw new TypeError(
          `Failed to construct 'EmailMessage': 3 arguments required, but only ${arguments.length} present.`,
        );
      }
      this.#from = `${from}`;
      this.#to = `${to}`;
      if (raw instanceof ReadableStream) {
        this.#raw = raw;
      } else if (raw !== null && typeof raw === "object") {
        throw new TypeError(
          "Failed to construct 'EmailMessage': The provided value is not of type 'ReadableStream or string'.",
        );
      } else {
        this.#raw = new Blob([`${raw}`]).stream();
      }
    }

    get from() {
      return this.#from;
    }
    get to() {
      return this.#to;
    }
    get raw() {
      return this.#raw;
    }
  }
  __webidlPrototype(EmailMessage);
  __webidlTag(EmailMessage, "EmailMessage");
  __cello.__cfEmail = { EmailMessage };

  __cello.__makeSendEmailBinding = (config) => {
    const fetcher = __makeServiceBinding(config.service);
    return {
      async send(message) {
        if (
          message === null ||
          typeof message !== "object" ||
          !("from" in message) ||
          !("to" in message) ||
          !("raw" in message)
        ) {
          throw new TypeError("send() expects an EmailMessage");
        }
        const from = `${message.from}`;
        const to = `${message.to}`;
        if (
          config.allowedSenderAddresses != null &&
          !config.allowedSenderAddresses.includes(from)
        ) {
          throw new Error(`email from ${from} not allowed`);
        }
        if (
          config.destinationAddress != null &&
          to !== config.destinationAddress
        ) {
          throw new Error(`email to ${to} not allowed`);
        }
        if (
          config.allowedDestinationAddresses != null &&
          !config.allowedDestinationAddresses.includes(to)
        ) {
          throw new Error(`email to ${to} not allowed`);
        }
        const rawBytes = new Uint8Array(
          await new Response(message.raw).arrayBuffer(),
        );
        const response = await fetcher.fetch(
          `https://${config.service}/send`,
          {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              from,
              to: [to],
              raw: bytesToBase64(rawBytes),
            }),
          },
        );
        const text = await response.text();
        if (response.status >= 200 && response.status < 300) {
          if (!text) return undefined;
          try {
            return JSON.parse(text);
          } catch {
            return undefined;
          }
        }
        let body = null;
        try {
          body = text ? JSON.parse(text) : null;
        } catch {}
        const error = new Error(
          (body && typeof body.message === "string" && body.message) ||
            (body && typeof body.error === "string" && body.error) ||
            text ||
            `email send failed with status ${response.status}`,
        );
        if (body && typeof body === "object") {
          if (body.error !== undefined) {
            error.code = body.error;
            error.error = body.error;
          }
          if (body.message !== undefined) error.message = `${body.message}`;
        }
        error.status = response.status;
        throw error;
      },
    };
  };

  __cello.__makeVersionMetadataBinding = (config) => ({
    id: config.id,
    tag: config.tag,
    timestamp: config.timestamp,
  });
})();
