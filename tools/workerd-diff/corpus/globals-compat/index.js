// #388, #389, #392: the Temporal global, the Node 24 process identity, and
// bundled Wasm stack-frame source URLs. Every observation is a value so the
// transcript is stable on both runtimes.
import trap from "./trap.wasm";

const report = (value) =>
  new Response(JSON.stringify(value), {
    headers: { "content-type": "text/plain; charset=utf-8" },
  });

const wasmFrame = () => {
  try {
    new WebAssembly.Instance(trap, {}).exports.boom();
  } catch (error) {
    const frame = String(error?.stack ?? "")
      .split("\n")
      .map((line) => line.trim())
      .find((line) => line.includes("wasm-function"));
    return { message: error?.message ?? null, frame: frame ?? null };
  }
  return { message: null, frame: null };
};

const temporalNowMonkeypatch = () => {
  const instant = Temporal.Instant;
  const instantProto = instant.prototype;
  const zonedProto = Temporal.ZonedDateTime.prototype;
  const originals = [
    [instant, "fromEpochMilliseconds", instant.fromEpochMilliseconds],
    [instantProto, "toZonedDateTimeISO", instantProto.toZonedDateTimeISO],
    [zonedProto, "toPlainDateTime", zonedProto.toPlainDateTime],
    [zonedProto, "toPlainDate", zonedProto.toPlainDate],
    [zonedProto, "toPlainTime", zonedProto.toPlainTime],
  ];
  const throwing = () => {
    throw new Error("monkeypatched Temporal.Instant/ZonedDateTime");
  };
  try {
    for (const [target, key] of originals) target[key] = throwing;
    const i = Temporal.Now.instant();
    const z = Temporal.Now.zonedDateTimeISO();
    const pdt = Temporal.Now.plainDateTimeISO();
    const pd = Temporal.Now.plainDateISO();
    const pt = Temporal.Now.plainTimeISO();
    return {
      instant: i instanceof instant,
      zoned: z instanceof Temporal.ZonedDateTime,
      plainDateTime: pdt instanceof Temporal.PlainDateTime,
      plainDate: pd instanceof Temporal.PlainDate,
      plainTime: pt instanceof Temporal.PlainTime,
      instantWholeMs: i.epochNanoseconds % 1000000n === 0n,
      zonedWholeMs: z.epochNanoseconds % 1000000n === 0n,
    };
  } finally {
    for (const [target, key, value] of originals) target[key] = value;
  }
};

const temporalNowProbe = () => {
  const descriptors = {};
  for (const name of [
    "instant", "zonedDateTimeISO", "plainDateTimeISO", "plainDateISO",
    "plainTimeISO", "timeZoneId",
  ]) {
    const d = Object.getOwnPropertyDescriptor(Temporal.Now, name);
    descriptors[name] = {
      type: typeof d?.value,
      writable: d?.writable,
      enumerable: d?.enumerable,
      configurable: d?.configurable,
      name: d?.value?.name,
      length: d?.value?.length,
      own: d?.value ? Object.getOwnPropertyNames(d.value).sort() : null,
    };
  }
  const instantBefore = Date.now();
  const instant = Temporal.Now.instant();
  const instantAfter = Date.now();
  const zonedBefore = Date.now();
  const zoned = Temporal.Now.zonedDateTimeISO();
  const zonedAfter = Date.now();
  return {
    own: Object.getOwnPropertyNames(Temporal.Now).sort(),
    prototypeIsObject: Object.getPrototypeOf(Temporal.Now) === Object.prototype,
    descriptors,
    instantWholeMs: instant.epochNanoseconds % 1000000n === 0n,
    instantInDateRange: instant.epochMilliseconds >= instantBefore &&
      instant.epochMilliseconds <= instantAfter,
    zonedWholeMs: zoned.epochNanoseconds % 1000000n === 0n,
    zonedInDateRange: zoned.epochMilliseconds >= zonedBefore &&
      zoned.epochMilliseconds <= zonedAfter,
    zonedTimeZoneMatches: zoned.timeZoneId === Temporal.Now.timeZoneId(),
    plainTypes: [
      Temporal.Now.plainDateTimeISO() instanceof Temporal.PlainDateTime,
      Temporal.Now.plainDateISO() instanceof Temporal.PlainDate,
      Temporal.Now.plainTimeISO() instanceof Temporal.PlainTime,
    ],
    explicitUtc: Temporal.Now.zonedDateTimeISO("UTC").timeZoneId,
    monkeypatch: temporalNowMonkeypatch(),
  };
};

export default {
  fetch(request) {
    const pathname = new URL(request.url).pathname;
    if (pathname === "/temporal-now") return report(temporalNowProbe());
    if (pathname !== "/compat") return new Response("not found", { status: 404 });
    const flags = globalThis.Cloudflare?.compatibilityFlags ?? {};
    const temporal = globalThis.Temporal;
    return report({
      temporal: {
        global: typeof temporal,
        names: typeof temporal === "object"
          ? Object.getOwnPropertyNames(temporal).sort()
          : null,
        instant: typeof temporal === "object"
          ? new temporal.Instant(0n).epochNanoseconds.toString()
          : null,
        entryPoint: typeof Date.prototype.toTemporalInstant,
        entryPointName: Date.prototype.toTemporalInstant?.name ?? null,
        entryPointLength: Date.prototype.toTemporalInstant?.length ?? null,
        entryPointValue: typeof Date.prototype.toTemporalInstant === "function"
          ? Date.prototype.toTemporalInstant.call(new Date(0)).epochNanoseconds
              .toString()
          : null,
      },
      process: {
        version: process.version,
        versionsNode: process.versions.node,
        nonEmptyVersions: Object.entries(process.versions)
          .filter(([, value]) => value !== ""),
      },
      wasm: wasmFrame(),
      flags: {
        temporal: flags.temporal,
        nodejs_process_version_24: flags.nodejs_process_version_24,
        wasm_source_url_support: flags.wasm_source_url_support,
        new_module_registry: flags.new_module_registry,
        web_socket_auto_reply_to_close: flags.web_socket_auto_reply_to_close,
      },
    });
  },
};
