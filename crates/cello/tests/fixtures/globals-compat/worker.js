// #388, #389, #392: the Temporal global, the Node 24 process identity, and
// bundled Wasm stack-frame source URLs, including through the Worker Loader.
import trap from "./trap.wasm";

const TRAP_BYTES = new Uint8Array([
  0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
  0x01, 0x04, 0x01, 0x60, 0x00, 0x00,
  0x03, 0x02, 0x01, 0x00,
  0x07, 0x08, 0x01, 0x04, 0x62, 0x6f, 0x6f, 0x6d, 0x00, 0x00,
  0x0a, 0x05, 0x01, 0x03, 0x00, 0x00, 0x0b,
]);

const temporalProbe = () => {
  const temporal = globalThis.Temporal;
  const entry = Date.prototype.toTemporalInstant;
  let now = null;
  let monkeypatch = null;
  if (typeof temporal === "object") {
    const before = Date.now();
    const nowInstant = temporal.Now.instant();
    const after = Date.now();
    const zoned = temporal.Now.zonedDateTimeISO();
    const pdt = temporal.Now.plainDateTimeISO();
    const pd = temporal.Now.plainDateISO();
    const pt = temporal.Now.plainTimeISO();
    const descriptors = {};
    for (const name of [
      "instant", "zonedDateTimeISO", "plainDateTimeISO", "plainDateISO",
      "plainTimeISO", "timeZoneId",
    ]) {
      const d = Object.getOwnPropertyDescriptor(temporal.Now, name);
      descriptors[name] = {
        writable: d?.writable,
        enumerable: d?.enumerable,
        configurable: d?.configurable,
        name: d?.value?.name,
        length: d?.value?.length,
        own: d?.value ? Object.getOwnPropertyNames(d.value) : null,
      };
    }
    const base = temporal.Now.instant().epochNanoseconds;
    let stable = true;
    for (let i = 0; i < 10000; i++) {
      if (temporal.Now.instant().epochNanoseconds !== base) {
        stable = false;
        break;
      }
    }
    now = {
      instantMs: nowInstant.epochMilliseconds,
      before,
      after,
      matchesDateNow: nowInstant.epochMilliseconds === Date.now() &&
        nowInstant.epochMilliseconds >= before &&
        nowInstant.epochMilliseconds <= after,
      wholeMs: nowInstant.epochNanoseconds % 1000000n === 0n,
      stable,
      dateStable: Date.now() === after,
      zonedMatchesInstant: zoned.epochMilliseconds === nowInstant.epochMilliseconds,
      zonedTimeZoneDefault: zoned.timeZoneId === temporal.Now.timeZoneId(),
      plainDateTimeMatches: pdt.toString() === zoned.toPlainDateTime().toString(),
      plainDateMatches: pd.toString() === zoned.toPlainDate().toString(),
      plainTimeMatches: pt.toString() === zoned.toPlainTime().toString(),
      explicitUtc: temporal.Now.zonedDateTimeISO("UTC").timeZoneId,
      descriptors,
    };
    const instant = temporal.Instant;
    const instantProto = instant.prototype;
    const zonedProto = temporal.ZonedDateTime.prototype;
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
      const nowInstant = temporal.Now.instant();
      const nowZoned = temporal.Now.zonedDateTimeISO();
      const nowDateTime = temporal.Now.plainDateTimeISO();
      const nowDate = temporal.Now.plainDateISO();
      const nowTime = temporal.Now.plainTimeISO();
      monkeypatch = {
        instant: nowInstant instanceof instant,
        instantMatchesDate: nowInstant.epochMilliseconds === Date.now(),
        zoned: nowZoned instanceof temporal.ZonedDateTime,
        zonedMatchesDate: nowZoned.epochMilliseconds === Date.now(),
        plainDateTime: nowDateTime instanceof temporal.PlainDateTime,
        plainDate: nowDate instanceof temporal.PlainDate,
        plainTime: nowTime instanceof temporal.PlainTime,
      };
    } finally {
      for (const [target, key, value] of originals) target[key] = value;
    }
  }
  return {
    global: typeof temporal,
    names: typeof temporal === "object"
      ? Object.getOwnPropertyNames(temporal).sort()
      : null,
    instant: typeof temporal === "object"
      ? new temporal.Instant(0n).epochNanoseconds.toString()
      : null,
    entryPoint: typeof entry,
    entryPointName: entry?.name ?? null,
    entryPointLength: entry?.length ?? null,
    entryPointValue: typeof entry === "function"
      ? entry.call(new Date(0)).epochNanoseconds.toString()
      : null,
    now,
    monkeypatch,
  };
};

const processProbe = () => ({
  version: process.version,
  versionsNode: process.versions.node,
  nonEmptyVersions: Object.entries(process.versions)
    .filter(([, value]) => value !== ""),
});

const wasmTrap = (module) => {
  try {
    new WebAssembly.Instance(module, {}).exports.boom();
  } catch (error) {
    return {
      message: error?.message ?? null,
      frame: String(error?.stack ?? "")
        .split("\n")
        .map((line) => line.trim())
        .find((line) => line.includes("wasm-function")) ?? null,
    };
  }
  return { message: null, frame: null };
};

const flagsProbe = () => {
  const flags = globalThis.Cloudflare?.compatibilityFlags ?? {};
  return {
    temporal: flags.temporal,
    nodejs_process_version_24: flags.nodejs_process_version_24,
    wasm_source_url_support: flags.wasm_source_url_support,
    new_module_registry: flags.new_module_registry,
  };
};

const compatProbe = () => {
  const wasm = wasmTrap(trap);
  return {
    temporal: temporalProbe(),
    process: processProbe(),
    wasmFrame: wasm.frame,
    wasmMessage: wasm.message,
    flags: flagsProbe(),
  };
};

const CHILD = `
import trap from "./lib/trap.wasm";
const wasmFrame = () => {
  try {
    new WebAssembly.Instance(trap, {}).exports.boom();
  } catch (error) {
    return String(error?.stack ?? "")
      .split("\\n")
      .map((line) => line.trim())
      .find((line) => line.includes("wasm-function")) ?? null;
  }
  return null;
};
export default {
  fetch() {
    const temporal = globalThis.Temporal;
    const flags = globalThis.Cloudflare?.compatibilityFlags ?? {};
    return Response.json({
      temporal: typeof temporal,
      instant: typeof temporal === "object"
        ? new temporal.Instant(0n).epochNanoseconds.toString()
        : null,
      entryPoint: typeof Date.prototype.toTemporalInstant,
      temporalNowMatchesDate: typeof temporal === "object"
        ? temporal.Now.instant().epochMilliseconds === Date.now()
        : null,
      version: process.version,
      versionsNode: process.versions.node,
      wasmFrame: wasmFrame(),
      flags: {
        temporal: flags.temporal,
        nodejs_process_version_24: flags.nodejs_process_version_24,
        wasm_source_url_support: flags.wasm_source_url_support,
        new_module_registry: flags.new_module_registry,
      },
    });
  },
};
`;

const loaderProbe = async (env) => {
  const children = {
    legacy: { date: "2026-11-23" },
    flagOn: {
      date: "2026-11-01",
      flags: [
        "temporal",
        "nodejs_process_version_24",
        "wasm_source_url_support",
      ],
    },
    dateOn: { date: "2026-12-14" },
    dateOnLegacy: {
      date: "2026-12-14",
      flags: ["legacy_module_registry"],
    },
    newRegFlag: {
      date: "2026-11-01",
      flags: [
        "temporal",
        "nodejs_process_version_24",
        "wasm_source_url_support",
        "new_module_registry",
      ],
    },
    flagOff: {
      date: "2026-12-14",
      flags: [
        "no_temporal",
        "no_nodejs_process_version_24",
        "no_wasm_source_url_support",
      ],
    },
    flagOnAgain: {
      date: "2026-11-01",
      flags: [
        "temporal",
        "nodejs_process_version_24",
        "wasm_source_url_support",
      ],
    },
  };
  const out = {};
  for (const [id, spec] of Object.entries(children)) {
    const worker = env.LOADER.get(id, () => ({
      compatibilityDate: spec.date,
      ...(spec.flags ? { compatibilityFlags: spec.flags } : {}),
      mainModule: "main.js",
      modules: {
        "main.js": CHILD,
        "lib/trap.wasm": { wasm: TRAP_BYTES },
      },
    }));
    const response = await worker.getEntrypoint().fetch(
      `https://child.test/${id}`,
    );
    out[id] = await response.json();
  }
  return out;
};

export default {
  async fetch(request, env) {
    const pathname = new URL(request.url).pathname;
    if (pathname === "/compat") return Response.json(compatProbe());
    if (pathname === "/loader") return Response.json(await loaderProbe(env));
    return new Response("not found", { status: 404 });
  },
};
