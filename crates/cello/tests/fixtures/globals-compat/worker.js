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
      version: process.version,
      versionsNode: process.versions.node,
      wasmFrame: wasmFrame(),
      flags: {
        temporal: flags.temporal,
        nodejs_process_version_24: flags.nodejs_process_version_24,
        wasm_source_url_support: flags.wasm_source_url_support,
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
