// Same probe as globals-compat, deployed at the 2026-11-24 date so the
// Node 24 process identity is on by date while Temporal and Wasm source
// URLs stay off until their 2026-12-01 date.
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

export default {
  fetch(request) {
    const pathname = new URL(request.url).pathname;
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
