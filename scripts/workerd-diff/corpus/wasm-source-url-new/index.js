// #392 follow-up: with the new module registry in effect, bundled Wasm stack
// frames use percent-encoded file:///bundle/ URLs for their module names.
import trap from "./trap.wasm";
import nested from "./lib/trap.wasm";
import spaced from "./with space.wasm";

const report = (value) =>
  new Response(JSON.stringify(value), {
    headers: { "content-type": "text/plain; charset=utf-8" },
  });

const frame = (module) => {
  try {
    new WebAssembly.Instance(module, {}).exports.boom();
  } catch (error) {
    return String(error?.stack ?? "")
      .split("\n")
      .map((line) => line.trim())
      .find((line) => line.includes("wasm-function")) ?? null;
  }
  return null;
};

export default {
  fetch(request) {
    if (new URL(request.url).pathname !== "/wasm") {
      return new Response("not found", { status: 404 });
    }
    const flags = globalThis.Cloudflare?.compatibilityFlags ?? {};
    return report({
      frames: {
        trap: frame(trap),
        nested: frame(nested),
        spaced: frame(spaced),
      },
      flags: {
        wasm_source_url_support: flags.wasm_source_url_support,
        new_module_registry: flags.new_module_registry,
      },
    });
  },
};
