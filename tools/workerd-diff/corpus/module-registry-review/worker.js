// #397 review edge cases: python_workers disables the new module registry,
// bundled Wasm query variants keep distinct modules, builtin query/fragment
// specifiers normalize as workerd does, the private internals module is not
// dynamically importable, and Worker Loader module names are validated.
import trap from "./trap.wasm";
import * as workersQuery from "cloudflare:workers?q=1";
import * as fsQuery from "node:fs?q=1";

const TRAP_BYTES = new Uint8Array([
  0,97,115,109,1,0,0,0,1,4,1,96,0,0,3,2,1,0,7,8,1,4,98,111,111,109,0,0,10,5,1,3,0,0,11,
]);

const frames = (stack) => String(stack ?? "").split("\n").map((line) => line.trim()).map((line) => {
  const match = line.match(/(file:\/\/\/bundle\/[^)\s]+|[A-Za-z0-9_./-]+\.js):(\d+):(\d+)/);
  return match ? `${match[1]}:${match[2]}:${match[3]}` : null;
}).filter(Boolean);

const meta = () => {
  const m = import.meta;
  return {
    url: m.url === undefined ? "<undefined>" : m.url,
    main: m.main === undefined ? "<undefined>" : m.main,
    keys: Object.keys(m).sort(),
  };
};

const probeChild = async (env, label, spec) => {
  try {
    const w = env.LOADER.get(label, () => spec);
    const res = await w.getEntrypoint().fetch("https://child.test/");
    return { status: res.status, body: await res.text() };
  } catch (e) {
    const message = String(e?.message ?? e);
    const reserved = /The (?:cloudflare|workerd|data): protocol (?:is reserved and )?cannot be used in module bundles/.exec(message);
    return { errorName: e?.name ?? null, errorMessage: reserved ? reserved[0] : message };
  }
};

const CHILD = `
import trap from "./trap.wasm";
const meta = () => { const m = import.meta; return { url: m.url === undefined ? "<undefined>" : m.url, main: m.main === undefined ? "<undefined>" : m.main, keys: Object.keys(m).sort() }; };
const stack = () => { try { new WebAssembly.Instance(trap, {}).exports.boom(); } catch (e) { return String(e?.stack ?? ""); } return ""; };
const wasmFrame = () => { try { new WebAssembly.Instance(trap, {}).exports.boom(); } catch (e) { return String(e?.stack ?? "").split("\\n").map((l) => l.trim()).find((l) => l.includes("wasm-function")) ?? null; } return null; };
export default { fetch() { return Response.json({ meta: meta(), stack: stack(), wasmFrame: wasmFrame() }); } };
`;

const CHILD_PROBES = {
  new: { date: "2026-12-14", flags: [] },
  python: { date: "2026-12-14", flags: ["python_workers"] },
  pythonNew: { date: "2026-12-14", flags: ["python_workers", "new_module_registry"] },
  pyDate: { date: "2026-12-14", flags: ["python_workers_20250116"] },
  pyWorkflow: { date: "2026-12-14", flags: ["python_workflows"] },
};

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/python") {
      const out = {};
      for (const [label, spec] of Object.entries(CHILD_PROBES)) {
        const res = await probeChild(env, label, {
          compatibilityDate: spec.date,
          compatibilityFlags: spec.flags,
          mainModule: "main.js",
          modules: { "main.js": CHILD, "trap.wasm": { wasm: TRAP_BYTES } },
        });
        if (res.body) {
          const data = JSON.parse(res.body);
          data.frames = frames(data.stack);
          delete data.stack;
          out[label] = data;
        } else out[label] = res;
      }
      return Response.json(out);
    }
    if (path === "/wasm-query") {
      const out = { staticModule: trap instanceof WebAssembly.Module };
      try {
        const mod = await import("./trap.wasm?q=1");
        out.queryModule = mod.default instanceof WebAssembly.Module;
        out.same = mod.default === trap;
        out.queryInstance = new WebAssembly.Instance(mod.default, {}).exports.boom !== undefined;
      } catch (e) {
        out.error = { name: e?.name, message: e?.message };
      }
      return Response.json(out);
    }
    if (path === "/builtins") {
      const util = await import("node:util");
      const failure = async (spec) => {
        try { await import(spec); return null; }
        catch (e) { return { name: e?.name, message: e?.message }; }
      };
      return Response.json({
        workersDurable: typeof workersQuery.DurableObject,
        workersSame: workersQuery.DurableObject === (await import("cloudflare:workers")).DurableObject,
        fsRead: typeof fsQuery.readFileSync,
        fsSame: fsQuery.readFileSync === (await import("node:fs")).readFileSync,
        fsDynRead: typeof (await import("node:fs?q=1")).readFileSync,
        sysFormat: typeof (await import("sys")).format,
        sysNodeFormat: typeof (await import("node:sys")).format,
        sysSame: (await import("sys")).format === util.format,
        sysNodeSame: (await import("node:sys")).format === util.format,
        bareQuery: await failure("fs?q=1"),
        sysQuery: await failure("node:sys?q=1"),
      });
    }
    if (path === "/internals") {
      try { await import("cello:internals"); return Response.json({ ok: true }); }
      catch (e) { return Response.json({ name: e?.name ?? null, message: e?.message ?? String(e) }); }
    }
    if (path === "/loader-names") {
      const base = { compatibilityDate: "2026-12-14", mainModule: "main.js" };
      const main = "export default { fetch() { return new Response('ok'); } };";
      const probes = {
        plainNodeFs: { ...base, modules: { "main.js": main, "node:fs": "export default 1;" } },
        plainWorkers: { ...base, modules: { "main.js": main, "cloudflare:workers": "export default 1;" } },
        plainTs: { compatibilityDate: "2026-12-14", mainModule: "main.ts", modules: { "main.ts": main } },
        explicitWorkers: { ...base, modules: { "main.js": main, "cloudflare:workers": { js: "export default 1;" } } },
        explicitData: { ...base, modules: { "main.js": main, "data:text/javascript,export default 1": { js: "export default 1;" } } },
        explicitWorkerd: { ...base, modules: { "main.js": main, "workerd:test": { js: "export default 1;" } } },
        explicitNodeFs: { ...base, modules: { "main.js": main, "node:fs": { js: "export default 1;" } } },
        explicitNoExt: { ...base, modules: { "main.js": main, "foo": { js: "export default 1;" } } },
      };
      const out = {};
      for (const [label, spec] of Object.entries(probes)) out[label] = await probeChild(env, label, spec);
      return Response.json(out);
    }
    return Response.json({ meta: meta(), frames: frames(new Error("root").stack) });
  },
};
