// #397 review matrix: Node builtin resolution, Node globals and
// process.getBuiltinModule across no compat, nodejs_als, old nodejs_compat,
// nodejs_compat_v2, enable_nodejs_fs_module and fs-disabled settings under
// both module registries.
const SPECS = [
  "node:util", "node:async_hooks", "node:process", "node:fs", "node:fs/promises",
  "node:os", "node:zlib", "util", "async_hooks", "process", "fs",
];

const staticModules = {};
const staticChecks = [];
for (let i = 0; i < SPECS.length; i += 1) {
  staticModules[`s${i}.js`] = `import m from ${JSON.stringify(SPECS[i])}; export const ok = true; export const d = typeof m;`;
  staticChecks.push(`  out.static[${JSON.stringify(SPECS[i])}] = await outcome(async () => {
    const m = await import("./s${i}.js");
    return { d: m.d };
  });`);
}

const CHILD_MAIN = `
import cjs from "./c.cjs";
const SPECS = ${JSON.stringify(SPECS)};
const outcome = async (fn) => {
  try { return { ok: true, value: await fn() }; }
  catch (e) { return { ok: false, name: e?.name ?? null, message: e?.message ?? String(e) }; }
};
const procMod = await import("node:process");
const proc = procMod.default;
const gbmSpecs = ["node:util", "node:async_hooks", "node:process", "node:fs", "node:fs/promises", "node:os", "node:zlib", "util", "async_hooks", "process", "fs"];
export default {
  async fetch() {
    const out = {
      globals: {
        process: typeof process,
        Buffer: typeof Buffer,
        global: typeof global,
        setImmediate: typeof setImmediate,
        clearImmediate: typeof clearImmediate,
      },
      sameProcess: typeof globalThis.process === "undefined" ? null : proc === globalThis.process,
      procType: typeof proc,
      gbm: {},
      esm: {},
      cjs: {},
      static: {},
      resolveUtil: typeof import.meta.resolve === "function"
        ? (() => { try { return import.meta.resolve("util"); } catch (e) { return e?.name + ": " + e?.message; } })()
        : null,
    };
    for (const spec of gbmSpecs) {
      try { out.gbm[spec] = typeof proc.getBuiltinModule(spec); }
      catch (e) { out.gbm[spec] = e?.name + ": " + e?.message; }
    }
    for (const spec of SPECS) {
      out.esm[spec] = await outcome(async () => {
        const m = await import(spec);
        return { defaultType: typeof m.default };
      });
      out.cjs[spec] = await outcome(() => require(spec));
    }
${staticChecks.join("\n")}
    return Response.json(out);
  },
};
`;

const CHILD_CJS = `
const SPECS = ${JSON.stringify(SPECS)};
const out = {};
for (const spec of SPECS) {
  try {
    const v = require(spec);
    out[spec] = { ok: true, type: typeof v };
  } catch (e) {
    out[spec] = { ok: false, name: e?.name ?? null, message: e?.message ?? String(e) };
  }
}
module.exports = out;
`;

const ROWS = [
  ["noCompat", "2024-01-01", []],
  ["alsOnly", "2024-01-01", ["nodejs_als"]],
  ["compatOld", "2024-01-01", ["nodejs_compat"]],
  ["compatV2", "2024-01-01", ["nodejs_compat_v2"]],
  ["fsFlag", "2024-01-01", ["nodejs_compat", "enable_nodejs_fs_module"]],
  ["modern", "2026-12-14", []],
  ["fsDisabled", "2026-12-14", ["disable_nodejs_fs_module"]],
];

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path !== "/matrix") return new Response("not found", { status: 404 });
    const out = {};
    for (const [name, date, flags] of ROWS) {
      for (const registry of ["legacy", "new"]) {
        const label = `${name}-${registry}`;
        const registryFlag = registry === "legacy" ? "legacy_module_registry" : "new_module_registry";
        try {
          const worker = env.LOADER.get(label, () => ({
            compatibilityDate: date,
            compatibilityFlags: [...flags, registryFlag],
            mainModule: "main.js",
            modules: {
              "main.js": CHILD_MAIN,
              "c.cjs": { cjs: CHILD_CJS },
              ...staticModules,
            },
          }));
          const res = await worker.getEntrypoint().fetch("https://child.test/");
          out[label] = await res.json();
        } catch (e) {
          out[label] = {
            loadError: { name: e?.name ?? null, message: e?.message ?? String(e) },
          };
        }
      }
    }
    return Response.json(out);
  },
};
