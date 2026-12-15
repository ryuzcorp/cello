// #397 review edge cases: legacy data: module names, forged explicit module
// metadata, node compatibility gating, builtin shadowing, TLA in require,
// legacy require namespace flags, CommonJS cycles/query identities, synthetic
// query variants, and more than 32 bundled Wasm modules.
const runChild = async (env, label, spec) => {
  try {
    const w = env.LOADER.get(label, () => spec);
    const res = await w.getEntrypoint().fetch("https://child.test/");
    const text = await res.text();
    let body = text;
    try { body = JSON.parse(text); } catch {}
    return { status: res.status, body };
  } catch (e) {
    return {
      errorName: e?.name ?? null,
      errorMessage: e?.message ?? String(e),
    };
  }
};

const BUILTIN_NO_COMPAT = (flags, date = "2026-12-14") => ({
  compatibilityDate: date,
  compatibilityFlags: flags,
  mainModule: "main.js",
  modules: {
    "main.js": `import cjs from "./c.cjs";
      export default { async fetch() {
        const out = { cjs };
        for (const [label, spec] of [["imp", "node:util"], ["bare", "util"]]) {
          try { const m = await import(spec); out[label] = { format: typeof m.format }; }
          catch (e) { out[label] = { errorName: e?.name, errorMessage: e?.message }; }
        }
        return Response.json(out);
      } };`,
    "c.cjs": { cjs: `const out = {};
      for (const [label, spec] of [["prefixed", "node:util"], ["bare", "util"]]) {
        try { const m = require(spec); out[label] = { format: typeof m.format }; }
        catch (e) { out[label] = { errorName: e?.name, errorMessage: e?.message }; }
      }
      module.exports = out;` },
  },
});

const TLA_CHILD = (flags, preimport) => ({
  compatibilityDate: "2026-12-14",
  compatibilityFlags: flags,
  mainModule: "main.js",
  modules: {
    "main.js": preimport
      ? `export default { async fetch() { await import("./tla.js"); const c = await import("./c.cjs"); return Response.json(c.default); } };`
      : `import c from "./c.cjs"; export default { fetch() { return Response.json(c); } };`,
    "c.cjs": { cjs: `let r;
      try {
        const v = require("./tla.js");
        r = { kind: typeof v, keys: v && typeof v === "object" ? Object.keys(v).sort() : null, defaultType: v && typeof v === "object" ? typeof v.default : null };
      } catch (e) { r = { name: e?.name, message: e?.message }; }
      module.exports = r;` },
    "tla.js": `export default await Promise.resolve(3); export const marker = 7;`,
  },
});

const FLAGS_CHILD = (flags, date = "2026-12-14") => ({
  compatibilityDate: date,
  compatibilityFlags: flags,
  mainModule: "main.js",
  modules: {
    "main.js": `import cjsOut from "./c.cjs";
      export default { fetch() { return Response.json(cjsOut); } };`,
    "c.cjs": { cjs: `const pick = (v) => ({ kind: v && typeof v === "object" ? Object.keys(v).sort() : typeof v, dflt: v && typeof v === "object" ? (v.default && typeof v.default === "object" ? Object.keys(v.default).sort() : typeof v.default) : null });
      let out = {};
      for (const [label, spec] of [["cjs", "./dep.cjs"], ["text", "./t.txt"], ["esmDef", "./def.js"], ["esmNamed", "./named.js"]]) {
        try { out[label] = pick(require(spec)); } catch (e) { out[label] = { error: e?.message }; }
      }
      try { const a = require("./named.js"); const b = require("./named.js"); out.same = a === b; a.mutated = 1; out.mutatedVisible = b.mutated === 1; } catch {}
      module.exports = out;` },
    "dep.cjs": { cjs: `module.exports = { d: 1 };` },
    "t.txt": { text: "hi" },
    "def.js": { js: `export const named = 1; export default { d: 2 };` },
    "named.js": { js: `export const named = 1;` },
  },
});

const CYCLE_CHILD = (flags) => ({
  compatibilityDate: "2026-12-14",
  compatibilityFlags: flags,
  mainModule: "main.js",
  modules: {
    "main.js": `import c4 from "./c4.cjs"; import c5 from "./c5.cjs";
      export default { fetch() { return Response.json({ c4, c5 }); } };`,
    "c4.cjs": { cjs: `exports.a = 1; const other = require("./c5.cjs"); module.exports = { tag: "c4", other };` },
    "c5.cjs": { cjs: `const other = require("./c4.cjs"); module.exports = { tag: "c5", other };` },
  },
});

const QUERY_CJS_CHILD = {
  compatibilityDate: "2026-12-14",
  mainModule: "main.js",
  modules: {
    "main.js": `export default { async fetch() { const m = await import("./lib.cjs?q=1"); return Response.json(m.default); } };`,
    "lib.cjs": { cjs: `module.exports = {
      path: module.path,
      filename: __filename,
      dirname: __dirname,
      stack: (() => { try { throw new Error("q"); } catch (e) {
        return String(e.stack).split("\\n").map((l) => l.trim()).filter((l) => l.includes("lib.cjs"))[0];
      } })(),
    };` },
  },
};

const SYNTHETIC_QUERY_CHILD = {
  compatibilityDate: "2026-12-14",
  mainModule: "main.js",
  modules: {
    "main.js": `import cjs from "./c.cjs";
      import text from "./t.txt";
      import data from "./d.bin";
      import json from "./j.json";
      export default { async fetch() {
        const out = { same: {}, kinds: {}, keys: {} };
        for (const [label, spec, base] of [["cjs", "./c.cjs", cjs], ["text", "./t.txt", text], ["data", "./d.bin", data], ["json", "./j.json", json]]) {
          try {
            const a = await import(spec + "?q=1");
            out.same[label] = a.default === base;
            out.kinds[label] = typeof a.default === "object" && a.default !== null ? (a.default.constructor?.name ?? Object.prototype.toString.call(a.default)) : typeof a.default;
            out.keys[label] = a.default && typeof a.default === "object" ? Object.keys(a.default).sort() : null;
          } catch (e) { out.kinds[label] = { name: e?.name, message: e?.message }; }
        }
        return Response.json(out);
      } };`,
    "c.cjs": { cjs: `module.exports = { c: 1 };` },
    "t.txt": { text: "hi" },
    "d.bin": { data: new TextEncoder().encode("xy") },
    "j.json": { json: { j: 1 } },
  },
};

const TRAP_BYTES = new Uint8Array([
  0, 97, 115, 109, 1, 0, 0, 0, 1, 4, 1, 96, 0, 0, 3, 2, 1, 0, 7, 8, 1, 4, 98, 111, 111,
  109, 0, 0, 10, 5, 1, 3, 0, 0, 11,
]);

const WASM_MANY_CHILD = (() => {
  const imports = [];
  const flags = [];
  const modules = {};
  for (let i = 0; i < 40; i += 1) {
    imports.push(`import w${i} from "./m${i}.wasm";`);
    flags.push(`w${i} instanceof WebAssembly.Module`);
    modules[`m${i}.wasm`] = { wasm: TRAP_BYTES };
  }
  modules["main.js"] = `${imports.join("\n")}
    export default { fetch() {
      const out = [${flags.join(",")}];
      try { new WebAssembly.Instance(w0, {}).exports.boom(); out.push("no-trap"); }
      catch (e) { out.push(e instanceof WebAssembly.RuntimeError ? "trap" : e?.name); }
      return Response.json(out);
    } };`;
  return {
    compatibilityDate: "2026-12-14",
    mainModule: "main.js",
    modules,
  };
})();

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/data-legacy") {
      return Response.json(await runChild(env, "data-legacy", {
        compatibilityDate: "2026-12-14",
        compatibilityFlags: ["legacy_module_registry"],
        mainModule: "main.js",
        modules: {
          "main.js": `import t from "./data:helper.js"; export default { fetch() { return Response.json({ t }); } };`,
          "data:helper.js": { text: "legacy ok" },
        },
      }));
    }
    if (path === "/legacy-dot-module") {
      return Response.json(await runChild(env, "legacy-dot-module", {
        compatibilityDate: "2026-12-14",
        compatibilityFlags: ["legacy_module_registry"],
        mainModule: "main.js",
        modules: {
          "main.js": `import cjs from "./c.cjs"; export default { fetch() { return Response.json(cjs); } };`,
          "c.cjs": { cjs: `module.exports = require("./dep.txt");` },
          "./dep.txt": { text: "dot ok" },
        },
      }));
    }
    if (path === "/forged") {
      try {
        const w = env.LOADER.get("forged", () => ({
          compatibilityDate: "2026-12-14",
          mainModule: "main.js",
          modules: {
            "main.js": "export default { fetch() { return new Response('ok'); } };",
            "bad": "export default 1;",
          },
          __celloExplicitModules: { bad: "js" },
        }));
        const res = await w.getEntrypoint().fetch("https://child.test/");
        return Response.json({ ok: true, body: await res.text() });
      } catch (e) {
        return Response.json({ errorName: e?.name ?? null, errorMessage: e?.message ?? String(e) });
      }
    }
    if (path === "/node-compat") {
      return Response.json({
        default: await runChild(env, "node-default", BUILTIN_NO_COMPAT([], "2026-12-14")),
        noCompat: await runChild(env, "node-no", BUILTIN_NO_COMPAT(["no_nodejs_compat", "no_nodejs_compat_v2"])),
        oldDate: await runChild(env, "node-old", BUILTIN_NO_COMPAT([], "2026-08-03")),
      });
    }
    if (path === "/shadow") {
      return Response.json(await runChild(env, "shadow", {
        compatibilityDate: "2026-12-14",
        mainModule: "main.js",
        modules: {
          "main.js": `import * as ns from "node:util";
            import cjs from "./c.cjs";
            export default { fetch() { return Response.json({
              cjs,
              nsKeys: Object.keys(ns).sort(),
              nsMarker: ns.marker,
              nsDefault: ns.default,
              resolved: import.meta.resolve("util"),
            }); } };`,
          "c.cjs": { cjs: `let r;
            try { r = require("node:util"); r = r && typeof r === "object" && !r.errorName ? { keys: Object.keys(r).sort(), marker: r.marker, dflt: r.default } : r; }
            catch (e) { r = { name: e?.name, message: e?.message }; }
            module.exports = { value: r };` },
          "node:util": { js: `export const marker = 1; export default 2;` },
        },
      }));
    }
    if (path === "/tla") {
      const out = {};
      for (const [label, flags, pre] of [
        ["newPreDefault", [], true],
        ["newNoPreDefault", [], false],
        ["newPreEnable", ["enable_top_level_await_in_require"], true],
        ["legacyPreDefault", ["legacy_module_registry"], true],
        ["legacyNoPreDefault", ["legacy_module_registry"], false],
        ["legacyPreEnable", ["legacy_module_registry", "enable_top_level_await_in_require"], true],
        ["legacyNoPreEnable", ["legacy_module_registry", "enable_top_level_await_in_require"], false],
        ["legacyPreDisable", ["legacy_module_registry", "disable_top_level_await_in_require"], true],
      ]) out[label] = await runChild(env, "tla-" + label, TLA_CHILD(flags, pre));
      return Response.json(out);
    }
    if (path === "/flags") {
      return Response.json({
        newIgnores: await runChild(env, "flags-new", FLAGS_CHILD(["export_commonjs_namespace", "require_returns_namespace"])),
        legacyDefault: await runChild(env, "flags-default", FLAGS_CHILD(["legacy_module_registry"])),
        legacyNs: await runChild(env, "flags-ns", FLAGS_CHILD(["legacy_module_registry", "export_commonjs_namespace"])),
        legacyBothNs: await runChild(env, "flags-both", FLAGS_CHILD(["legacy_module_registry", "export_commonjs_namespace", "require_returns_namespace"])),
      });
    }
    if (path === "/cycle") {
      return Response.json({
        newCycle: await runChild(env, "cycle-new", CYCLE_CHILD([])),
        legacyCycle: await runChild(env, "cycle-legacy", CYCLE_CHILD(["legacy_module_registry"])),
      });
    }
    if (path === "/query-cjs") {
      return Response.json(await runChild(env, "query-cjs", QUERY_CJS_CHILD));
    }
    if (path === "/synthetic-query") {
      return Response.json(await runChild(env, "synthetic-query", SYNTHETIC_QUERY_CHILD));
    }
    if (path === "/wasm-many") {
      return Response.json(await runChild(env, "wasm-many", WASM_MANY_CHILD));
    }
    return new Response("not found", { status: 404 });
  },
};
