// #397: Worker Loader explicit module kinds (cjs, text, data, json, py) under
// the new module registry and legacy_module_registry.
const CHILD = `
import cjs from "./lib.cjs";
import text from "./text.txt";
import data from "./bin.dat";
import json from "./data.json";
import jsonStr from "./str.json";
import * as cjsNs from "./lib.cjs";
import protoText from "./__proto__";
const importMeta = () => ({ url: import.meta.url === undefined ? "<undefined>" : import.meta.url, main: import.meta.main === undefined ? "<undefined>" : import.meta.main });
export default {
  async fetch() {
    const dyn = {};
    for (const [key, spec] of [["cjs","./lib.cjs"],["text","./text.txt"],["data","./bin.dat"],["json","./data.json"],["jsonStr","./str.json"],["missing","./missing.cjs"]]) {
      try { const m = await import(spec); dyn[key] = Object.keys(m); }
      catch (e) { dyn[key] = { errorName: e?.name, errorMessage: e?.message }; }
    }
    const dynCjs = await import("./lib.cjs");
    return Response.json({
      meta: importMeta(),
      cjs: {
        beforeSame: cjs.beforeSame,
        greeting: cjs.greeting,
        text: cjs.text,
        json: cjs.json,
        filename: cjs.filename,
        dirname: cjs.dirname,
        modulePath: cjs.modulePath,
        exportsIsModuleExportsAfter: cjs.exportsIsModuleExportsAfter,
        thisKind: cjs.thisKind,
        stack: cjs.stack,
        requireMissing: cjs.requireMissing,
        requireBuiltin: cjs.requireBuiltin,
        keys: Object.keys(cjs),
      },
      nsKeys: Object.keys(cjsNs),
      sameCjs: cjs === dynCjs.default,
      text,
      dataKind: data instanceof ArrayBuffer ? "ArrayBuffer" : Object.prototype.toString.call(data),
      dataLen: data.byteLength,
      dataText: new TextDecoder().decode(data),
      json,
      jsonStr,
      jsonStrKind: typeof jsonStr,
      protoText,
      dyn,
    });
  },
};
`;
const CHILD_MODULES = {
  "main.js": CHILD,
  "lib.cjs": {
    cjs: `
const helper = require("./helper.cjs");
const text = require("./text.txt");
const json = require("./data.json");
let requireMissing = null;
try { require("./missing.cjs"); } catch (e) { requireMissing = { name: e?.name, message: e?.message }; }
let requireBuiltin = null;
try { const util = require("node:util"); requireBuiltin = { kind: typeof util, format: typeof util.format }; } catch (e) { requireBuiltin = { name: e?.name, message: e?.message }; }
const beforeSame = exports === module.exports;
const originalExports = exports;
module.exports = {
  beforeSame,
  greeting: helper.greet("Alice"),
  text,
  json,
  filename: __filename,
  dirname: __dirname,
  modulePath: module.path,
  exportsIsModuleExportsAfter: null,
  thisKind: this === globalThis ? "global" : (this && typeof this === "object" ? "object" : typeof this),
  stack: (() => { try { throw new Error("cjs boom"); } catch (e) { return String(e.stack).split("\\n").map((l) => l.trim()).filter((l) => l.includes("lib.cjs")); } })(),
  requireMissing,
  requireBuiltin,
};
module.exports.exportsIsModuleExportsAfter = originalExports === module.exports;
`,
  },
  "helper.cjs": { cjs: `exports.greet = function(name) { return "hi " + name; }; module.exports.extra = 42;` },
  "text.txt": { text: "hello text" },
  "bin.dat": { data: new TextEncoder().encode("bytes here") },
  "data.json": { json: { a: 1, list: [true, null, "x"] } },
  "str.json": { json: "plain string" },
};
// A module literally named "__proto__" must be recorded as a module, not
// swallowed by an ordinary object's prototype setter.
Object.defineProperty(CHILD_MODULES, "__proto__", {
  value: { text: "proto-text" },
  enumerable: true,
});
const MODES = {
  new: { date: "2026-12-14", flags: [] },
  legacy: { date: "2026-12-14", flags: ["legacy_module_registry"] },
};
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    const mode = MODES[path.slice(1)];
    if (!mode) {
      if (path === "/py") {
        try {
          const worker = env.LOADER.get("py", () => ({
            compatibilityDate: "2026-12-14",
            mainModule: "main.js",
            modules: { "main.js": "export default { fetch() { return new Response('ok'); } };", "foo.py": { py: "x = 1" } },
          }));
          await worker.getEntrypoint().fetch("https://child.test/");
          return Response.json({ ok: true });
        } catch (e) {
          return Response.json({ name: e?.name ?? null, message: e?.message ?? String(e) });
        }
      }
      return new Response("not found", { status: 404 });
    }
    const worker = env.LOADER.get(path.slice(1), () => ({
      compatibilityDate: mode.date,
      compatibilityFlags: mode.flags,
      mainModule: "main.js",
      modules: CHILD_MODULES,
    }));
    const res = await worker.getEntrypoint().fetch("https://child.test/");
    return new Response(await res.text(), { headers: { "content-type": "application/json" } });
  },
};
