// #397: JS module identities under the new module registry. The root worker
// is served at its fixture's compatibility date; each request loads a Dynamic
// Worker at the mode named by the path so all three registry settings are
// compared in one fixture source.
const MODES = {
  new: { date: "2026-12-14", flags: [] },
  legacy: { date: "2026-12-14", flags: ["legacy_module_registry"] },
  predate: { date: "2026-11-16", flags: [] },
};

const NESTED = `export function probe() {
  let stack = null;
  try { throw new Error("nested boom"); } catch (error) { stack = error.stack; }
  const m = import.meta;
  return {
    url: m.url === undefined ? "<undefined>" : m.url,
    main: m.main === undefined ? "<undefined>" : m.main,
    filename: m.filename === undefined ? "<undefined>" : m.filename,
    dirname: m.dirname === undefined ? "<undefined>" : m.dirname,
    resolve: typeof m.resolve,
    keys: Object.keys(m).sort(),
    stack,
  };
}`;

const DYNAMIC = `export function probe() {
  let stack = null;
  try { throw new Error("dynamic boom"); } catch (error) { stack = error.stack; }
  const m = import.meta;
  return {
    url: m.url === undefined ? "<undefined>" : m.url,
    main: m.main === undefined ? "<undefined>" : m.main,
    keys: Object.keys(m).sort(),
    stack,
  };
}`;

const CHILD_MAIN = `import { probe } from "./nested.js";
const metaProbe = () => {
  let stack = null;
  try { throw new Error("child main boom"); } catch (error) { stack = error.stack; }
  const m = import.meta;
  return {
    url: m.url === undefined ? "<undefined>" : m.url,
    main: m.main === undefined ? "<undefined>" : m.main,
    filename: m.filename === undefined ? "<undefined>" : m.filename,
    dirname: m.dirname === undefined ? "<undefined>" : m.dirname,
    resolve: typeof m.resolve,
    resolved: typeof m.resolve === "function" ? m.resolve("./nested.js?x#y") : null,
    keys: Object.keys(m).sort(),
    stack,
  };
};
export default {
  async fetch() {
    const mod = await import("./lib/dynamic.js");
    return Response.json({ main: metaProbe(), nested: probe(), dynamic: mod.probe() });
  },
};`;

const rootStack = () => {
  try {
    throw new Error("root boom");
  } catch (error) {
    return error.stack;
  }
};

const rootMeta = () => {
  const m = import.meta;
  return {
    url: m.url === undefined ? "<undefined>" : m.url,
    main: m.main === undefined ? "<undefined>" : m.main,
    filename: m.filename === undefined ? "<undefined>" : m.filename,
    dirname: m.dirname === undefined ? "<undefined>" : m.dirname,
    resolve: typeof m.resolve,
    resolved: typeof m.resolve === "function" ? m.resolve("./nested.js?x#y") : null,
    keys: Object.keys(m).sort(),
    stack: rootStack(),
  };
};

const frames = (stack) => String(stack ?? "").split("\n").map((line) => line.trim()).map((line) => {
  const match = line.match(/(file:\/\/\/bundle\/[^)\s]+|[A-Za-z0-9_./-]+\.js):(\d+):(\d+)/);
  return match ? `${match[1]}:${match[2]}:${match[3]}` : null;
}).filter(Boolean);

const withFrames = (value) => {
  const out = { ...value, frames: frames(value.stack) };
  delete out.stack;
  return out;
};

export default {
  async fetch(request, env) {
    const mode = new URL(request.url).pathname.slice(1);
    const spec = MODES[mode];
    if (!spec) return new Response("not found", { status: 404 });
    const worker = env.LOADER.get(mode, () => ({
      compatibilityDate: spec.date,
      compatibilityFlags: spec.flags,
      mainModule: "main.js",
      modules: {
        "main.js": CHILD_MAIN,
        "nested.js": NESTED,
        "lib/dynamic.js": DYNAMIC,
      },
    }));
    const response = await worker.getEntrypoint().fetch("https://child.test/");
    const child = await response.json();
    return Response.json({
      root: withFrames(rootMeta()),
      child: {
        main: withFrames(child.main),
        nested: withFrames(child.nested),
        dynamic: withFrames(child.dynamic),
      },
    });
  },
};
