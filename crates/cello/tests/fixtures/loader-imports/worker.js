// Modified by Ryuz Corp (Cello): loader sibling-imports fixture (upstream #304). Apache-2.0.
const MAIN = `import { WorkerEntrypoint } from "cloudflare:workers";
import { probe } from "./lib.js";
export default class extends WorkerEntrypoint { fetch() { return Response.json(probe()); } }`;
const LIB = `import { RpcTarget, waitUntil, env } from "cloudflare:workers";
export const probe = () => ({ RpcTarget: typeof RpcTarget, waitUntil: typeof waitUntil, env: typeof env });`;
const SIMPLE = `export default { fetch() { return new Response("ok"); } };`;

export default {
  async fetch(req, env) {
    const path = new URL(req.url).pathname;
    if (path === "/health") return new Response("ok");
    if (path === "/compat") {
      const out = {};
      const run = async (label, code) => {
        try {
          const loaded = env.LOADER.get(label, () => code);
          const res = await loaded.getEntrypoint().fetch(new Request("http://loader/"));
          out[label] = { status: res.status, body: await res.text() };
        } catch (e) {
          out[label] = { error: String(e) };
        }
      };
      await run("dateless", {
        mainModule: "main.js",
        modules: { "main.js": SIMPLE },
      });
      await run("new-date", {
        compatibilityDate: "2026-12-16",
        mainModule: "main.js",
        modules: { "main.js": SIMPLE },
      });
      await run("explicit-udp", {
        compatibilityDate: "2026-11-01",
        compatibilityFlags: ["udp_ingress"],
        mainModule: "main.js",
        modules: { "main.js": SIMPLE },
      });
      return Response.json(out);
    }
    const w = env.LOADER.get("x", () => ({
      compatibilityDate: "2026-01-01",
      mainModule: "main.js",
      modules: { "main.js": MAIN, "lib.js": LIB },
    }));
    try {
      return await w.getEntrypoint().fetch(req);
    } catch (e) {
      return new Response(String(e) + "\n", { status: 500 });
    }
  },
};
