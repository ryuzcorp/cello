// #395: JS RPC call promises are disposable; with rpc_dispose_cancels_call
// disposing a pending promise cancels the call and rejects with AbortError.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const info = (error) => ({ name: error?.name ?? String(error), message: String(error?.message ?? error) });
const attempt = async (fn) => {
  try { return { ok: await fn() }; } catch (error) { return { error: info(error) }; }
};

export class Obj extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.state = state;
    this.calls = new Map();
  }
  async slow(id, ms = 100) {
    this.calls.set(id, "started");
    await new Promise((resolve) => setTimeout(resolve, ms));
    this.calls.set(id, "finished");
    return "done";
  }
  async probe(id) {
    return this.calls.get(id) ?? "absent";
  }
  async mark(id) {
    this.calls.set(id, "finished");
  }
}

export class Local extends WorkerEntrypoint {
  async slow(id, ms = 80) {
    await new Promise((resolve) => setTimeout(resolve, ms));
    await this.env.OBJ.getByName("rpc-probe").mark(id);
    return "done";
  }
}

export default {
  async scheduled(controller, env) {
    await new Promise((resolve) => setTimeout(resolve, 80));
    await env.OBJ.getByName("rpc-probe").mark(controller.cron);
  },
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/health") return new Response("ok");
    const stub = env.OBJ.getByName("rpc-dispose");
    const out = {
      flag: globalThis.Cloudflare.compatibilityFlags["rpc_dispose_cancels_call"],
    };
    if (url.pathname === "/pending") {
      const id = url.searchParams.get("id") ?? "pending";
      const promise = stub.slow(id, 80);
      out.disposeType = typeof promise[Symbol.dispose];
      promise[Symbol.dispose]();
      promise[Symbol.dispose]();
      out.await = await attempt(() => promise);
      promise[Symbol.dispose]();
      out.awaitAgain = await attempt(() => promise);
      await new Promise((resolve) => setTimeout(resolve, 150));
      out.probe = await stub.probe(id);
      return Response.json(out);
    }
    if (url.pathname === "/using") {
      const id = url.searchParams.get("id") ?? "using";
      const events = [];
      const onEvent = (event) => {
        events.push(event.reason?.name ?? String(event.reason));
        event.preventDefault();
      };
      addEventListener("unhandledrejection", onEvent);
      try {
        {
          using promise = stub.slow(id, 80);
          out.disposeType = typeof promise[Symbol.dispose];
        }
        await new Promise((resolve) => setTimeout(resolve, 150));
      } finally {
        removeEventListener("unhandledrejection", onEvent);
      }
      out.events = events;
      out.probe = await stub.probe(id);
      return Response.json(out);
    }
    if (url.pathname === "/after") {
      const id = url.searchParams.get("id") ?? "after";
      const promise = stub.slow(id, 5);
      out.disposeType = typeof promise[Symbol.dispose];
      out.result = await promise;
      promise[Symbol.dispose]();
      out.again = await promise;
      return Response.json(out);
    }
    if (url.pathname === "/entrypoint-pending") {
      const id = url.searchParams.get("id") ?? "entrypoint";
      const via = url.searchParams.get("via") ?? "local";
      const promise = via === "svc"
        ? env.SVC.slow(id, 80)
        : ctx.exports.Local.slow(id, 80);
      out.disposeType = typeof promise[Symbol.dispose];
      promise[Symbol.dispose]();
      out.after = await attempt(() => promise);
      await new Promise((resolve) => setTimeout(resolve, 150));
      out.probe = await env.OBJ.getByName("rpc-probe").probe(id);
      return Response.json(out);
    }
    if (url.pathname === "/scheduled-pending") {
      const id = url.searchParams.get("id") ?? "scheduled";
      const promise = env.SELF.scheduled({ cron: id });
      out.disposeType = typeof promise[Symbol.dispose];
      if (typeof promise[Symbol.dispose] === "function") {
        out.disposed = true;
        promise[Symbol.dispose]();
      }
      const outcome = await attempt(() => promise);
      out.after = {
        ok: "ok" in outcome,
        name: outcome.error?.name ?? null,
      };
      await new Promise((resolve) => setTimeout(resolve, 150));
      out.probe = await env.OBJ.getByName("rpc-probe").probe(id);
      return Response.json(out);
    }
    if (url.pathname === "/scheduled-using") {
      const id = url.searchParams.get("id") ?? "scheduled-using";
      const events = [];
      const onEvent = (event) => {
        events.push(event.reason?.name ?? String(event.reason));
        event.preventDefault();
      };
      addEventListener("unhandledrejection", onEvent);
      try {
        {
          using promise = env.SELF.scheduled({ cron: id });
          out.disposeType = typeof promise[Symbol.dispose];
        }
        await new Promise((resolve) => setTimeout(resolve, 150));
      } finally {
        removeEventListener("unhandledrejection", onEvent);
      }
      out.events = events;
      out.probe = await env.OBJ.getByName("rpc-probe").probe(id);
      return Response.json(out);
    }
    return new Response("not found", { status: 404 });
  },
};
