// Modified by Ryuz Corp (Cello): RPC disposal fixture (upstream #260). Apache-2.0.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

export class Slow extends DurableObject {
  slow(ms = 60) {
    return new Promise((resolve) => setTimeout(() => resolve("done"), ms));
  }
  mark(id) {
    this.marks ??= new Map();
    this.marks.set(id, "finished");
  }
  probe(id) {
    return this.marks?.get(id) ?? "absent";
  }
}

export class Local extends WorkerEntrypoint {
  async slow(id, ms = 80) {
    await new Promise((resolve) => setTimeout(resolve, ms));
    await this.env.OBJ.getByName("rpc-probe").mark(id);
    return "done";
  }
}

export class ExampleService extends WorkerEntrypoint {
  record() {
    return { value: "example" };
  }
  array() {
    return ["example"];
  }
  primitive() {
    return 1;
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
    if (url.pathname === "/call-dispose") {
      const promise = ctx.exports.ExampleService.record();
      const disposeType = typeof promise[Symbol.dispose];
      const first = await promise;
      promise[Symbol.dispose]();
      const again = await promise;
      return Response.json({ disposeType, first: first.value, again: again.value });
    }
    if (url.pathname === "/do-pending") {
      const promise = env.OBJ.getByName("slow").slow();
      const disposeType = typeof promise[Symbol.dispose];
      promise[Symbol.dispose]();
      promise[Symbol.dispose]();
      let after;
      try {
        after = { ok: await promise };
      } catch (error) {
        after = { error: { name: error?.name, message: error?.message } };
      }
      return Response.json({ disposeType, after });
    }
    if (url.pathname === "/entrypoint-pending") {
      const id = url.searchParams.get("id") ?? "entrypoint";
      const via = url.searchParams.get("via") ?? "local";
      const promise = via === "svc"
        ? env.SVC.slow(id, 80)
        : ctx.exports.Local.slow(id, 80);
      const disposeType = typeof promise[Symbol.dispose];
      if (disposeType === "function") promise[Symbol.dispose]();
      let after;
      try {
        after = { ok: await promise };
      } catch (error) {
        after = { error: { name: error?.name, message: error?.message } };
      }
      await new Promise((resolve) => setTimeout(resolve, 150));
      return Response.json({
        disposeType,
        after,
        probe: await env.OBJ.getByName("rpc-probe").probe(id),
      });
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
          var disposeType = typeof promise[Symbol.dispose];
        }
        await new Promise((resolve) => setTimeout(resolve, 150));
      } finally {
        removeEventListener("unhandledrejection", onEvent);
      }
      return Response.json({
        disposeType,
        events,
        probe: await env.OBJ.getByName("rpc-probe").probe(id),
      });
    }
    if (url.pathname === "/scheduled-pending") {
      const id = url.searchParams.get("id") ?? "scheduled";
      const promise = env.SELF.scheduled({ cron: id });
      const disposeType = typeof promise[Symbol.dispose];
      if (disposeType === "function") promise[Symbol.dispose]();
      let after;
      try {
        after = { ok: await promise };
      } catch (error) {
        after = { error: { name: error?.name, message: error?.message } };
      }
      await new Promise((resolve) => setTimeout(resolve, 150));
      return Response.json({
        disposeType,
        after,
        probe: await env.OBJ.getByName("rpc-probe").probe(id),
      });
    }
    const kind = url.searchParams.get("kind") ?? "record";
    if (!["record", "array", "primitive"].includes(kind))
      return new Response("Invalid kind", { status: 400 });

    const result = await ctx.exports.ExampleService[kind]();
    const hasDispose = typeof result[Symbol.dispose] === "function";

    if (url.pathname === "/inspect") return Response.json({ result, hasDispose });

    try {
      using disposable = result;
      return Response.json({ result: disposable, hasDispose, using: "ok" });
    } catch (error) {
      return Response.json({ hasDispose, error: String(error) }, { status: 500 });
    }
  },
};
