// Modified by Ryuz Corp (Cello): RPC disposal fixture (upstream #260). Apache-2.0.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

export class Slow extends DurableObject {
  slow(ms = 60) {
    return new Promise((resolve) => setTimeout(() => resolve("done"), ms));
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
