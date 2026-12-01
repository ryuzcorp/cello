// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): CPU limit fixture (#330).

// A Worker that burns CPU without yielding, and one that waits without
// burning any: the first must be terminated at the fixture's `limits.cpu_ms`
// (1 s), the second must answer after 5 s of wall time untouched. The Durable
// Object pins the same two shapes plus an alarm that spins, so the retry the
// termination schedules is observable through `alarmCount`.
import { DurableObject } from "cloudflare:workers";

export class CpuObject extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/do-spin") {
      while (true) {}
    }
    if (url.pathname === "/do-inc") {
      const count = ((await this.ctx.storage.get("count")) ?? 0) + 1;
      await this.ctx.storage.put("count", count);
      return Response.json({ count });
    }
    if (url.pathname === "/do-get") {
      return Response.json({
        count: (await this.ctx.storage.get("count")) ?? 0,
        alarms: (await this.ctx.storage.get("alarmCount")) ?? 0,
      });
    }
    if (url.pathname === "/do-arm") {
      await this.ctx.storage.setAlarm(Date.now() + 1000);
      return Response.json({ armed: true });
    }
    return new Response("not found", { status: 404 });
  }

  async alarm() {
    const alarms = ((await this.ctx.storage.get("alarmCount")) ?? 0) + 1;
    await this.ctx.storage.put("alarmCount", alarms);
    while (true) {}
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/spin") {
      while (true) {}
    }
    if (url.pathname === "/ok") {
      return new Response("ok");
    }
    if (url.pathname === "/throw") {
      throw new Error("boom");
    }
    if (url.pathname === "/wait") {
      await new Promise((resolve) => setTimeout(resolve, 5000));
      return new Response("waited");
    }
    if (url.pathname.startsWith("/do-")) {
      const stub = env.CPU.get(env.CPU.idFromName("test"));
      return stub.fetch(request);
    }
    return new Response("not found", { status: 404 });
  },
};
