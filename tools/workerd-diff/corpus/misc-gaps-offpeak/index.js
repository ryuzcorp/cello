// `offpeak_location_hint` allows the offpeak hint on Durable Object stubs.
import { DurableObject } from "cloudflare:workers";

export class Obj extends DurableObject {
  fetch() {
    return new Response("ok");
  }
}

export default {
  async fetch(request, env) {
    const id = env.OBJ.idFromName("hint");
    const out = {};
    try {
      env.OBJ.get(id, { locationHint: "offpeak" });
      out.get = "ok";
    } catch (error) {
      out.get = [error?.name ?? String(error), error?.message ?? String(error)];
    }
    try {
      env.OBJ.getByName("hint", { locationHint: "offpeak" });
      out.getByName = "ok";
    } catch (error) {
      out.getByName = [error?.name ?? String(error), error?.message ?? String(error)];
    }
    return Response.json(out);
  },
};
