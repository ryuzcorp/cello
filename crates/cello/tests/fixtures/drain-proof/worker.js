// Fixture for the `--require-drain-proof` black-box tests.
//
// `/touch` acknowledges one Durable Object storage write, which is what makes
// the bucket hold portable per-cell data (and, for fleet or bundle acks, a
// session log record). `/hold-cell` writes and then never answers inside the
// cell's own event, so a handoff with a short budget cannot drain.

export class Cell {
  constructor(state) {
    this.state = state;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const n = ((await this.state.storage.get("n")) ?? 0) + 1;
    await this.state.storage.put("n", n);
    if (url.pathname === "/hang") {
      // The write is acknowledged; the event never settles.
      await new Promise(() => {});
    }
    return Response.json({ n });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/touch") {
      const stub = env.CELL.get(env.CELL.idFromName("one"));
      const answer = await stub.fetch("https://cell/");
      return new Response(await answer.text(), {
        headers: { "content-type": "application/json" },
      });
    }
    if (url.pathname === "/hold-cell") {
      const stub = env.CELL.get(env.CELL.idFromName("one"));
      await stub.fetch("https://cell/hang");
    }
    return new Response("ok");
  },
};
