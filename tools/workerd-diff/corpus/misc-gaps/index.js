// Minor API gaps from #396: node:util.MIMEType.parse, Blob.slice [Clamp]
// rounding, and Durable Object locationHint validation. Every value is a
// plain JSON observation so the transcript is stable on both runtimes.
import { DurableObject } from "cloudflare:workers";
import { MIMEType } from "node:util";

const errorInfo = (error) => ({
  name: error?.name ?? String(error),
  message: error?.message ?? String(error),
});

export class Obj extends DurableObject {
  fetch() {
    return new Response("ok");
  }
}

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/mime-parse") {
      const inputs = [
        "text/plain; charset=utf-8",
        " Text/Plain ;a=b ",
        "text/plain; charset=\"utf-8\"",
        "nope",
        "",
        null,
        undefined,
        5,
        { toString: () => "a/b" },
        { toString: () => { throw new Error("boom"); } },
      ];
      const results = inputs.map((input) => {
        try {
          const mime = MIMEType.parse(input);
          return mime === null ? null : {
            text: mime.toString(),
            essence: mime.essence,
            params: [...mime.params],
          };
        } catch (error) {
          return { threw: errorInfo(error) };
        }
      });
      return Response.json({
        type: typeof MIMEType.parse,
        length: MIMEType.parse.length,
        results,
      });
    }
    if (path === "/blob-slice-clamp") {
      const blob = new Blob(["abcdef"]);
      const small = new Blob(["abcd"]);
      const cases = [
        ["fractional", 1.9, 4.2],
        ["ties", 1.5, 2.5],
        ["mids", 0.5, 3.5],
        ["negative", -1.5],
        ["nan", NaN, NaN],
        ["infiniteEnd", 0, Infinity],
        ["infiniteStart", Infinity],
        ["negativeInfinite", -Infinity, 2],
        ["largeEnd", 1, 2 ** 32],
        ["hugeNegative", -(2 ** 53)],
        ["huge", 2 ** 64],
        ["strings", "1", "3"],
        ["roundDown", 2.4, 3.4],
        ["roundUp", 2.5, 3.5],
      ];
      const results = [];
      for (const [label, ...args] of cases) {
        const sliced = blob.slice(...args);
        results.push([label, sliced.size, await sliced.text()]);
      }
      const smallResults = [];
      for (const args of [[1.5, 2.5], [0.5, 3.5], [-1.5], [NaN, NaN], [2.5, 3.5]]) {
        const sliced = small.slice(...args);
        smallResults.push([sliced.size, await sliced.text()]);
      }
      return Response.json({
        results,
        smallResults,
        types: [
          new Blob(["a"], { type: "text/\u007fplain" }).type,
          new Blob(["a"], { type: "text/\u0080plain" }).type,
        ],
      });
    }
    if (path === "/location-hint") {
      const id = env.OBJ.idFromName("hint");
      const attempt = (get) => {
        try {
          get();
          return "ok";
        } catch (error) {
          return errorInfo(error);
        }
      };
      return Response.json({
        offpeak: attempt(() => env.OBJ.get(id, { locationHint: "offpeak" })),
        offpeakByName: attempt(() =>
          env.OBJ.getByName("hint", { locationHint: "offpeak" })),
        wnam: attempt(() => env.OBJ.get(id, { locationHint: "wnam" })),
        bogus: attempt(() => env.OBJ.get(id, { locationHint: "bogus" })),
        numberHint: attempt(() => env.OBJ.get(id, { locationHint: 5 })),
        nullHint: attempt(() => env.OBJ.get(id, { locationHint: null })),
        empty: attempt(() => env.OBJ.get(id, {})),
        undefinedOption: attempt(() => env.OBJ.get(id, undefined)),
        nullOption: attempt(() => env.OBJ.get(id, null)),
        primitiveOption: attempt(() => env.OBJ.get(id, 5)),
      });
    }
    return new Response("not found", { status: 404 });
  },
};
