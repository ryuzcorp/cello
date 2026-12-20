// Fetch API object-model probes. Every route returns a 200 JSON transcript of
// what the runtime observed, so the differential harness can compare them.
import { DurableObject } from "cloudflare:workers";


const text = (body) => new Response(body, { headers: { "content-type": "text/plain; charset=utf-8" } });
const tag = (value) => Object.prototype.toString.call(value);
const replacer = (_key, value) => {
  if (value === undefined) return "<undefined>";
  if (typeof value === "function") return "<function>";
  if (typeof value === "symbol") return String(value);
  if (typeof value === "bigint") return `${value}n`;
  return value;
};
const report = (value) => text(JSON.stringify(value, replacer));

const errInfo = (error) => ({
  name: error?.name ?? null,
  message: error?.message ?? null,
  tag: error && typeof error === "object" ? tag(error) : null,
  typeof: typeof error,
});

const settle = (fn) => {
  try {
    return { ok: fn() };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};

const fileInfo = (value) =>
  typeof value === "string"
    ? value
    : { name: value.name, type: value.type, size: value.size, lastModifiedPositive: value.lastModified > 0, tag: tag(value) };

/** Runs a table of label -> thunk, recording each result or thrown error. */
const attempts = (table) => {
  const out = {};
  for (const [label, fn] of Object.entries(table)) out[label] = settle(fn);
  return out;
};

const settleAsync = async (fn) => {
  try {
    return { ok: await fn() };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};

const routes = {
  // ---------------------------------------------------------------- Headers
  "/headers/basics": () => {
    const h = new Headers();
    h.append("X-B", "1");
    h.append("x-b", "2");
    h.set("A", "3");
    h.append("a", "4");
    h.append("Empty", "");
    return {
      entries: [...h],
      keys: [...h.keys()],
      values: [...h.values()],
      get: h.get("X-B"),
      getA: h.get("a"),
      getMissing: h.get("nope"),
      has: [h.has("A"), h.has("a"), h.has("missing")],
      afterDelete: (() => {
        h.delete("A");
        return { entries: [...h], has: h.has("a") };
      })(),
      tag: tag(h),
      proto: Object.getPrototypeOf(h) === Headers.prototype,
    };
  },

  "/headers/validate": () => {
    const h = new Headers();
    return attempts({
      "append empty name": () => h.append("", "v"),
      "append space in name": () => h.append("a b", "v"),
      "append invalid char name": () => h.append("a()", "v"),
      "append CRLF value": () => h.append("a", "line\r\ninject"),
      "append LF only value": () => h.append("a", "line\ninject"),
      "append tab value": () => h.append("a", "tab\there"),
      "append non-ascii value": () => h.append("a", "héllo"),
      "append number name": () => h.append(1, "v"),
      "append null value": () => h.append("n", null),
      "get invalid name": () => h.get("a b"),
      "delete invalid name": () => h.delete("a b"),
      "set NUL value": () => h.set("c", "x\u0000y"),
      "ctor array bad entry": () => new Headers([["a"]]) && "made",
      "ctor record undefined": () => new Headers({ a: undefined }).get("a"),
      "ctor array of 3": () => new Headers([["a", "1", "2"]]).get("a"),
      "ctor number": () => new Headers(7).get("a"),
      "ctor sequence record": () => new Headers({ "X-A": "1", "x-b": "2" }).get("x-a"),
      "ctor empty name": () => new Headers({ "": "v" }) && "made",
      "after all": () => [...h],
    });
  },

  "/headers/set-cookie": () => {
    const h = new Headers();
    h.append("Set-Cookie", "a=1; Path=/");
    h.append("set-cookie", "b=2; HttpOnly");
    h.set("X", "y");
    return {
      get: h.get("set-cookie"),
      getSetCookie: typeof h.getSetCookie === "function" ? h.getSetCookie() : "<missing>",
      entries: [...h],
      combined: [...h].find(([name]) => name === "set-cookie")?.[1],
    };
  },

  "/headers/immutable-redirect": () => {
    const r = Response.redirect("https://example.com/", 302);
    const out = { status: r.status, headers: [...r.headers], location: r.headers.get("location"), type: r.type };
    Object.assign(
      out,
      attempts({
        set: () => r.headers.set("x", "1"),
        append: () => r.headers.append("location", "/next"),
        delete: () => r.headers.delete("location"),
      }),
    );
    return out;
  },

  "/headers/forbidden-request-names": () => {
    const out = {};
    for (const name of ["Host", "Connection", "Content-Length", "Cookie", "Origin", "Referer", "Proxy-Foo", "Sec-Foo", "X-Ok"]) {
      const r = new Request("https://example.com/");
      out[`request:${name}`] = settle(() => {
        r.headers.set(name, "v");
        return r.headers.get(name);
      });
    }
    for (const name of ["Host", "Connection", "Content-Length", "Cookie", "X-Ok"]) {
      const h = new Headers();
      out[`plain:${name}`] = settle(() => {
        h.set(name, "v");
        return h.get(name);
      });
    }
    return out;
  },

  "/headers/incoming-immutable": (request) => {
    const out = { headers: [...request.headers].filter(([name]) => name !== "host") };
    Object.assign(
      out,
      attempts({
        set: () => request.headers.set("x-added", "1"),
        append: () => request.headers.append("x-added", "1"),
        delete: () => request.headers.delete("x-added"),
      }),
    );
    out.after = [...request.headers].filter(([name]) => name !== "host");
    return out;
  },

  // ---------------------------------------------------------------- Request
  "/request/defaults": () => {
    const r = new Request("https://example.com/a/b?q=1");
    return {
      method: r.method,
      url: r.url,
      redirect: r.redirect,
      mode: r.mode,
      credentials: r.credentials,
      cache: r.cache,
      integrity: r.integrity,
      destination: r.destination,
      referrer: r.referrer,
      referrerPolicy: r.referrerPolicy,
      keepalive: r.keepalive,
      bodyUsed: r.bodyUsed,
      body: r.body,
      headers: [...r.headers],
      signalTag: tag(r.signal),
      signalAborted: r.signal.aborted,
      signalReason: r.signal.reason,
      cf: r.cf,
      duplex: r.duplex,
      tag: tag(r),
      proto: Object.getPrototypeOf(r) === Request.prototype,
      isRequest: r instanceof Request,
    };
  },

  "/request/method": () => {
    const out = {};
    for (const method of ["get", "post", "Patch", "DELETE", "options", "head"]) {
      out[`ok:${method}`] = settle(() => new Request("https://e.com/", { method }).method);
    }
    for (const method of ["CONNECT", "trace", "track", "", "GE T", "M-SEARCH"]) {
      out[`bad:${method}`] = settle(() => new Request("https://e.com/", { method }).method);
    }
    return out;
  },

  "/request/options": () => {
    const stream = () => new ReadableStream({ start: (c) => { c.enqueue(new TextEncoder().encode("x")); c.close(); } });
    return attempts({
      "redirect-invalid": () => new Request("https://e.com/", { redirect: "bogus" }).redirect,
      "mode-invalid": () => new Request("https://e.com/", { mode: "bogus" }).mode,
      "mode-navigate": () => new Request("https://e.com/", { mode: "navigate" }).mode,
      "mode-same-origin": () => new Request("https://e.com/", { mode: "same-origin" }).mode,
      "credentials-invalid": () => new Request("https://e.com/", { credentials: "bogus" }).credentials,
      "cache-invalid": () => new Request("https://e.com/", { cache: "bogus" }).cache,
      "cache-only-if-cached": () => new Request("https://e.com/", { cache: "only-if-cached" }).cache,
      "get-with-body": () => new Request("https://e.com/", { method: "GET", body: "x" }).method,
      "head-with-body": () => new Request("https://e.com/", { method: "HEAD", body: "x" }).method,
      "post-with-body": () => new Request("https://e.com/", { method: "POST", body: "x" }).method,
      "duplex-half": () => new Request("https://e.com/", { method: "POST", body: "x", duplex: "half" }).duplex,
      "duplex-full": () => new Request("https://e.com/", { method: "POST", body: "x", duplex: "full" }).duplex,
      "stream-no-duplex": () => new Request("https://e.com/", { method: "POST", body: stream() }).duplex,
      "stream-half": () => new Request("https://e.com/", { method: "POST", body: stream(), duplex: "half" }).duplex,
      "signal-not-signal": () => new Request("https://e.com/", { signal: {} }).signal,
      "invalid-url": () => new Request("not a url").url,
      "relative-url": () => new Request("/x").url,
      integrity: () => new Request("https://e.com/", { integrity: "sha256-x" }).integrity,
      // #169: `headers` is a readonly attribute.
      headersAssign: () => {
        const request = new Request("https://e.com/");
        request.headers = new Headers({ x: "1" });
        return "assigned";
      },
      referrer: () => new Request("https://e.com/", { referrer: "https://r.com/" }).referrer,
      "referrer-empty": () => new Request("https://e.com/", { referrer: "" }).referrer,
      "referrer-junk": () => new Request("https://e.com/", { referrer: "junk" }).referrer,
      cf: () => new Request("https://e.com/", { cf: { a: 1 } }).cf,
      "url-userinfo": () => new Request("https://user:pass@e.com/").url,
    });
  },

  "/request/signal-abort": () => {
    const controller = new AbortController();
    const r = new Request("https://e.com/", { signal: controller.signal });
    const before = r.signal.aborted;
    controller.abort("stop");
    return {
      before,
      after: r.signal.aborted,
      reason: r.signal.reason,
      sameSignal: r.signal === controller.signal,
      ownSignal: new Request("https://e.com/").signal === new Request("https://e.com/").signal,
    };
  },

  "/request/clone": async () => {
    const r = new Request("https://e.com/x", { method: "POST", body: "hello", headers: { "x-a": "1" } });
    const c = r.clone();
    return {
      url: c.url,
      method: c.method,
      headers: [...c.headers],
      bodyUsed: [r.bodyUsed, c.bodyUsed],
      texts: [await r.text(), await c.text()],
      bodyUsedAfter: [r.bodyUsed, c.bodyUsed],
      cloneAfterUse: settle(() => c.clone()),
    };
  },

  "/request/copy-constructor": async () => {
    const original = new Request("https://e.com/x", { method: "POST", body: "hello", headers: { "x-a": "1" } });
    const copy = new Request(original);
    const out = { url: copy.url, method: copy.method, headers: [...copy.headers], cf: copy.cf };
    out.texts = [await copy.text(), await original.text()];
    return out;
  },
  // #339: a Request used as init lends its live body. The transcript pins
  // the adoption (a shared one-shot stream, never a copy), the
  // disturbed/locked construction refusals, init-wins precedence, explicit
  // null versus undefined, the GET/HEAD method-override refusal, inherited
  // getters, and the same contract through fetch().
  "/request/as-init": async (request, _url, env) => {
    const CT = { "content-type": "application/x-www-form-urlencoded" };
    const make = (body = "a=1&b=2") =>
      new Request("https://diff.test/in", { method: "POST", headers: CT, body });
    const keys = async (r) => [...(await r.formData()).keys()];
    const tryIt = async (fn) => {
      try { return await fn(); } catch (e) { return `${e.name}: ${e.message}`; }
    };
    const out = {};
    out.direct = await tryIt(() => keys(make()));
    out.requestAsInput = await tryIt(() => keys(new Request(make())));
    out.core = {
      keys: await tryIt(() => keys(new Request("https://diff.test/out", make()))),
      text: await tryIt(() => new Request("https://diff.test/out", make()).text()),
      bodyNull: new Request("https://diff.test/out", make()).body === null,
    };
    {
      const src = make();
      const derived = new Request("https://diff.test/out", src);
      out.ownership = {
        method: derived.method,
        url: derived.url,
        contentType: derived.headers.get("content-type"),
        sameBody: derived.body === src.body,
        srcUsedAtConstruct: src.bodyUsed,
        srcTextFirst: await tryIt(() => src.text()),
        derivedTextAfter: await tryIt(() => derived.text()),
      };
    }
    {
      const src = make();
      const derived = new Request("https://diff.test/out", src);
      out.ownershipReverse = {
        derivedTextFirst: await tryIt(() => derived.text()),
        srcTextAfter: await tryIt(() => src.text()),
      };
    }
    {
      const srcA = new Request("https://diff.test/a",
        { method: "POST", headers: CT, body: "a=1" });
      const srcB = new Request("https://diff.test/b",
        { method: "POST", headers: CT, body: "bb=22" });
      out.precedence = {
        both: await tryIt(async () => {
          const d = new Request(srcA, srcB);
          return { url: d.url, method: d.method, text: await d.text() };
        }),
        srcAUsed: srcA.bodyUsed,
        srcBUsed: srcB.bodyUsed,
        srcATextAfter: await tryIt(() => srcA.text()),
        srcBTextAfter: await tryIt(() => srcB.text()),
      };
    }
    {
      // An explicit null is a present empty body: the input is not adopted.
      // (`{ body: undefined }` with a Request prior exercises the unrelated
      // buffered input-copy path, which shares fate in workerd and copies
      // here; that baseline divergence is out of scope, so it stays
      // unpinned.)
      const nullSrc = make();
      out.explicitNull = {
        result: await tryIt(async () => {
          const d = new Request(nullSrc, { body: null });
          return { method: d.method, bodyNull: d.body === null, text: await d.text() };
        }),
        srcUsed: nullSrc.bodyUsed,
      };
    }
    {
      const used = make();
      await used.text();
      out.usedInit = await tryIt(async () => {
        const d = new Request("https://diff.test/out", used);
        return { bodyNull: d.body === null, text: await d.text() };
      });
    }
    {
      const locked = make();
      const reader = locked.body.getReader();
      out.lockedInit = await tryIt(async () => {
        const d = new Request("https://diff.test/out", locked);
        return { bodyNull: d.body === null, text: await d.text() };
      });
      reader.releaseLock();
      out.lockedSrcAfterRelease = await tryIt(() => locked.text());
    }
    {
      const mkStream = () => new ReadableStream({ start(c) {
        c.enqueue(new TextEncoder().encode("q=1"));
        c.close();
      } });
      const disturbed = mkStream();
      await disturbed.getReader().read();
      out.plainDisturbed = await tryIt(async () => {
        const d = new Request("https://diff.test/out",
          { method: "POST", body: disturbed, duplex: "half" });
        return { bodyNull: d.body === null, text: await d.text() };
      });
      const held = mkStream();
      const heldReader = held.getReader();
      out.plainLocked = await tryIt(async () => {
        const d = new Request("https://diff.test/out",
          { method: "POST", body: held, duplex: "half" });
        return { bodyNull: d.body === null, text: await d.text() };
      });
      heldReader.releaseLock();
      const comboReq = new Request("https://diff.test/i",
        { method: "POST", body: mkStream(), duplex: "half" });
      const comboReader = comboReq.body.getReader();
      await comboReader.read();
      out.requestCombo = await tryIt(async () => {
        const d = new Request("https://diff.test/out", comboReq);
        return { bodyNull: d.body === null, text: await d.text() };
      });
      comboReader.releaseLock();
    }
    {
      const streamSrc = new Request("https://diff.test/s", {
        method: "POST",
        headers: CT,
        body: new ReadableStream({ start(c) {
          c.enqueue(new TextEncoder().encode("s=1"));
          c.close();
        } }),
        duplex: "half",
      });
      const d = new Request("https://diff.test/out", streamSrc);
      out.streamInit = {
        bodyNull: d.body === null,
        sameBody: d.body === streamSrc.body,
        srcUsedAtConstruct: streamSrc.bodyUsed,
        text: await tryIt(() => d.text()),
        srcTextAfter: await tryIt(() => streamSrc.text()),
      };
    }
    {
      const getSrc = new Request("https://diff.test/g");
      const d = new Request("https://diff.test/out", getSrc);
      out.getInit = {
        method: d.method,
        bodyNull: d.body === null,
        text: await tryIt(() => d.text()),
      };
    }
    {
      const overSrc = make();
      out.methodOverrideGet = await tryIt(async () => {
        const d = new Request(overSrc, { method: "GET" });
        return { method: d.method, bodyNull: d.body === null, text: await d.text() };
      });
      const headSrc = make();
      out.methodOverrideHead = await tryIt(async () => {
        const d = new Request(headSrc, { method: "HEAD" });
        return { method: d.method, bodyNull: d.body === null, text: await d.text() };
      });
      out.overrideSrcAfter = {
        used: overSrc.bodyUsed,
        text: await tryIt(() => overSrc.text()),
      };
    }
    {
      // An inherited getter runs exactly once too: presence and value share
      // one [[Get]] through the prototype (#339).
      let protoReads = 0;
      const init = Object.create({
        method: "POST",
        headers: CT,
        get body() { protoReads++; return "p=1"; },
      });
      out.protoInit = await tryIt(async () => {
        const d = new Request("https://diff.test/out", init);
        return { reads: protoReads, method: d.method, bodyNull: d.body === null, text: await d.text() };
      });
    }
    {
      // A side-effectful `body` getter runs exactly once: the presence
      // decision and the adopted value share one [[Get]] (#339).
      let ctorReads = 0;
      const getterInit = {
        method: "POST",
        headers: CT,
        get body() { ctorReads++; return "a=1"; },
      };
      out.getterCtor = await tryIt(async () => {
        const d = new Request("https://diff.test/out", getterInit);
        return { reads: ctorReads, text: await d.text() };
      });
    }
    {
      // The same single read through a fetch wrapper with a POST input: the
      // init body wins, the input stays untouched.
      const postInput = new Request(`${env.HELPER}/echo`,
        { method: "POST", headers: CT, body: "x=0" });
      let wrapReads = 0;
      const wrapInit = {
        method: "POST",
        headers: CT,
        get body() { wrapReads++; return "bb=22"; },
      };
      out.getterFetchTwo = await tryIt(async () => {
        const echoed = await (await fetch(postInput, wrapInit)).json();
        return {
          reads: wrapReads,
          method: echoed.method,
          bodyBytes: echoed.bodyBytes,
          inputUsed: postInput.bodyUsed,
          inputTextAfter: await tryIt(() => postInput.text()),
        };
      });
    }
    out.fetchInit = await tryIt(async () => {
      const echoed = await (await fetch(`${env.HELPER}/echo`, make())).json();
      return { method: echoed.method, bodyBytes: echoed.bodyBytes };
    });
    {
      const reqA = new Request(`${env.HELPER}/echo`,
        { method: "POST", headers: CT, body: "a=1" });
      const reqB = new Request("https://diff.test/x",
        { method: "POST", headers: CT, body: "bb=22" });
      out.fetchTwo = {
        result: await tryIt(async () => {
          const echoed = await (await fetch(reqA, reqB)).json();
          return { method: echoed.method, bodyBytes: echoed.bodyBytes };
        }),
        reqAUsed: reqA.bodyUsed,
        reqBUsed: reqB.bodyUsed,
        reqATextAfter: await tryIt(() => reqA.text()),
        reqBTextAfter: await tryIt(() => reqB.text()),
      };
    }
    out.incomingAsInit = await tryIt(async () => {
      const d = new Request("https://diff.test/out", request);
      return { method: d.method, bodyNull: d.body === null, text: await d.text() };
    });
    out.incomingCopyAfter = await tryIt(async () => {
      const d = new Request(request);
      return { method: d.method, bodyNull: d.body === null, text: await d.text() };
    });
    out.incomingTextAfter = await tryIt(() => request.text());
    return out;
  },

  // --------------------------------------------------------------- Response
  "/response/defaults": () => {
    const r = new Response();
    return {
      status: r.status,
      statusText: r.statusText,
      type: r.type,
      url: r.url,
      redirected: r.redirected,
      headers: [...r.headers],
      headersMap: { ct: r.headers.get("content-type") },
      body: r.body,
      ok: r.ok,
      tag: tag(r),
      proto: Object.getPrototypeOf(r) === Response.prototype,
      isResponse: r instanceof Response,
      webSocket: r.webSocket,
    };
  },

  "/response/status": () => {
    const stream = new ReadableStream();
    return attempts({
      "99": () => new Response(null, { status: 99 }).status,
      "101": () => new Response(null, { status: 101 }).status,
      "199": () => new Response(null, { status: 199 }).status,
      "200": () => new Response(null, { status: 200 }).status,
      "299": () => new Response(null, { status: 299 }).status,
      "600": () => new Response(null, { status: 600 }).status,
      "0": () => new Response(null, { status: 0 }).status,
      "string": () => new Response(null, { status: "abc" }).status,
      "201.5": () => new Response(null, { status: 201.5 }).status,
      "statusText-newline": () => new Response(null, { status: 200, statusText: "a\nb" }).statusText,
      "statusText-cr": () => new Response(null, { status: 200, statusText: "a\rb" }).statusText,
      "statusText-unicode": () => new Response(null, { status: 200, statusText: "héllo" }).statusText,
      "statusText-plain": () => new Response(null, { status: 201, statusText: "Made It" }).statusText,
      "204-with-string": () => new Response("x", { status: 204 }).status,
      "204-with-null": () => new Response(null, { status: 204 }).status,
      "205-with-string": () => new Response("x", { status: 205 }).status,
      "304-with-string": () => new Response("x", { status: 304 }).status,
      "304-with-null": () => new Response(null, { status: 304 }).status,
      "304-with-stream": () => new Response(stream, { status: 304 }).status,
      "200-with-stream": () => new Response(stream, { status: 200 }).status,
      "ok-201": () => new Response(null, { status: 201 }).ok,
      "ok-404": () => new Response(null, { status: 404 }).ok,
    });
  },

  "/response/static": async () => {
    const out = {};
    const json = Response.json({ a: 1, b: [true, null] });
    out.json = { status: json.status, headers: [...json.headers], type: json.type, text: await json.text() };
    const custom = Response.json("hello", { headers: { "x-y": "z" }, status: 200 });
    out.jsonCustom = { headers: [...custom.headers], text: await custom.text() };
    out.jsonUndefined = settle(() => Response.json(undefined));
    const circular = {};
    circular.self = circular;
    out.jsonCircular = settle(() => Response.json(circular));
    const redirect = Response.redirect("https://example.com/path?a=1", 307);
    out.redirect = {
      status: redirect.status,
      type: redirect.type,
      headers: [...redirect.headers],
      url: redirect.url,
      redirected: redirect.redirected,
      body: redirect.body,
    };
    out.redirect301 = Response.redirect("https://example.com/", 301).status;
    out.redirect308 = Response.redirect("https://example.com/", 308).status;
    out.redirect200 = settle(() => Response.redirect("https://example.com/", 200));
    out.redirect302Default = settle(() => Response.redirect("https://example.com/").status);
    out.redirectBadUrl = settle(() => Response.redirect("not a url", 302));
    out.redirectRelative = settle(() => Response.redirect("/x", 302).headers.get("location"));
    const error = Response.error();
    out.error = {
      status: error.status,
      statusText: error.statusText,
      type: error.type,
      url: error.url,
      headers: [...error.headers],
      body: error.body,
      ok: error.ok,
      redirected: error.redirected,
    };
    return out;
  },

  "/response/webSocket": () => {
    const pair = new WebSocketPair();
    pair[1].accept();
    const response = new Response(null, { status: 101, webSocket: pair[1] });
    return {
      status: response.status,
      hasWebSocket: response.webSocket === pair[1],
      webSocketTag: tag(response.webSocket),
      type: response.type,
      body: response.body,
      plainWebSocket: new Response("x").webSocket,
    };
  },

  // ----------------------------------------------------------- Body mixins
  "/body/invalid-json": async () => {
    const out = {};
    const read = async (label, body) => {
      try {
        out[label] = await new Response(body).json();
      } catch (error) {
        out[label] = errInfo(error);
      }
    };
    await read("invalid", "not json");
    await read("empty", "");
    await read("truncated", '{"a":');
    await read("valid", '{"a":1}');
    await read("scalar", "42x");
    return out;
  },

  "/body/formdata-urlencoded": async () => {
    const res = new Response("a=1&b=hello+world&c=%26&a=2&empty=&d=%E2%9C%93", {
      headers: { "content-type": "application/x-www-form-urlencoded" },
    });
    const fd = await res.formData();
    return { entries: [...fd].map(([name, value]) => [name, fileInfo(value)]), a: fd.getAll("a") };
  },

  "/body/formdata-multipart": async () => {
    const fd = new FormData();
    fd.append("a", "1");
    fd.append("with space", "v");
    fd.append("f", new File(["file-bytes"], "x.txt", { type: "text/plain" }));
    fd.append("blob", new Blob(["blob-bytes"], { type: "application/octet-stream" }), "b.bin");
    const request = new Request("https://e.com/", { method: "POST", body: fd });
    const contentType = request.headers.get("content-type");
    const back = await new Response(await request.arrayBuffer(), { headers: { "content-type": contentType } }).formData();
    return {
      contentTypeKind: contentType.split(";")[0],
      hasBoundary: /boundary=/.test(contentType),
      entries: [...back].map(([name, value]) => [name, fileInfo(value)]),
      roundTrip: [await back.get("a"), await back.get("with space").text()],
    };
  },

  "/body/formdata-wrong-type": () => {
    return attempts({
      json: () => new Response("{}", { headers: { "content-type": "application/json" } }).formData(),
      missing: () => new Response("a=1").formData(),
      plain: () => new Response("a=1", { headers: { "content-type": "text/plain" } }).formData(),
    });
  },

  "/body/blob": async () => {
    const res = new Response("hello", { headers: { "content-type": "Text/Plain; charset=UTF-8" } });
    const blob = await res.blob();
    const bare = await new Response("hello").blob();
    const json = await new Response('{"a":1}', { headers: { "content-type": "application/json" } }).blob();
    return {
      type: blob.type,
      size: blob.size,
      text: await blob.text(),
      tag: tag(blob),
      bareType: bare.type,
      jsonType: json.type,
    };
  },

  "/body/buffers": async () => {
    const one = await new Response("abc").arrayBuffer();
    const two = new Response("abc");
    const bytesValue = typeof two.bytes === "function" ? await two.bytes() : "<missing>";
    return {
      arrayBufferTag: tag(one),
      arrayBufferBytes: one.byteLength,
      bytesTag: tag(bytesValue),
      bytesLength: bytesValue === "<missing>" ? null : bytesValue.length,
      bytesCtor: bytesValue === "<missing>" ? null : bytesValue.constructor?.name ?? null,
      bytesIsUint8: bytesValue === "<missing>" ? null : bytesValue instanceof Uint8Array,
      textEmpty: await new Response("").text(),
      textCrlf: await new Response("a\r\nb").text(),
    };
  },

  "/body/used": async () => {
    const res = new Response("abc");
    const first = await res.text();
    return {
      first,
      second: await res.text().then((v) => ({ ok: v }), (e) => errInfo(e)),
      clone: settle(() => res.clone()),
    };
  },

  // ------------------------------------------------------------------- URL
  "/url/parse": () => {
    const inputs = [
      "https://example.com",
      "https://example.com:443/",
      "HTTP://EXAMPLE.COM/A",
      "https://example.com/a/../b/./c",
      "https://user:pass@example.com/",
      "https://example.com/?",
      "https://example.com/#",
      "https://example.com/path?q=a b",
      "file:///tmp/x",
      "https://[::1]:8080/x",
      "https://example.com/ü",
      "https://example.com:99999/",
      "https:example.com/x",
      "//example.com/x",
      "https://example.com/%7euser",
      "https://example.com/?a=1&a=2#frag",
    ];
    const out = {};
    for (const input of inputs) {
      try {
        const u = new URL(input, "https://base.test/dir/");
        out[input] = {
          href: u.href,
          protocol: u.protocol,
          host: u.host,
          hostname: u.hostname,
          port: u.port,
          pathname: u.pathname,
          search: u.search,
          hash: u.hash,
          origin: u.origin,
          username: u.username,
          password: u.password,
          tag: tag(u),
        };
      } catch (error) {
        out[input] = errInfo(error);
      }
    }
    return out;
  },

  "/url/canparse": () => {
    const out = {};
    for (const input of ["https://a", "not a url", "/rel", "https://exa mple.com", ""]) {
      out[input] = settle(() => ({ can: URL.canParse(input), canBase: URL.canParse(input, "https://base.com/") }));
    }
    out.parse = {
      ok: settle(() => URL.parse("https://a/b")?.href),
      bad: settle(() => URL.parse("nope")),
      rel: settle(() => URL.parse("/x", "https://base.com/dir/")?.href),
      relBad: settle(() => URL.parse("/x")),
    };
    return out;
  },

  "/url/searchparams": () => {
    const u = new URL("https://e.com/p?a=1&b=2&a=3");
    const sp = u.searchParams;
    const out = { initial: [...sp], str: sp.toString(), href: u.href, tag: tag(sp) };
    sp.append("c", "x y");
    sp.set("a", "9");
    sp.delete("b");
    out.after = { entries: [...sp], str: sp.toString(), href: u.href };
    sp.sort();
    out.sorted = { str: sp.toString(), href: u.href };
    u.search = "?z=1";
    out.reassigned = [...sp];
    u.searchParams = "?m=2";
    out.assignedParams = [...sp];
    return out;
  },

  "/url/idna": () => {
    const out = {};
    for (const input of ["\u2603.com", "xn--n3h.com", "\u00d6BB.at", "fa\u00df.de", "127.0.0.1", "0x7f.1", "EXAMPLE.COM"]) {
      out[input] = settle(() => {
        const u = new URL(`https://${input}/`);
        return { hostname: u.hostname, href: u.href };
      });
    }
    return out;
  },

  "/url/relative": () => {
    const out = {};
    for (const [input, base] of [
      ["../x", "https://e.com/a/b/c"],
      ["?q=2", "https://e.com/a?q=1"],
      ["#f", "https://e.com/a?q=1"],
      ["//other.com/x", "https://e.com/"],
      ["x", "https://e.com/a/b"],
      ["", "https://e.com/a/b"],
    ]) {
      out[`${input}@${base}`] = settle(() => new URL(input, base).href);
    }
    return out;
  },

  // ------------------------------------------------- FormData / Blob / File
  "/formdata/basics": async () => {
    const fd = new FormData();
    fd.append("a", "1");
    fd.append("a", "2");
    fd.append("f", new File(["x"], "x.txt", { type: "text/plain" }));
    fd.set("a", "3");
    fd.append("b", new Blob(["zz"], { type: "application/octet-stream" }), "b.bin");
    const out = {
      entries: [...fd].map(([name, value]) => [name, fileInfo(value)]),
      has: [fd.has("a"), fd.has("f"), fd.has("b")],
      getAll: fd.getAll("a"),
      tag: tag(fd),
      proto: Object.getPrototypeOf(fd) === FormData.prototype,
      emptyFileName: null,
    };
    fd.delete("f");
    out.afterDelete = [...fd.keys()];
    fd.append("n", 123);
    out.numberAsString = fd.get("n");
    fd.append("blobNoName", new Blob(["q"]));
    out.anonymousBlobName = fileInfo(fd.get("blobNoName")).name;
    const implicit = new FormData();
    implicit.append("x", new Blob());

    // A form element is not available; a plain record is not accepted.
    out.fromRecord = settle(() => new FormData({ a: "1" }));
    return out;
  },

  "/blob/slice": async () => {
    const b = new Blob(["abcdef"], { type: "TEXT/Plain; charset=utf-8" });
    const s = b.slice(1, 4, "IMAGE/PNG");
    return {
      type: b.type,
      size: b.size,
      slice: { type: s.type, size: s.size, text: await s.text(), tag: tag(s) },
      negSlice: { text: await b.slice(-2).text(), size: b.slice(-2).size },
      bigSlice: { size: b.slice(2, 100).size, text: await b.slice(2, 100).text() },
      emptySlice: { size: b.slice(3, 3).size, type: b.slice(3, 3, "x/y;z").type },
      stream: await new Response(b.stream()).text(),
      arrayBuffer: (await b.arrayBuffer()).byteLength,
      text: await b.text(),
      badType: new Blob([], { type: "t\u00e9xt/plain" }).type,
      plainType: new Blob([], { type: "text/plain; charset=utf-8" }).type,
    };
  },

  "/blob/from-parts": async () => {
    const inner = new Blob(["xy"], { type: "text/inner" });
    const combined = new Blob(["a", inner, new Uint8Array([0x62]), "\u00e9"], { type: "application/x-test" });
    return {
      size: combined.size,
      type: combined.type,
      text: await combined.text(),
      bytes: [...new Uint8Array(await combined.arrayBuffer())],
      json: new Blob(["{bad"]).type,
    };
  },

  "/file/basics": async () => {
    const f = new File(["hi"], "a.txt", { type: "text/plain" });
    const f2 = new File([], "b.txt", { lastModified: 0 });
    return {
      name: f.name,
      size: f.size,
      type: f.type,
      lastModifiedPositive: f.lastModified > 0,
      lastModifiedZero: f2.lastModified,
      text: await f.text(),
      tag: tag(f),
      isBlob: f instanceof Blob,
      isFile: f instanceof File,
      emptyName: new File([], "").name,
      infinity: settle(() => new File([], "c.txt", { lastModified: Infinity }).lastModified),
      nan: settle(() => new File([], "d.txt", { lastModified: NaN }).lastModified),
      negative: settle(() => new File([], "e.txt", { lastModified: -1 }).lastModified),
    };
  },

  // ------------------------------------------------- AbortController/Signal
  "/abort/defaults": () => {
    const controller = new AbortController();
    const before = { aborted: controller.signal.aborted, reason: controller.signal.reason, tag: tag(controller.signal) };
    controller.abort();
    const reason = controller.signal.reason;
    const out = {
      before,
      aborted: controller.signal.aborted,
      reason: { name: reason?.name, message: reason?.message, tag: tag(reason), isDOMException: reason instanceof DOMException },
      abortAgain: (() => {
        controller.abort("ignored");
        return { aborted: controller.signal.aborted, reasonName: controller.signal.reason?.name };
      })(),
      throwIfAborted: settle(() => controller.signal.throwIfAborted()),
      freshThrow: settle(() => new AbortController().signal.throwIfAborted()),
    };
    const custom = new AbortController();
    custom.abort("custom");
    out.custom = custom.signal.reason;
    const number = new AbortController();
    number.abort(42);
    out.number = number.signal.reason;
    const undef = new AbortController();
    undef.abort(undefined);
    out.undefinedReason = { name: undef.signal.reason?.name, tag: tag(undef.signal.reason) };
    return out;
  },

  "/abort/static": async () => {
    const out = {};
    const timeout = AbortSignal.timeout(0);
    await new Promise((resolve) => (timeout.aborted ? resolve() : timeout.addEventListener("abort", resolve, { once: true })));
    out.timeout = { aborted: timeout.aborted, reason: { name: timeout.reason?.name, message: timeout.reason?.message, tag: tag(timeout.reason) } };
    const c1 = new AbortController();
    const c2 = new AbortController();
    const any = AbortSignal.any([c1.signal, c2.signal]);
    out.anyBefore = any.aborted;
    c2.abort("second");
    out.any = { aborted: any.aborted, reason: any.reason };
    out.anyEmpty = settle(() => AbortSignal.any([]).aborted);
    const c3 = new AbortController();
    c3.abort("third");
    const any2 = AbortSignal.any([c3.signal, new AbortController().signal]);
    out.anyAlreadyAborted = { aborted: any2.aborted, reason: any2.reason };
    out.anyBadElement = settle(() => AbortSignal.any([{}]));
    return out;
  },

  // ----------------------------------------------------------------- fetch
  // #383: redirect mode validation and error-mode fetch semantics.
  "/issue/redirect-error": async (_request, _url, env) => {
    const attempt = async (url, init) => await settleAsync(async () => {
      const response = await fetch(url, init);
      return {
        status: response.status,
        redirected: response.redirected,
        location: response.headers.get("location"),
        body: await response.text(),
      };
    });
    return {
      construct: {
        error: settle(() => new Request("https://e.com/", { redirect: "error" }).redirect),
        upperError: settle(() => new Request("https://e.com/", { redirect: "ERROR" }).redirect),
        follow: settle(() => new Request("https://e.com/", { redirect: "FOLLOW" }).redirect),
        manual: settle(() => new Request("https://e.com/", { redirect: "MANUAL" }).redirect),
        bogus: settle(() => new Request("https://e.com/", { redirect: "bogus" }).redirect),
      },
      fetch: {
        errorWithLocation: await attempt(`${env.HELPER}/redirect?code=302&to=/target`, { redirect: "error" }),
        errorWithoutLocation: await attempt(`${env.HELPER}/redirect-bare?code=302`, { redirect: "error" }),
        errorNotModified: await attempt(`${env.HELPER}/not-modified`, { redirect: "error" }),
        manual: await attempt(`${env.HELPER}/redirect?code=302&to=/target`, { redirect: "manual" }),
        follow: await attempt(`${env.HELPER}/redirect?code=302&to=/target`),
      },
    };
  },

  // #393: malformed response heads.
  "/issue/fetch-errors": async (_request, _url, env) => ({
    malformedHeader: await settleAsync(async () => {
      const response = await fetch(`${env.HELPER}/malformed-header`);
      return response.status;
    }),
    malformedStatus: await settleAsync(async () => {
      const response = await fetch(`${env.HELPER}/malformed-status`);
      return response.status;
    }),
    closed: await settleAsync(async () => {
      const response = await fetch(`${env.HELPER}/close-immediately`);
      return response.status;
    }),
  }),

  "/fetch/self": async (_request, _url, env) => {
    const base = env.HELPER;
    const response = await fetch(`${base}/target`);
    return {
      status: response.status,
      ok: response.ok,
      type: response.type,
      path: new URL(response.url).pathname,
      redirected: response.redirected,
      contentType: response.headers.get("content-type"),
      helperHeader: response.headers.get("x-helper"),
      text: await response.text(),
    };
  },

  "/fetch/redirect-modes": async (_request, _url, env) => {
    const base = env.HELPER;
    const follow = await fetch(`${base}/redirect?code=302&to=/target`);
    const manual = await fetch(`${base}/redirect?code=302&to=/target`, { redirect: "manual" });
    const manualBody = await manual.text();
    const follow301 = await fetch(`${base}/redirect?code=301&to=/target`);
    return {
      follow: {
        status: follow.status,
        redirected: follow.redirected,
        path: new URL(follow.url).pathname,
        body: await follow.text(),
      },
      manual: {
        status: manual.status,
        type: manual.type,
        redirected: manual.redirected,
        location: manual.headers.get("location"),
        body: manualBody,
      },
      error: await fetch(`${base}/redirect?code=302&to=/target`, { redirect: "error" }).then(
        () => "resolved",
        (e) => errInfo(e),
      ),
      follow301: { status: follow301.status, path: new URL(follow301.url).pathname },
      bare: { status: (await fetch(`${base}/redirect?code=302&to=/target`, { redirect: "manual" })).status },
    };
  },

  "/fetch/cf-option": async (_request, _url, env) => {
    const base = env.HELPER;
    return {
      withCf: await fetch(`${base}/target`, { cf: { cacheTtl: 30 } }).then(
        async (r) => ({ status: r.status, text: await r.text() }),
        (e) => errInfo(e),
      ),
      withUnknownOption: await fetch(`${base}/target`, { bogusOption: 1 }).then(
        async (r) => ({ status: r.status }),
        (e) => errInfo(e),
      ),
    };
  },

  "/fetch/gzip": async (_request, _url, env) => {
    const base = env.HELPER;
    const response = await fetch(`${base}/gzip`);
    return {
      status: response.status,
      contentEncoding: response.headers.get("content-encoding"),
      contentLength: response.headers.get("content-length"),
      contentType: response.headers.get("content-type"),
      body: await response.text(),
    };
  },

  "/fetch/not-found": async (_request, _url, env) => {
    const base = env.HELPER;
    const response = await fetch(`${base}/not-found`);
    return { status: response.status, ok: response.ok, text: await response.text(), type: response.type };
  },

  "/fetch/echo": async (_request, _url, env) => {
    const base = env.HELPER;
    const response = await fetch(`${base}/echo`, { method: "POST", body: "payload", headers: { "x-sent": "one" } });
    const echoed = await response.json();
    const headers = echoed.headers;
    return {
      method: echoed.method,
      url: echoed.url,
      headers: Object.fromEntries(
        Object.entries(headers).filter(([name]) => !["host", "connection", "content-length", "user-agent", "accept", "accept-encoding", "accept-language", "content-type"].includes(name)),
      ),
      contentLength: headers["content-length"],
      contentType: headers["content-type"],
      bodyBytes: echoed.bodyBytes,
    };
  },

  // #165: a fetched 204/205/304 has no body at all (workerd's `body` is
  // null), so the dictionary guard must not see one.
  "/fetch/null-body": async (_request, _url, env) => {
    const base = env.HELPER;
    const one = async (path) => {
      const response = await fetch(`${base}${path}`);
      return {
        status: response.status,
        bodyIsNull: response.body === null,
        contentType: response.headers.get("content-type"),
        text: await response.text(),
        ok: response.ok,
      };
    };
    return {
      noContent: await one("/no-content"),
      resetContent: await one("/reset-content"),
      notModified: await one("/not-modified"),
    };
  },

  // #180: a forwarded response's `content-length` must not frame the new
  // subrequest body. The origin reports what it actually received.
  "/fetch/reframe": async (_request, _url, env) => {
    const base = env.HELPER;
    const compressed = await fetch(`${base}/gzip`);
    const text = await compressed.text();
    const echoed = await fetch(`${base}/echo`, {
      method: "POST",
      headers: compressed.headers,
      body: text,
    }).then((response) => response.json());
    return {
      // The response object keeps both headers (#180).
      responseEncoding: compressed.headers.get("content-encoding"),
      responseLength: compressed.headers.get("content-length"),
      // The origin frames the body the host sent, not the replayed length.
      sentLength: echoed.headers["content-length"],
      sentBytes: echoed.bodyBytes,
      body: text,
    };
  },

  // #182: a Worker may replay an odd header name; workerd drops what its
  // header layer cannot represent and keeps the response. A control byte in a
  // value is not compared here: workerd writes it raw, which is not a legal
  // field value and hyper refuses it, so cello drops the byte (pinned by
  // `fetch_api_conformance` instead).
  "/raw/odd-headers": () =>
    new Response("ok", {
      headers: {
        "": "v",
        "x-ok": "1",
        "\u2713": "v",
      },
    }),

  // -------------------------------------------------------------- incoming
  "/incoming/request": (request) => {
    const base = new URL(request.url).origin;
    // `?without=cfKeysSorted` drops the edge-metadata keys: cello hardcodes
    // `cf` to `{}`, so the key lists can never agree by construction.
    const without = new URL(request.url).searchParams.get("without");
    const out = {
      url: request.url.replace(base, "<base>"),
      method: request.method,
      headers: [...request.headers].filter(([name]) => name !== "host"),
      mode: request.mode,
      redirect: request.redirect,
      credentials: request.credentials,
      cache: request.cache,
      destination: request.destination,
      referrer: request.referrer,
      referrerPolicy: request.referrerPolicy,
      signalAborted: request.signal.aborted,
      body: request.body,
      cfUndefined: request.cf === undefined,
      cfKeysSorted: request.cf ? Object.keys(request.cf).sort() : null,
      type: tag(request),
      urlHasTrailing: new URL(request.url).pathname,
    };
    if (without === "cfKeysSorted") delete out.cfKeysSorted;
    return out;
  },


  // ------------------------------------------------ string-body content type
  "/body/string-headers": async () => {
    const stringBody = new Response("hello");
    const bytesBody = new Response(new Uint8Array([104, 105]));
    const streamBody = new Response(new Blob(["hi"]).stream());
    const paramsBody = new Response(new URLSearchParams("a=1"));
    const requestString = new Request("https://e.com/", { method: "POST", body: "hello" });
    const requestBytes = new Request("https://e.com/", { method: "POST", body: new Uint8Array([104]) });
    const stringBlob = await new Response("hello").blob();
    const bytesBlob = await new Response(new Uint8Array([104])).blob();
    return {
      string: [...stringBody.headers],
      bytes: [...bytesBody.headers],
      stream: [...streamBody.headers],
      params: [...paramsBody.headers],
      requestString: [...requestString.headers],
      requestBytes: [...requestBytes.headers],
      stringBlobType: stringBlob.type,
      bytesBlobType: bytesBlob.type,
      stringText: await stringBody.text(),
    };
  },

  "/raw/string-response": () => new Response("hello"),
  "/raw/json-response": () => Response.json({ a: 1, b: [1, 2] }),
  "/raw/bytes-response": () => new Response(new Uint8Array([104, 105])),

  // ------------------------------------------- redirect mode propagation
  "/fetch/request-redirect-propagation": async (request, _url, env) => {
    const target = new Request(`${env.HELPER}/redirect?code=302&to=/target`, request);
    const response = await fetch(target);
    return {
      incomingRedirect: request.redirect,
      constructedRedirect: target.redirect,
      status: response.status,
      redirected: response.redirected,
      path: new URL(response.url).pathname,
      body: await response.text(),
    };
  },

  "/fetch/request-redirect-manual-override": async (request, _url, env) => {
    const manual = new Request(request, { redirect: "manual" });
    const response = await fetch(new Request(`${env.HELPER}/redirect?code=302&to=/target`, manual));
    return {
      redirect: manual.redirect,
      status: response.status,
      redirected: response.redirected,
      path: new URL(response.url).pathname,
    };
  },

  // --------------------------------------------------- object-model tags
  "/incoming/instanceof": (request) => ({
    isRequest: request instanceof Request,
    tag: tag(request),
    headersTag: tag(request.headers),
    signalTag: tag(request.signal),
    bodyTag: request.body === null ? null : tag(request.body),
    cfTag: tag(request.cf),
    urlTag: tag(new URL(request.url)),
    bodyUsed: request.bodyUsed,
    bodyIsNull: request.body === null,
  }),

  // -------------------------------------------------- request body mixins
  "/request/formdata-body": async (request) => {
    const form = await request.formData();
    return { entries: [...form].map(([name, value]) => [name, fileInfo(value)]) };
  },

  "/request/bytes-body": async (request) => {
    const bytes = await request.clone().bytes();
    const buffer = await request.arrayBuffer();
    return {
      bytes: [...bytes],
      arrayBuffer: [...new Uint8Array(buffer)],
      ctor: bytes.constructor?.name ?? null,
      isUint8: bytes instanceof Uint8Array,
      tag: tag(bytes),
    };
  },

  // -------------------------------------------------------- immutability
  "/response/error-immutable": () => {
    const error = Response.error();
    const json = Response.json({});
    const out = {
      errorHeaders: [...error.headers],
      jsonHeaders: [...json.headers],
      errorGuard: attempts({
        set: () => error.headers.set("x", "1"),
        append: () => error.headers.append("x", "1"),
        delete: () => error.headers.delete("content-type"),
      }),
      jsonGuard: attempts({ set: () => json.headers.set("x", "1") }),
    };
    return out;
  },

  "/request/cache-valid": () => {
    const out = {};
    for (const cache of ["no-store", "reload", "no-cache", "force-cache", "default"]) {
      out[cache] = settle(() => new Request("https://e.com/", { cache }).cache);
    }
    return out;
  },

  "/request/header-array-record": () => {
    const request = new Request("https://e.com/", { headers: { a: ["x", "y"] } });
    const headers = new Headers({ a: ["x", "y"] });
    return { request: [...request.headers], headers: [...headers] };
  },

  "/fetch/cache-option": async (_request, _url, env) => {
    const base = env.HELPER;
    const run = async (init) =>
      fetch(`${base}/target`, init).then(
        async (r) => ({ status: r.status, text: await r.text() }),
        (e) => errInfo(e),
      );
    return {
      noStore: await run({ cache: "no-store" }),
      bogus: await run({ cache: "bogus" }),
      integrity: await run({ integrity: "sha256-x" }),
      duplex: await run({ duplex: "full" }),
    };
  },

  "/request/null-body-read": async (request) => ({
    text: await request.text(),
    bodyUsed: request.bodyUsed,
    clonedFirst: request.clone() instanceof Request,
  }),

  "/request/body-used-incoming": async (request) => {
    const out = { initialBodyUsed: request.bodyUsed, bodyNull: request.body === null };
    out.cloneBefore = settle(() => request.clone() instanceof Request);
    out.text = await request.text();
    out.afterBodyUsed = request.bodyUsed;
    out.cloneAfter = settle(() => request.clone() instanceof Request);
    out.textAgain = await request.text().then((value) => ({ ok: value }), (e) => errInfo(e));
    return out;
  },

  "/raw/mixed-headers": () =>
    new Response("x", { headers: { "content-type": "Text/Plain; Charset=UTF-8", "x-weird": "MiXeD  Value" } }),

  "/body/blob-type-explicit": async () => {
    const a = await new Response("x", { headers: { "content-type": "text/plain;charset=UTF-8" } }).blob();
    const b = await new Response("x", { headers: { "content-type": "application/json" } }).blob();
    const c = await new Response("x", { headers: { "content-type": "text/plain; charset=utf-8; boundary=abc" } }).blob();
    return { a: a.type, b: b.type, c: c.type };
  },

  "/internals/own-keys": async () => {
    const response = new Response("x");
    const request = new Request("https://e.com/");
    const headers = new Headers({ a: "1" });
    const signal = new AbortController().signal;
    const form = new FormData();
    return {
      response: Object.keys(response),
      responseStringifyKeys: Object.keys(JSON.parse(JSON.stringify(response))),
      request: Object.keys(request),
      headers: Object.keys(headers),
      signal: Object.keys(signal),
      form: Object.keys(form),
      responseOwnNames: Object.getOwnPropertyNames(response).filter((name) => name !== "constructor"),
    };
  },

  "/issue/request-init-validation": () => {
    const out = {};
    const run = (label, fn) => {
      try { out[label] = { ok: fn() }; }
      catch (error) { out[label] = { name: error.name, message: error.message }; }
    };
    run("signal", () => new Request("https://diff.test/", { signal: {} }).signal.aborted);
    run("integrity", () => new Request("https://diff.test/", { integrity: "sha256-x" }).integrity);
    run("integrityEmpty", () => new Request("https://diff.test/", { integrity: "" }).integrity);
    return out;
  },

  "/issue/request-url-validation": () => {
    const out = {};
    for (const input of ["/x", "not a url", "example.com/x"]) {
      try { out[input] = { url: new Request(input).url }; }
      catch (error) { out[input] = { name: error.name, message: error.message }; }
    }
    return out;
  },

  "/issue/file-last-modified": () => {
    const out = {};
    for (const lastModified of [Infinity, NaN, -1, 0, 1795441252227]) {
      try { out[String(lastModified)] = { lastModified: new File([], "a", { lastModified }).lastModified }; }
      catch (error) { out[String(lastModified)] = { name: error.name, message: error.message }; }
    }
    return out;
  },

  "/issue/status-matrix": () => {
    const out = {};
    for (const status of [0, 99, 101, 199, 200, 201.5, 299, 600, "abc"]) {
      try { out[String(status)] = { status: new Response(null, { status }).status }; }
      catch (error) { out[String(status)] = { name: error.name, message: error.message }; }
    }
    return out;
  },

  "/issue/null-body-status": () => {
    const out = {};
    for (const [label, body, status] of [
      ["204-string", "x", 204], ["205-string", "x", 205], ["304-string", "x", 304],
      ["304-stream", new ReadableStream(), 304], ["204-null", null, 204], ["304-null", null, 304],
    ]) {
      try { out[label] = { status: new Response(body, { status }).status }; }
      catch (error) { out[label] = { name: error.name, message: error.message }; }
    }
    return out;
  },

  "/issue/status-text": () => {
    const out = {};
    for (const statusText of ["a\nb", "a\rb", "h\u00e9llo", "Made It"]) {
      try { out[JSON.stringify(statusText)] = { statusText: new Response(null, { status: 200, statusText }).statusText }; }
      catch (error) { out[JSON.stringify(statusText)] = { name: error.name, message: error.message }; }
    }
    return out;
  },

  "/issue/incoming-redirect": (request) => ({
    redirect: request.redirect,
    copy: new Request("https://diff.test/", request).redirect,
  }),

  "/issue/incoming-headers-mutation": (request) => {
    const out = {};
    const run = (label, fn) => {
      try { fn(); out[label] = "no-throw"; }
      catch (error) { out[label] = { name: error.name, message: error.message }; }
    };
    run("set", () => request.headers.set("x-added", "1"));
    run("append", () => request.headers.append("x-added", "1"));
    run("delete", () => request.headers.delete("x-added"));
    out.after = request.headers.get("x-added");
    return out;
  },

  "/issue/get-with-body": async () => {
    const out = {};
    for (const method of ["GET", "HEAD"]) {
      try {
        const request = new Request("https://diff.test/", { method, body: "x" });
        out[method] = { method: request.method, text: await request.text(), bodyIsNull: request.body === null };
      } catch (error) {
        out[method] = { name: error.name, message: error.message };
      }
    }
    return out;
  },

  "/issue/incoming-body": async (request) => {
    const out = {
      bodyIsNull: request.body === null,
      bodyTag: request.body === null ? null : tag(request.body),
      bodyUsedBefore: request.bodyUsed,
    };
    out.text = await request.text();
    out.bodyUsedAfter = request.bodyUsed;
    out.textAgain = await request.text().then((value) => ({ value }), (e) => ({ name: e.name, message: e.message }));
    return out;
  },

  "/issue/request-defaults-fields": () => {
    const request = new Request("https://diff.test/");
    return {
      integrity: request.integrity,
      integrityType: typeof request.integrity,
      keepalive: request.keepalive,
      keepaliveType: typeof request.keepalive,
    };
  },

  "/issue/method-matrix": () => {
    const out = {};
    for (const method of ["trace", "TRACE", "connect", "track", "CONNECT", "TRACK"]) {
      try { out[method] = { ok: new Request("https://diff.test/", { method }).method }; }
      catch (error) { out[method] = { name: error.name, message: error.message }; }
    }
    return out;
  },

  "/issue/blob-body-content-type": () => {
    const typed = new Response(new Blob(["x"], { type: "image/png" }));
    const plain = new Response(new Blob(["x"]));
    const file = new Response(new File(["x"], "a.txt", { type: "text/csv" }));
    const arrayBuffer = new Response(new Blob(["x"], { type: "image/png" }).stream());
    return {
      typed: [...typed.headers],
      plain: [...plain.headers],
      file: [...file.headers],
      streamOfTyped: [...arrayBuffer.headers],
    };
  },

  "/issue/header-latin1": () => {
    const attempt = (label, fn) => {
      try { return { label, ok: fn() }; }
      catch (error) { return { label, name: error.name, message: error.message }; }
    };
    return [
      attempt("checkmark value", () => { const h = new Headers(); h.append("a", "\u2713"); return h.get("a"); }),
      attempt("emoji value", () => { const h = new Headers(); h.append("a", "\u{1f600}"); return h.get("a"); }),
      attempt("checkmark name", () => { const h = new Headers(); h.append("\u2713", "v"); return [...h]; }),
      attempt("emoji in response", () => [...new Response("x", { headers: { a: "\u{1f600}" } }).headers]),
      attempt("latin1 boundary", () => { const h = new Headers(); h.append("a", "\u00ff\u0100"); return h.get("a"); }),
    ];
  },

  // A zero-length buffered body on a null-body status: workerd accepts it and
  // then reports no body at all (`body === null`) and infers no content-type.
  // The hop through a Durable Object proves the caller sees the same shape,
  // because the object's Response travels through the service boundary.
  "/issue/null-body-zero-length": async (request, url, env) => {
    const build = async (body, init = {}) => {
      try {
        const response = new Response(body, { status: 204, ...init });
        return {
          status: response.status,
          bodyIsNull: response.body === null,
          headers: [...response.headers],
          text: await response.text(),
          bodyUsed: response.bodyUsed,
        };
      } catch (error) {
        return { threw: error.name, message: error.message };
      }
    };
    const out = {
      emptyString: await build(""),
      emptyBytes: await build(new Uint8Array(0)),
      emptyBlob: await build(new Blob([])),
      emptyTypedBlob: await build(new Blob([], { type: "text/plain" })),
      emptySearchParams: await build(new URLSearchParams("")),
      explicitType: await build("", { headers: { "content-type": "application/custom" } }),
      emptyString304: await build("", { status: 304 }),
      nonEmpty: await build("x"),
    };
    const stub = env.EMPTY_BODY.get(env.EMPTY_BODY.idFromName("only"));
    const hop = await stub.fetch("https://do.test/empty");
    out.hop = {
      status: hop.status,
      bodyIsNull: hop.body === null,
      headers: [...hop.headers],
      text: await hop.text(),
    };
    return out;
  },
  // #320: outbound streaming uploads. The helper's sink waits 2 s before it
  // reads a 32 MiB body whose production the sink observes through the
  // helper's shared source flag, so the transcript records streaming as
  // booleans (plus exact totals): a runtime that streams shows the first
  // byte arriving before the source finishes, a buffering one the reverse.
  "/fetch/upload-modes": async (_request, _url, env) => {
    const base = env.HELPER;
    const size = 32 * 1024 * 1024;
    const pause = 2000;
    const summarize = (sink) => ({
      status: 200,
      received: sink.received,
      streamed: sink.receivedBeforeSourceDone > 0,
      sourceDoneAtFirstRead: sink.sourceDoneAtFirstRead,
      contentLength: sink.contentLength,
      transferEncoding: sink.transferEncoding,
    });
    const concat = (parts) => {
      let index = 0;
      let reader = null;
      return new ReadableStream({
        async pull(controller) {
          while (index < parts.length) {
            const part = parts[index];
            if (part instanceof Uint8Array) {
              index++;
              controller.enqueue(part);
              return;
            }
            reader ??= part.getReader();
            const { done, value } = await reader.read();
            if (!done) return controller.enqueue(value);
            reader = null;
            index++;
          }
          controller.close();
        },
      });
    };
    const encoder = new TextEncoder();
    const out = {};
    // The control: the source is drained into memory before the send starts.
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}`);
      const body = new Uint8Array(await source.arrayBuffer());
      const sink = await fetch(`${base}/upload-sink?pause=${pause}`, {
        method: "POST",
        headers: { "content-type": "application/octet-stream" },
        body,
      });
      out.bytes = summarize(await sink.json());
    }
    // A fetch response body uploads as the next fetch's body, with the
    // length its response advertised.
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}`);
      const sink = await fetch(`${base}/upload-sink?pause=${pause}`, {
        method: "POST",
        headers: { "content-type": "application/octet-stream" },
        body: source.body,
      });
      out.passthrough = summarize(await sink.json());
    }
    // A JavaScript stream with multipart framing uploads through a
    // FixedLengthStream, with that length on the wire.
    {
      const boundary = "----probeBoundary";
      const head = encoder.encode(
        `--${boundary}\r\nContent-Disposition: form-data; name="file"; filename="video.mov"\r\n` +
        `Content-Type: video/quicktime\r\n\r\n`,
      );
      const tail = encoder.encode(`\r\n--${boundary}--\r\n`);
      const fixed = new FixedLengthStream(head.byteLength + size + tail.byteLength);
      const source = await fetch(`${base}/upload-source?bytes=${size}`);
      const piping = concat([head, source.body, tail]).pipeTo(fixed.writable);
      const sink = await fetch(`${base}/upload-sink?pause=${pause}`, {
        method: "POST",
        headers: { "content-type": `multipart/form-data; boundary=${boundary}` },
        body: fixed.readable,
      });
      const seen = summarize(await sink.json());
      await piping;
      out.multipart = { ...seen, framed: head.byteLength + size + tail.byteLength };
    }
    return out;
  },
  // #320: how each body shape frames its upload. An explicit worker
  // content-length is ignored on a stream body; only the stream's own
  // advertised length (FixedLengthStream, the expectedLength source
  // extension) travels as Content-Length.
  "/fetch/upload-framing": async (_request, _url, env) => {
    const base = env.HELPER;
    const encoder = new TextEncoder();
    const send = (body, init = {}) => fetch(`${base}/echo`, {
      method: "POST", body, duplex: "half", ...init,
    }).then(async (r) => ({ status: r.status, echo: await r.json() }));
    // The runner's echo reports every wire header, including the runtimes'
    // differing defaults, so keep only the framing and the byte count.
    const shape = (sent) => ({
      status: sent.status,
      contentLength: sent.echo.headers["content-length"] ?? null,
      transferEncoding: sent.echo.headers["transfer-encoding"] ?? null,
      bodyBytes: sent.echo.bodyBytes,
    });
    const sendShape = (body, init = {}) => send(body, init).then(shape);
    const streamOf = (bytes) => new ReadableStream({
      start(c) { c.enqueue(encoder.encode(bytes)); c.close(); },
    });
    const out = {};
    {
      const fixed = new FixedLengthStream(3);
      const writer = fixed.writable.getWriter();
      const writing = (async () => {
        await writer.write(encoder.encode("abc"));
        await writer.close();
      })();
      out.fixed = await sendShape(fixed.readable);
      await writing;
    }
    out.plain = await sendShape(streamOf("abc"));
    out.explicitLength = await sendShape(streamOf("abc"), { headers: { "content-length": "3" } });
    out.customLength = await sendShape(new ReadableStream({
      start(c) { c.enqueue(encoder.encode("abc")); c.close(); },
      expectedLength: 3,
    }));
    {
      const ident = new IdentityTransformStream();
      const writer = ident.writable.getWriter();
      const writing = (async () => {
        await writer.write(encoder.encode("abc"));
        await writer.close();
      })();
      out.identity = await sendShape(ident.readable);
      await writing;
    }
    return out;
  },
  // #320: a source error truncates the upload instead of rejecting the
  // fetch: the server answers what arrived. An invalid chunk errors the
  // stream the same way, before a byte leaves.
  "/fetch/upload-errors": async (_request, _url, env) => {
    const base = env.HELPER;
    const send = (body) => fetch(`${base}/echo`, {
      method: "POST", body, duplex: "half",
    }).then(async (r) => {
      const echo = await r.json();
      return {
        status: r.status,
        contentLength: echo.headers["content-length"] ?? null,
        transferEncoding: echo.headers["transfer-encoding"] ?? null,
        bodyBytes: echo.bodyBytes,
      };
    });
    let n = 0;
    const failing = new ReadableStream({
      pull(c) {
        n++;
        if (n === 3) throw new TypeError("boom-mid-stream");
        c.enqueue(new Uint8Array(100));
        if (n > 5) c.close();
      },
    });
    const invalid = new ReadableStream({
      start(c) { c.enqueue(42); c.close(); },
    });
    return {
      midError: await send(failing),
      invalidChunk: await send(invalid),
    };
  },
  // #320: aborting mid-upload rejects with the abort reason and cancels the
  // producer. The sink pauses so the upload is still in flight; the flag is
  // polled, so the transcript never depends on cancellation timing.
  "/fetch/upload-abort": async (_request, _url, env) => {
    const base = env.HELPER;
    let producerCancelled = false;
    const reason = await (async () => {
      const controller = new AbortController();
      const infinite = new ReadableStream({
        start() {},
        pull(c) { c.enqueue(new Uint8Array(65536)); },
        cancel() { producerCancelled = true; },
      });
      const upload = fetch(`${base}/upload-sink?pause=5000`, {
        method: "POST",
        body: infinite,
        duplex: "half",
        signal: controller.signal,
      });
      await new Promise((resolve) => setTimeout(resolve, 500));
      controller.abort(new Error("stop-it"));
      try {
        await upload;
        return null;
      } catch (error) {
        return { name: error?.name ?? null, message: String(error?.message ?? error) };
      }
    })();
    const deadline = Date.now() + 5000;
    while (!producerCancelled && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    return { reason, producerCancelled };
  },
  // #320: the buffer-independent streaming proof. The helper emits 4 MiB
  // over ~3 s while the sink reads immediately: a runtime that streams shows
  // the first byte arriving long before the source ends on any machine,
  // whatever its socket buffers hold.
  "/fetch/upload-drip": async (_request, _url, env) => {
    const base = env.HELPER;
    const size = 4 * 1024 * 1024;
    const summarize = (sink) => ({
      status: 200,
      received: sink.received,
      streamed: sink.receivedBeforeSourceDone > 0,
      sourceDoneAtFirstRead: sink.sourceDoneAtFirstRead,
      contentLength: sink.contentLength,
      transferEncoding: sink.transferEncoding,
    });
    const out = {};
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}&chunkMs=50`);
      const sink = await fetch(`${base}/upload-sink?pause=0`, {
        method: "POST",
        headers: { "content-type": "application/octet-stream" },
        body: source.body,
      });
      out.passthrough = summarize(await sink.json());
    }
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}&chunkMs=50`);
      const body = new Uint8Array(await source.arrayBuffer());
      const sink = await fetch(`${base}/upload-sink?pause=0`, {
        method: "POST",
        headers: { "content-type": "application/octet-stream" },
        body,
      });
      out.bytes = summarize(await sink.json());
    }
    return out;
  },
  // #320: uploads to a Durable Object stub. The object observes the upload
  // the way the helper sink does for plain fetches: what framing it sees,
  // how many bytes arrive, and whether the source response was already
  // done when its handler started (checked through the helper's shared
  // flag, so streaming is a boolean, not wall time).
  "/fetch/do-upload-modes": async (_request, _url, env) => {
    const base = env.HELPER;
    const size = 32 * 1024 * 1024;
    const stateParam = encodeURIComponent(`${base}/upload-state`);
    const observe = (stubId, body, init = {}) =>
      env.EMPTY_BODY.get(env.EMPTY_BODY.idFromName(stubId))
        .fetch(`https://do.test/observe?state=${stateParam}`, {
          method: "POST",
          headers: { "content-type": "application/octet-stream" },
          body,
          ...init,
        })
        .then((r) => r.json());
    const out = {};
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}`);
      out.passthrough = await observe("do-modes", source.body, { duplex: "half" });
    }
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}&chunkMs=50`);
      const reader = source.body.getReader();
      const pumped = new ReadableStream({
        async pull(controller) {
          const { done, value } = await reader.read();
          if (done) controller.close();
          else controller.enqueue(value);
        },
      });
      out.jsStream = await observe("do-modes", pumped, { duplex: "half" });
    }
    {
      const source = await fetch(`${base}/upload-source?bytes=${size}`);
      out.buffered = await observe("do-modes", new Uint8Array(await source.arrayBuffer()));
    }
    return out;
  },
  // #320: actual-vs-advertised length mismatches that both runtimes answer
  // deterministically. A short FixedLengthStream closes cleanly while its
  // readable errors with the unfulfilled length; sending it rejects the
  // fetch on both (only the error class is compared -- the messages name
  // different failures). A stream that yields past its advertised length
  // is truncated to it on the wire by both. Shapes where workerd never
  // answers (the over-write flow, a lying origin, an aborted stub upload)
  // stay out of the gate: the reference hangs, so a case could never
  // agree; cello-only conformance legs pin cello's behavior instead.
  "/fetch/upload-length-mismatch": async (_request, _url, env) => {
    const base = env.HELPER;
    const encoder = new TextEncoder();
    const out = {};
    const sendEcho = (body) => fetch(`${base}/echo`, {
      method: "POST", body, duplex: "half",
    }).then(async (r) => {
      const echo = await r.json();
      return { status: r.status, contentLength: echo.headers["content-length"] ?? null, bodyBytes: echo.bodyBytes, truncated: echo.truncated ?? false };
    }).catch((error) => ({ threw: error?.name ?? null }));
    {
      // The close resolves while the readable errors with the unfulfilled
      // length; a reader drains concurrently, since a write parks without
      // one and would deadlock the probe rather than exercise the runtime.
      const fixed = new FixedLengthStream(100);
      const reader = fixed.readable.getReader();
      const drain = (async () => {
        let received = 0;
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) return { received, ended: true };
            received += value.byteLength;
          }
        } catch (error) {
          return { received, readError: error?.name ?? String(error) };
        }
      })();
      const writer = fixed.writable.getWriter();
      await writer.write(encoder.encode("short"));
      let close = "closed";
      try {
        await writer.close();
      } catch (error) {
        close = { name: error?.name ?? null, message: String(error?.message ?? error) };
      }
      out.fixedShortClose = { close, drain: await drain };
    }
    {
      // The send starts first so the write and the close have a reader.
      const fixed = new FixedLengthStream(100);
      const sending = sendEcho(fixed.readable);
      const writer = fixed.writable.getWriter();
      await writer.write(encoder.encode("short"));
      let close = "closed";
      try {
        await writer.close();
      } catch (error) {
        close = { name: error?.name ?? null, message: String(error?.message ?? error) };
      }
      out.fixedShort = { close, send: await sending };
    }
    {
      const stream = new ReadableStream({
        start(c) {
          c.enqueue(encoder.encode("abcde"));
          c.close();
        },
        expectedLength: 3,
      });
      out.expectedOver = await sendEcho(stream);
    }
    return out;
  },

};

export class NullBodyObject extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname !== "/observe") return new Response("", { status: 204 });
    const seen = {
      received: 0,
      ended: false,
      readError: null,
      sourceDoneAtEntry: null,
      contentLength: null,
      transferEncoding: null,
    };
    const headers = {};
    for (const [name, value] of request.headers) headers[name.toLowerCase()] = value;
    seen.contentLength = headers["content-length"] ?? null;
    seen.transferEncoding = headers["transfer-encoding"] ?? null;
    const stateUrl = url.searchParams.get("state");
    try {
      seen.sourceDoneAtEntry = stateUrl ? (await (await fetch(stateUrl)).json()).sourceDone : null;
    } catch {
      seen.sourceDoneAtEntry = "state-unreachable";
    }
    try {
      const reader = request.body.getReader();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        seen.received += value.byteLength;
      }
      seen.ended = true;
    } catch (error) {
      seen.readError = error?.name ?? String(error);
    }
    return report(seen);
  }
}


export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const route = routes[url.pathname];
    if (!route) return report({ unknownPath: url.pathname });
    try {
      const result = await route(request, url, env);
      return result instanceof Response ? result : report(result);
    } catch (error) {
      return report({ uncaught: errInfo(error) });
    }
  },
};
