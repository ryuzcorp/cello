// #398: redirect: "follow" through a Durable Object stub, a loaded worker's
// brokered globalOutbound fetch, direct global fetch, and service bindings.
import { DurableObject } from "cloudflare:workers";

const errInfo = (error) => ({
  name: error?.name ?? null,
  message: error?.message ?? null,
  tag: error && typeof error === "object" ? Object.prototype.toString.call(error) : null,
  typeof: typeof error,
});
const attempt = async (fn) => {
  try {
    const response = await fn();
    return {
      ok: {
        status: response.status,
        redirected: response.redirected,
        url: response.url,
        location: response.headers.get("location"),
        body: await response.text(),
      },
    };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};
const INVALID_LOCATIONS = [
  "data:text/plain,x",
  "blob:https://e.test/123",
  "javascript:alert(1)",
  "about:blank",
  "http://",
  "http://[::1",
];
const streamBody = () =>
  new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode("streamed"));
      controller.close();
    },
  });
const target = async (request) => {
  const url = new URL(request.url);
  const path = url.pathname;
  const headers = { "x-seen-redirect": request.redirect };
  if (path === "/redirect") {
    return new Response(null, {
      status: Number(url.searchParams.get("code") || 302),
      headers: { ...headers, location: url.searchParams.get("to") || "/target" },
    });
  }
  if (path === "/redirect-bare") {
    return new Response(null, { status: 302, headers });
  }
  if (path === "/location") {
    return new Response(null, {
      status: 302,
      headers: { ...headers, location: url.searchParams.get("loc") ?? "" },
    });
  }
  if (path === "/loop") {
    const remaining = Number(url.searchParams.get("n") || 0);
    if (remaining > 0) {
      return new Response(null, {
        status: 302,
        headers: { ...headers, location: `/loop?n=${remaining - 1}` },
      });
    }
    return Response.json({ done: true, url: request.url, redirect: request.redirect });
  }
  if (path === "/loop-invalid") {
    const remaining = Number(url.searchParams.get("n") || 0);
    if (remaining > 0) {
      return new Response(null, {
        status: 302,
        headers: { ...headers, location: `/loop-invalid?n=${remaining - 1}` },
      });
    }
    return new Response(null, {
      status: 302,
      headers: { ...headers, location: "data:text/plain,x" },
    });
  }
  if (path === "/cross") {
    return new Response(null, {
      status: 302,
      headers: { ...headers, location: "https://other.test/target" },
    });
  }
  if (path === "/cf") {
    return Response.json({ cf: request.cf, url: request.url });
  }
  if (path === "/wrapper-target") {
    return Response.json({
      authorization: request.headers.get("authorization"),
      cookie: request.headers.get("cookie"),
      "x-custom": request.headers.get("x-custom"),
      url: new URL(request.url).pathname,
      method: request.method,
    });
  }
  const body = ["GET", "HEAD"].includes(request.method) ? null : await request.text();
  const selected = {};
  for (const name of ["authorization", "cookie", "proxy-authorization", "content-type", "x-custom"]) {
    selected[name] = request.headers.get(name);
  }
  return Response.json({
    method: request.method,
    body,
    url: request.url,
    redirect: request.redirect,
    headers: selected,
  });
};

export class Target extends DurableObject {
  async fetch(request) {
    return target(request);
  }
}

const POST_HEADERS = {
  "content-type": "text/plain",
  authorization: "Bearer secret",
  cookie: "c=1",
  "proxy-authorization": "Basic x",
  "x-custom": "keep",
};
const followCases = async (base, fetcher) => {
  const invalidLocations = {};
  for (const loc of INVALID_LOCATIONS) {
    invalidLocations[loc] = await attempt(
      () => fetcher(`${base}/location?loc=${encodeURIComponent(loc)}`),
    );
  }
  return {
    withLocation: await attempt(() => fetcher(`${base}/redirect`)),
    withoutLocation: await attempt(() => fetcher(`${base}/redirect-bare`)),
    post307: await attempt(() => fetcher(`${base}/redirect?code=307`, {
      method: "POST", body: "payload", headers: POST_HEADERS,
    })),
    post303: await attempt(() => fetcher(`${base}/redirect?code=303`, {
      method: "POST", body: "payload", headers: POST_HEADERS,
    })),
    loop20: await attempt(() => fetcher(`${base}/loop?n=20`)),
    loop21: await attempt(() => fetcher(`${base}/loop?n=21`)),
    loopInvalid: await attempt(() => fetcher(`${base}/loop-invalid?n=20`)),
    invalidLocations,
    stream301Post: await attempt(() => fetcher(`${base}/redirect?code=301&to=/target`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream302Post: await attempt(() => fetcher(`${base}/redirect?code=302&to=/target`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream303Post: await attempt(() => fetcher(`${base}/redirect?code=303&to=/target`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream307Post: await attempt(() => fetcher(`${base}/redirect?code=307&to=/target`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream302Put: await attempt(() => fetcher(`${base}/redirect?code=302&to=/target`, {
      method: "PUT", body: streamBody(), headers: POST_HEADERS,
    })),
    cross: await attempt(() => fetcher(`${base}/cross`, {
      method: "POST", body: "payload", headers: POST_HEADERS,
    })),
  };
};

const GLOBAL_CHILD = `
const errInfo = (error) => ({
  name: error?.name ?? null,
  message: error?.message ?? null,
  tag: error && typeof error === "object" ? Object.prototype.toString.call(error) : null,
  typeof: typeof error,
});
const attempt = async (fn) => {
  try {
    const response = await fn();
    return {
      ok: {
        status: response.status,
        redirected: response.redirected,
        url: response.url,
        location: response.headers.get("location"),
        body: await response.text(),
      },
    };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};
const INVALID_LOCATIONS = [
  "data:text/plain,x",
  "blob:https://e.test/123",
  "javascript:alert(1)",
  "about:blank",
  "http://",
  "http://[::1",
];
const streamBody = () =>
  new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode("streamed"));
      controller.close();
    },
  });
const POST_HEADERS = {
  "content-type": "text/plain",
  authorization: "Bearer secret",
  cookie: "c=1",
  "proxy-authorization": "Basic x",
  "x-custom": "keep",
};
const followCases = async (base) => {
  const fetcher = (url, init) => fetch(url, init);
  const invalidLocations = {};
  for (const loc of INVALID_LOCATIONS) {
    invalidLocations[loc] = await attempt(
      () => fetcher(\`\${base}/location?loc=\${encodeURIComponent(loc)}\`),
    );
  }
  return {
    withLocation: await attempt(() => fetcher(\`\${base}/redirect\`)),
    withoutLocation: await attempt(() => fetcher(\`\${base}/redirect-bare\`)),
    post307: await attempt(() => fetcher(\`\${base}/redirect?code=307\`, {
      method: "POST", body: "payload", headers: POST_HEADERS,
    })),
    post303: await attempt(() => fetcher(\`\${base}/redirect?code=303\`, {
      method: "POST", body: "payload", headers: POST_HEADERS,
    })),
    loop20: await attempt(() => fetcher(\`\${base}/loop?n=20\`)),
    loop21: await attempt(() => fetcher(\`\${base}/loop?n=21\`)),
    loopInvalid: await attempt(() => fetcher(\`\${base}/loop-invalid?n=20\`)),
    invalidLocations,
    stream301Post: await attempt(() => fetcher(\`\${base}/redirect?code=301&to=/target\`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream302Post: await attempt(() => fetcher(\`\${base}/redirect?code=302&to=/target\`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream303Post: await attempt(() => fetcher(\`\${base}/redirect?code=303&to=/target\`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream307Post: await attempt(() => fetcher(\`\${base}/redirect?code=307&to=/target\`, {
      method: "POST", body: streamBody(), headers: POST_HEADERS,
    })),
    stream302Put: await attempt(() => fetcher(\`\${base}/redirect?code=302&to=/target\`, {
      method: "PUT", body: streamBody(), headers: POST_HEADERS,
    })),
    cross: await attempt(() => fetcher(\`\${base}/cross\`, {
      method: "POST", body: "payload", headers: POST_HEADERS,
    })),
  };
};
export default {
  async fetch() {
    return Response.json(await followCases("https://target.test"));
  },
};`;

const GLOBAL_WRAPPER_CHILD = `
const realFetch = globalThis.fetch;
let calls = 0;
globalThis.fetch = async (input, init) => {
  calls += 1;
  const headers = new Headers(init?.headers ?? undefined);
  headers.set("authorization", "Bearer injected");
  headers.set("x-custom", "wrapper");
  return realFetch(input, { ...init, headers });
};
export default {
  async fetch() {
    const response = await fetch("https://target.test/cross");
    return Response.json({
      calls,
      status: response.status,
      redirected: response.redirected,
      url: response.url,
      body: await response.text(),
    });
  },
};`;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/stub") {
      const stub = env.OBJECT.get(env.OBJECT.idFromName("target"));
      return Response.json(await followCases("https://do.test", (input, init) => stub.fetch(input, init)));
    }
    if (path === "/loader-global") {
      const child = env.LOADER.get("global", () => ({
        compatibilityDate: "2026-11-01",
        compatibilityFlags: ["fetch_redirect_error"],
        mainModule: "child.js",
        modules: { "child.js": GLOBAL_CHILD },
        globalOutbound: env.OUTBOUND,
      }));
      return child.getEntrypoint().fetch("https://global.test/run");
    }
    if (path === "/loader-global-wrapper") {
      const child = env.LOADER.get("global-wrapper", () => ({
        compatibilityDate: "2026-11-01",
        compatibilityFlags: ["fetch_redirect_error"],
        mainModule: "child.js",
        modules: { "child.js": GLOBAL_WRAPPER_CHILD },
        globalOutbound: env.OUTBOUND,
      }));
      return child.getEntrypoint().fetch("https://global.test/run");
    }
    if (path === "/wrapper") {
      const realFetch = globalThis.fetch;
      let calls = 0;
      globalThis.fetch = async (input, init) => {
        calls += 1;
        const headers = new Headers(init?.headers ?? undefined);
        headers.set("authorization", "Bearer injected");
        headers.set("x-custom", "wrapper");
        return realFetch(input, { ...init, headers });
      };
      try {
        const origin = new URL(request.url).origin;
        const response = await fetch(
          `${env.HELPER}/redirect?to=${encodeURIComponent(`${origin}/wrapper-target`)}`,
        );
        return Response.json({
          calls,
          status: response.status,
          redirected: response.redirected,
          url: new URL(response.url).pathname,
          body: await response.text(),
        });
      } finally {
        globalThis.fetch = realFetch;
      }
    }
    if (path === "/direct-invalid") {
      const out = {};
      for (const loc of INVALID_LOCATIONS) {
        out[loc] = await attempt(
          () => fetch(`${env.HELPER}/redirect?to=${encodeURIComponent(loc)}`),
        );
      }
      return Response.json(out);
    }
    if (path === "/fetch-shape") {
      let constructable = true;
      try {
        new fetch();
      } catch {
        constructable = false;
      }
      const response = await fetch(`${env.HELPER}/target`, undefined, 1);
      return Response.json({
        length: fetch.length,
        name: fetch.name,
        constructable,
        body: await response.text(),
      });
    }
    if (path === "/service-stream") {
      const base = "https://svc.test";
      return Response.json({
        post301: await attempt(() => env.OUTBOUND.fetch(`${base}/redirect?code=301&to=/target`, {
          method: "POST", body: streamBody(), headers: POST_HEADERS,
        })),
        post302: await attempt(() => env.OUTBOUND.fetch(`${base}/redirect?code=302&to=/target`, {
          method: "POST", body: streamBody(), headers: POST_HEADERS,
        })),
        post303: await attempt(() => env.OUTBOUND.fetch(`${base}/redirect?code=303&to=/target`, {
          method: "POST", body: streamBody(), headers: POST_HEADERS,
        })),
        post307: await attempt(() => env.OUTBOUND.fetch(`${base}/redirect?code=307&to=/target`, {
          method: "POST", body: streamBody(), headers: POST_HEADERS,
        })),
        put302: await attempt(() => env.OUTBOUND.fetch(`${base}/redirect?code=302&to=/target`, {
          method: "PUT", body: streamBody(), headers: POST_HEADERS,
        })),
      });
    }
    if (path === "/service-cf") {
      return Response.json(await attempt(
        () => env.OUTBOUND.fetch("https://svc.test/redirect?to=/cf", { cf: { tag: "abc" } }),
      ));
    }
    return target(request);
  },
};
