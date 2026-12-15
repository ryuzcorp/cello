// #398: redirect: "follow" through a Durable Object stub and a loaded
// worker's brokered globalOutbound fetch.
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
  if (path === "/cross") {
    return new Response(null, {
      status: 302,
      headers: { ...headers, location: "https://other.test/target" },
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
const followCases = async (base, fetcher) => ({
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
  cross: await attempt(() => fetcher(`${base}/cross`, {
    method: "POST", body: "payload", headers: POST_HEADERS,
  })),
});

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
const POST_HEADERS = {
  "content-type": "text/plain",
  authorization: "Bearer secret",
  cookie: "c=1",
  "proxy-authorization": "Basic x",
  "x-custom": "keep",
};
const followCases = async (base) => {
  const fetcher = (url, init) => fetch(url, init);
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
    return target(request);
  },
};
