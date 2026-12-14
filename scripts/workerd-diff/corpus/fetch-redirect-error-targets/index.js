// #383: redirect: "error" through DO-stub fetch, Worker Loader entrypoint
// fetch, and a loaded worker's globalOutbound fetch.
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
        location: response.headers.get("location"),
        seen: response.headers.get("x-seen-redirect"),
        body: await response.text(),
      },
    };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};
const target = (request) => {
  const path = new URL(request.url).pathname;
  const headers = { "x-seen-redirect": request.redirect };
  if (path === "/redirect") {
    return new Response(null, { status: 302, headers: { ...headers, location: "/target" } });
  }
  if (path === "/redirect-bare") {
    return new Response(null, { status: 302, headers });
  }
  if (path === "/not-modified") {
    return new Response(null, { status: 304, headers: { ...headers, etag: "\"v1\"" } });
  }
  return new Response("target", { headers });
};

export class Target extends DurableObject {
  async fetch(request) {
    return target(request);
  }
}

export class FacetChild extends DurableObject {
  async fetch(request) {
    return target(request);
  }
}

export class FacetParent extends DurableObject {
  async fetch(request) {
    const facet = this.ctx.facets.get("child", () => ({
      class: this.ctx.exports.FacetChild,
    }));
    return Response.json({
      withLocation: await attempt(() => facet.fetch("https://facet.test/redirect", { redirect: "error" })),
      withoutLocation: await attempt(() => facet.fetch("https://facet.test/redirect-bare", { redirect: "error" })),
      notModified: await attempt(() => facet.fetch("https://facet.test/not-modified", { redirect: "error" })),
      manual: await attempt(() => facet.fetch("https://facet.test/redirect", { redirect: "manual" })),
    });
  }
}

const ENTRY_CHILD = `
export default { fetch(request) {
  const path = new URL(request.url).pathname;
  const headers = { "x-seen-redirect": request.redirect };
  if (path === "/redirect") return new Response(null, { status: 302, headers: { ...headers, location: "/target" } });
  if (path === "/redirect-bare") return new Response(null, { status: 302, headers });
  if (path === "/not-modified") return new Response(null, { status: 304, headers: { ...headers, etag: "\\"v1\\"" } });
  return new Response("child", { headers });
} };`;

const GLOBAL_CHILD = `
const attempt = async (url, init) => {
  try {
    const response = await fetch(url, init);
    return { ok: { status: response.status, redirected: response.redirected,
      location: response.headers.get("location"),
      seen: response.headers.get("x-seen-redirect"), body: await response.text() } };
  } catch (error) {
    return { threw: { name: error?.name ?? null, message: error?.message ?? null,
      tag: error && typeof error === "object" ? Object.prototype.toString.call(error) : null,
      typeof: typeof error } };
  }
};
export default { async fetch() {
  return Response.json({
    withLocation: await attempt("https://target.test/redirect", { redirect: "error" }),
    withoutLocation: await attempt("https://target.test/redirect-bare", { redirect: "error" }),
    notModified: await attempt("https://target.test/not-modified", { redirect: "error" }),
    manual: await attempt("https://target.test/redirect", { redirect: "manual" }),
  });
} };`;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/redirect" || path === "/redirect-bare" || path === "/not-modified") {
      return target(request);
    }
    if (path === "/stub") {
      const stub = env.OBJECT.get(env.OBJECT.idFromName("target"));
      return Response.json({
        withLocation: await attempt(() => stub.fetch("https://do.test/redirect", { redirect: "error" })),
        withoutLocation: await attempt(() => stub.fetch("https://do.test/redirect-bare", { redirect: "error" })),
        notModified: await attempt(() => stub.fetch("https://do.test/not-modified", { redirect: "error" })),
        manual: await attempt(() => stub.fetch("https://do.test/redirect", { redirect: "manual" })),
      });
    }
    if (path === "/loader-entry") {
      const entrypoint = env.LOADER.get("entry", () => ({
        compatibilityDate: "2026-11-01",
        compatibilityFlags: ["fetch_redirect_error"],
        mainModule: "child.js",
        modules: { "child.js": ENTRY_CHILD },
      })).getEntrypoint();
      return Response.json({
        withLocation: await attempt(() => entrypoint.fetch("https://entry.test/redirect", { redirect: "error" })),
        withoutLocation: await attempt(() => entrypoint.fetch("https://entry.test/redirect-bare", { redirect: "error" })),
        notModified: await attempt(() => entrypoint.fetch("https://entry.test/not-modified", { redirect: "error" })),
        manual: await attempt(() => entrypoint.fetch("https://entry.test/redirect", { redirect: "manual" })),
      });
    }
    if (path === "/facet") {
      const parent = env.FACET_PARENT.get(env.FACET_PARENT.idFromName("parent"));
      return parent.fetch("https://parent.test/facet");
    }
    if (path === "/service") {
      return Response.json({
        withLocation: await attempt(() => env.OUTBOUND.fetch("https://svc.test/redirect", { redirect: "error" })),
        withoutLocation: await attempt(() => env.OUTBOUND.fetch("https://svc.test/redirect-bare", { redirect: "error" })),
        notModified: await attempt(() => env.OUTBOUND.fetch("https://svc.test/not-modified", { redirect: "error" })),
        manual: await attempt(() => env.OUTBOUND.fetch("https://svc.test/redirect", { redirect: "manual" })),
      });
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
    return new Response("not found", { status: 404 });
  },
};
