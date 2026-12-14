// #383: redirect mode validation and redirect: "error" semantics.
const errInfo = (error) => ({
  name: error?.name ?? null,
  message: error?.message ?? null,
  tag: error && typeof error === "object" ? Object.prototype.toString.call(error) : null,
  typeof: typeof error,
});
const settle = (fn) => {
  try {
    return { ok: fn() };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};
const settleAsync = async (fn) => {
  try {
    return { ok: await fn() };
  } catch (error) {
    return { threw: errInfo(error) };
  }
};
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const attempt = async (target, init) => await settleAsync(async () => {
      const response = await fetch(target, init);
      return {
        status: response.status,
        redirected: response.redirected,
        location: response.headers.get("location"),
        body: await response.text(),
      };
    });
    if (url.pathname === "/construct") {
      return Response.json({
        error: settle(() => new Request("https://e.com/", { redirect: "error" }).redirect),
        upperError: settle(() => new Request("https://e.com/", { redirect: "ERROR" }).redirect),
        follow: settle(() => new Request("https://e.com/", { redirect: "FOLLOW" }).redirect),
        manual: settle(() => new Request("https://e.com/", { redirect: "MANUAL" }).redirect),
        bogus: settle(() => new Request("https://e.com/", { redirect: "bogus" }).redirect),
      });
    }
    if (url.pathname === "/fetch") {
      return Response.json({
        errorWithLocation: await attempt(`${env.HELPER}/redirect?code=302&to=/target`, { redirect: "error" }),
        errorWithoutLocation: await attempt(`${env.HELPER}/redirect-bare?code=302`, { redirect: "error" }),
        errorNotModified: await attempt(`${env.HELPER}/not-modified`, { redirect: "error" }),
        manual: await attempt(`${env.HELPER}/redirect?code=302&to=/target`, { redirect: "manual" }),
        follow: await attempt(`${env.HELPER}/redirect?code=302&to=/target`),
      });
    }
    return new Response("not found", { status: 404 });
  },
};
