// #393: malformed response heads and failed connections under
// fetch_invalid_response_type_error.
const errInfo = (error) => ({
  name: error?.name ?? null,
  message: error?.message ?? null,
  tag: error && typeof error === "object" ? Object.prototype.toString.call(error) : null,
  typeof: typeof error,
});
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
    if (url.pathname === "/malformed") {
      return Response.json({
        malformedHeader: await settleAsync(async () => (await fetch(`${env.HELPER}/malformed-header`)).status),
        malformedStatus: await settleAsync(async () => (await fetch(`${env.HELPER}/malformed-status`)).status),
        closed: await settleAsync(async () => (await fetch(`${env.HELPER}/close-immediately`)).status),
      });
    }
    if (url.pathname === "/connect") {
      return Response.json({
        unresolved: await settleAsync(async () => (await fetch("http://does-not-exist.invalid/")).status),
      });
    }
    return new Response("not found", { status: 404 });
  },
};
