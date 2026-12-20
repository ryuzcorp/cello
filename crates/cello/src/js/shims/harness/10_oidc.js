// Copyright 2026 Ryuz Corp. Apache-2.0 license.
// OIDC token and federated credential bindings. Token minting returns a
// signed JWT for the calling Worker's identity; federated fetch sends the
// request with a host-held provider credential and returns the provider's
// response, never the credential itself.

__cello.__makeOidcTokenBinding = (bindingName) => ({
  async getToken() {
    return await __oidc_get_token(bindingName);
  },
});

const __federatedFetch = async (bindingName, input, init) => {
  // Whose section this call belongs to: a nested section that is still open
  // when the response arrives holds the response until it drains (#268).
  const hold = __captureNestedHold();
  const { req, take } = __fetchRequest(input, init);
  take();
  const signal = __requestState(req).signalForSubrequests;
  if (signal?.aborted) throw signal.reason;
  const { body, streamId, expectedLength, cancelUpload } = await __subrequestBody(
    req, ["GET", "HEAD"].includes(req.method));
  let raw;
  try {
    const dispatch = __oidc_federated_fetch(
      bindingName,
      req.method,
      req.url,
      body,
      JSON.stringify(__cello.$$headerList(req.headers)),
      streamId,
      signal != null,
      expectedLength,
    );
    if (signal) {
      // An abort and the response can cross, leaving a body stream nobody
      // reads holding its upstream connection until the sweeper expires it.
      dispatch.then((late) => {
        if (!signal.aborted) return;
        const abandoned = JSON.parse(late).streamId;
        if (abandoned !== undefined) __http_stream_cancel(abandoned);
      }, () => {}).catch(() => {});
    }
    raw = await (signal ? __awaitCancellableDoCall(dispatch, signal) : dispatch);
    if (hold !== undefined) await __holdNestedSections(hold);
  } catch (error) {
    // A dispatch that never answered leaves the pump parked on a write
    // nobody reads: cancel the upload so it does not wait for expiry.
    if (raw === undefined && cancelUpload !== undefined) await cancelUpload();
    // An abort is the caller's reason, not a network or provider error.
    if (signal?.aborted && error === signal.reason) throw error;
    if (hold !== undefined) await __holdNestedSections(hold);
    const refusal = error?.message ?? String(error);
    if (typeof refusal === "string" && refusal.startsWith(__EGRESS_REFUSAL_MARKER)) {
      throw new TypeError(refusal.slice(__EGRESS_REFUSAL_MARKER.length));
    }
    if (typeof refusal === "string" && refusal.startsWith(__FETCH_TYPE_ERROR_MARKER)) {
      throw new TypeError(refusal.slice(__FETCH_TYPE_ERROR_MARKER.length));
    }
    throw error;
  }
  const r = typeof raw === "string" ? JSON.parse(raw) : raw;
  const responseBody = __hostReplyBody(r.status, r, req.method);
  const response = new Response(
    responseBody,
    { status: r.status, headers: r.headers },
  );
  __cello.$$responseState(response).url =
    r.url !== undefined ? r.url : __requestState(req).url;
  // A federated binding never follows a provider redirect; the response is
  // returned as-is for the Worker to act on.
  __cello.$$responseState(response).redirected = r.redirected === true;
  return response;
};

__cello.__makeFederatedCredentialBinding = (bindingName) => ({
  fetch(input, init) {
    return __federatedFetch(bindingName, input, init);
  },
});
