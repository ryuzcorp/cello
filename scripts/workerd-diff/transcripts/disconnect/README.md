# Client-disconnect ground truth (workerd 1.20261121.1)

What workerd does when the client hangs up while a handler awaits work
with no `waitUntil`. The probe (`probe.mjs`) boots the pinned workerd,
holds one request per case open over raw TCP, destroys the client socket
mid-flight, and records the invocation's observable state on a second
connection. `observed.json` is the canonical output.

Rerun: `node probe.mjs` (rewrites `observed.json`). The run refuses to
proceed unless the binary reports the version `../package.json` pins.

## Result

Every awaited promise settles **normally** after the disconnect, code
after the await runs, and the invocation stays alive until the handler
finishes. The response is discarded. `request.signal` did **not** fire in
any case below — but that is a detection artifact of local `serve` (no
socket activity while the handler sleeps), not the platform rule:
workerd fires the incoming request's abort signal when it notices the
hang-up, and Cello keeps firing it. No await below was rejected.

| case | settles | code after await | signal | alive after disconnect |
|---|---|---|---|---|
| bare `setTimeout` sleep | resolves | runs | silent | ~2.0 s (full sleep) |
| DO stub RPC (`slow`, 2 s) | resolves `slow-done` | runs | silent | ~2.0 s |
| outgoing `fetch` (2.5 s helper) | resolves helper body | runs | silent | ~2.5 s |
| D1 `batch` loop (20000 laps) | all resolve, done marker lands | runs | silent | to completion |
| DO handler awaiting a timer | resolves | runs | silent | ~4.0 s (full sleep) |
| streaming response, dead client | writes succeed, close ok | runs | — | to handler end |

## Notes

- The outgoing-fetch case needs a loopback helper, which `wrangler.json`
  cannot allow: the shared `workerd-core.capnp` boot names a network
  service with `allow = ["private", "public"]` (same pattern as the
  `fetchapi` corpus fixture). D1 and DO cases boot from `wrangler-*.json`.
- D1 quirk: local `serve` serializes the `/state` poll behind the batch
  loop, so the disconnect lands by timing instead of by observed laps.
  `lapLog` (offsets from loop start) proves it landed mid-loop:
  disconnect at ~1500 ms, lap-5000 at ~+6.1 s, lap-10000 later still —
  and every later batch still committed (`laps: 20000`,
  `doneMarker: present`).
- DO quirk: same `serve`, but the object's `/events` poll interleaves
  fine — the timer resolves ~4 s after the disconnect and the
  post-await line runs with `request.signal.aborted === false`.
