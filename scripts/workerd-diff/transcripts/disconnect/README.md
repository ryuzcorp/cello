# Client-disconnect ground truth (workerd 1.20261121.1)

What workerd does when the client hangs up while a handler awaits work
with no `waitUntil`. The probe (`probe.mjs`) boots the pinned workerd,
holds one request per case open over raw TCP, destroys the client socket
mid-flight (the closest a script gets to a browser going away), and
records the invocation's observable state on a second connection.
`observed.json` is the canonical output.

Rerun: `node probe.mjs` (rewrites `observed.json`). The run refuses to
proceed unless the binary reports the version `../package.json` pins.

## Result

Every awaited promise settles **normally** after the disconnect, code
after the await runs, and the invocation stays alive until the handler
finishes. The response is discarded.

`cases` boots with `compatibility_date: 2026-01-01`, i.e. **without**
the incoming-request signal: workerd gates `request.signal` behind the
`enable_request_signal` compatibility flag
(`src/workerd/io/compatibility-date.capnp`, `enableRequestSignal @90`:

    enableRequestSignal @90 :Bool
      $compatEnableFlag("enable_request_signal")
      $compatDisableFlag("disable_request_signal")
      $compatEnableDate("2026-11-17");
    # Enables Request.signal for incoming requests.
With the flag off the signal object exists but never fires; every await
below still resolves. `signalGated` re-runs the timer and streaming cases
with `compatibilityDate: 2026-11-18`: the signal fires once the dead
socket is noticed (a sleeping handler never notices in local `serve`,
which is why the timer row stays silent), and the awaits still resolve.

| case | settles | code after | signal (flag off) | signal (flag on) | alive after disconnect |
|---|---|---|---|---|---|
| bare `setTimeout` sleep | resolves | runs | silent | silent (nothing notices) | full sleep (~2.0 s) |
| DO stub RPC | resolves `slow-done` | runs | silent | — | to completion |
| outgoing `fetch` (2.5 s) | resolves helper body | runs | silent | — | to completion |
| D1 `batch` x20000 (disconnect 1.5 s, lap-5000 ~+6 s) | all resolve, done marker lands | runs | silent | — | to completion |
| DO handler + timer | resolves | runs | silent | — | full sleep |
| streaming (sparse tail: 3 ticks, 5 s gap) | ticks flow; first post-disconnect write resolves, no rejection | runs | silent, tail may park on backpressure | **fires** on the dead socket (dense ticks); producer stops | to handler end |

## Notes

- The outgoing-fetch case needs a loopback helper, which `wrangler.json`
  cannot allow: the shared `workerd-core.capnp` boot names a network
  service with `allow = ["private", "public"]` (same pattern as the
  `fetchapi` corpus fixture). D1 and DO cases boot from `wrangler-*.json`.
- D1 quirk: local `serve` serializes the `/state` poll behind the batch
  loop, so the disconnect lands by timing. `lapLog` (offsets from loop
  start) proves it landed mid-loop: disconnect at ~1500 ms, lap-5000 at
  ~+6 s, lap-10000 at ~+12 s — and every later batch still committed
  (`laps: 20000`, `doneMarker: present`).
- DO quirk: the object's `/events` poll interleaves fine — the timer
  resolves ~4 s after the disconnect and the post-await line runs with
  `request.signal.aborted === false` (flag off).
- Flag-on streaming quirk: after the destroy, ticks keep landing until
  the runtime notices the dead socket, then the signal fires and no
  further ticks are written — the producer's cue to stop, exactly what
  Cello's `client_disconnect_cancels_the_stream_producer` pins.
