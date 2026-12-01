# Client-disconnect ground truth (workerd 1.20261121.1)

What workerd does when the client hangs up while a handler awaits work
with no `waitUntil`. The probe (`probe.mjs`) boots the pinned workerd,
holds one request per case open over raw TCP, destroys the client socket
mid-flight (the closest a script gets to a browser going away), and
records the invocation's observable state on a second connection.
`observed.json` is the canonical output.

Rerun: `node probe.mjs` (rewrites `observed.json`). The run refuses to
proceed unless the binary reports the version `../package.json` pins,
so the transcript cannot silently drift across the compat window the
`signalGated` section documents.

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
| late `waitUntil` (registered after the disconnect) | resolves; late ctx + imported work accepted and run | runs | silent | — | to completion |
| explicit service-subrequest abort (no disconnect) | caller rejects `The operation was aborted` | runs | silent on the caller; callee starts, abort unobserved | callee observes the abort (signal, ~+0.5 s) | callee torn down |

## Notes

- The outgoing-fetch case needs a loopback helper, which `wrangler.json`
  cannot allow: the shared `workerd-core.capnp` boot names a network
  service with `allow = ["private", "public"]` (same pattern as the
  `fetchapi` corpus fixture). D1 and DO cases boot from `wrangler-*.json`.
- D1 quirk: local `serve` serializes the `/state` poll behind the batch
  loop, so the disconnect lands by a fixed 1.5 s offset. The probe
  refuses to record unless a lap lands 2+ s after the disconnect
  (`lapLog` offsets from loop start: disconnect at ~1500 ms, lap-5000
  at ~+6 s, lap-10000 at ~+12 s) — a loop that finished first fails
  instead of reporting a vacuous survival. `d1.handlerEntryDelayMs`
  records the dispatch-to-handler-entry lag the fixed offset absorbs,
  so a slow machine that breaks the offset fails loudly too. Every later
  batch still committed (`laps: 20000`, `doneMarker: present`).
- DO quirk: the object's `/events` poll interleaves fine — the timer
  resolves ~4 s after the disconnect and the post-await line runs with
## Long-lived streams (`observed-long.json`, `probe-long.mjs`)

A handler streams one chunk per second for up to 60 s (the Void
`eventStream` shape Outer apps use); the harness reads tick 0, then
destroys the socket two ways — graceful FIN (`socket.end`, full close
200 ms later) and abrupt RST — with the flag off (2026-01-01) and on
(2026-11-18). Per write: success or error and when; `writer.closed`;
the signal; whether the handler ends.

| case | post-disconnect writes | `writer.closed` | signal | handler ends |
|---|---|---|---|---|
| FIN, flag off | tick 1 ok (~+1–3 s); tick 2 pends ≥75 s | rejects ~1 s after the disconnect (~2 s into the handler) | silent | **never** (no error, no cancel, no close in 75 s) |
| RST, flag off | tick 0 only; tick 1 never settles | rejects at once (~at the disconnect) | silent | **never** |
| FIN, flag on | tick 1 ok; tick 2 pends ≥75 s | rejects ~1 s after the disconnect (~2 s into the handler) | **fires** | **never** |
| RST, flag on | tick 0 only; tick 1 never settles | rejects at once (~at the disconnect) | **fires** | **never** |

Precise answer to the leak question: workerd never errors or cancels the
flag-off stream after the disconnect, and within the 75 s window the tail
write does not settle either — the handler stays parked on it. (Under a
true RST there is no buffered extra write at all: only tick 0 lands and
`writer.closed` rejects at once. Earlier transcripts recorded two writes
for RST because the probe sent FIN-then-close under that label.) The only
prompt cues are `writer.closed` rejecting ~1 s after the disconnect (~2 s into the handler) and,
with the flag on, the abort signal. A framework that only awaits the next
write (or `stream.closed` without racing the abort) leaks the handler
past the disconnect; ending it takes the signal (flag on) or the
runtime's invocation limits.
