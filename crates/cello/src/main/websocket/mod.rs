// Modified by Ryuz Corp (Cello): WebSocket ownership; isolate pipe for loaded-worker 101 joins (upstream #305). Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! WebSockets on the ingress: accepting them, proxying them to the owner,
//! and the tasks that pump each one.
//!
//! A socket outlives the request that opened it, so each becomes its own
//! task. Three shapes exist — a local socket to a cell on this node, a
//! socket proxied to the owning peer, and a socket the worker opened
//! outbound — and they differ only in what sits on the far end.
use super::*;
use cello::isolate_pipe::{
    forward_isolate_direction, forward_pipe_direction, PipeDirectionEnd, PipeSendOutcome,
    ISOLATE_PIPE_MAX_STAGED_BYTES,
};
use std::future::Future;

/// Releases the isolate-polled socket's close-handler hold when its host
/// socket task finishes (after the final close frame is written and lingered,
/// or the transport ended). Dropped on every return path so a failed dial
/// cannot leave a close handler waiting forever.
struct WsHoldGuard(u64);
impl Drop for WsHoldGuard {
    fn drop(&mut self) {
        cello::js::ws_release_hold(self.0);
    }
}

/// Where the events of one socket go.
///
/// Resolved once, when the socket's task starts, and passed to every event of
/// the socket. The core's cancel path closes a socket and unregisters it
/// before the socket task dispatches the close, so a route read again at
/// that point would find no facet record and name the facet's scope as a
/// cell. Routing a request to that scope starts an activation for a cell
/// that no Worker exports.
#[derive(Clone)]
enum SocketRoute {
    /// A socket that a cell accepted.
    Cell(String),
    /// A socket that a Durable Object facet accepted. Routing, activity, and
    /// the output gate belong to the root cell. Only the handler runs in
    /// the facet.
    Facet {
        scope: String,
        facet: cello::js::FacetSocket,
    },
}

impl SocketRoute {
    /// Read the route of `target` while it is still registered.
    fn of(target: &cello::js::WsTarget) -> Self {
        match cello::js::ws_facet(target.id) {
            Some(facet) => Self::Facet {
                scope: target.scope.clone(),
                facet,
            },
            None => Self::Cell(target.scope.clone()),
        }
    }

    /// The scope that accepted the socket: the cell, or the facet.
    fn scope(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { scope, .. } => scope,
        }
    }

    /// The cell that owns the socket.
    fn cell(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { facet, .. } => &facet.root,
        }
    }
}

async fn dispatch_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    data: cello::js::WsIn,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    // The auto-response short circuit: a matched text frame is answered here
    // in the shell and never becomes a `webSocketMessage`. No routing, no
    // activity, no wake — a hibernated cell stays hibernated, which is the
    // feature.
    if let cello::js::WsIn::Text(text) = &data {
        if let Some(response) = cello::js::ws_auto_response(scope, ws_id, text) {
            cello::js::ws_emit_batch(vec![(ws_id, cello::js::WsOut::Text(response))]);
            return Ok(());
        }
    }
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    // The handler's output must reach the gate even when the caller stops
    // waiting. A socket task stops reading, and drops this future, once its own
    // socket closes, but the handler it started runs on regardless. A dropped
    // reply loses a captured batch that already reserved places on other
    // sockets, and a lost batch must close those sockets with 1011 because the
    // gate never answered for it. A task, which a dropped handle only
    // detaches, therefore owns everything from the handoff on. Routing stays
    // above it: a message the cell never received has no output to lose.
    let app = app.clone();
    let scope = scope.to_string();
    let socket = socket.clone();
    let (started, receive) = tokio::sync::oneshot::channel();
    let delivery = cello::asyncrt::spawn(async move {
        deliver_ws_message(&app, &socket, request, ws_id, data, started).await
    });
    // The reader waits only until the first turn. Keep observing completion:
    // ignoring the detached task would hide failures and leave a broken
    // connection open. The delivery still owns its activity and output gate
    // handoff even if this socket closes while the handler is suspended.
    cello::asyncrt::spawn(async move {
        let failure = match delivery.await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => format!("{error:#}"),
            Err(panic) => format!("WebSocket message delivery panicked: {panic}"),
        };
        tracing::warn!(scope, ws_id, %failure, "WebSocket message delivery failed");
        cello::js::ws_close(ws_id, 1011, "WebSocket message delivery failed");
    })
    .detach();
    receive.await.context("WebSocket message did not start")
}

/// Run `webSocketMessage` and hand its output to the cell's barrier queue.
async fn deliver_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    request: u64,
    ws_id: u64,
    data: cello::js::WsIn,
    started: tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<()> {
    let scope = socket.cell();
    let activity = app.activity(request, scope.to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    let dispatched = match socket {
        SocketRoute::Cell(cell) => runtime.ws_message(cell.clone(), ws_id, data, started).await,
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_message(scope.clone(), facet, ws_id, data, started)
                .await
        }
    };
    let dispatch = match dispatched {
        Ok(dispatch) => dispatch,
        // A handler that failed after it committed opens the barrier a
        // successful writer's batch opens, with no frames behind it: the
        // commit is as unproven either way, and a read-only batch or response
        // that followed would otherwise trail nothing and reveal it (#715).
        // The frames it captured before it failed are dropped, as before.
        //
        // A facet's failed handler opens no barrier. Its position counts in
        // the facet's stream, which the root cell's gate would read as its
        // own, and the facet's next output proves that whole stream anyway.
        Err(error) => {
            let position = match socket {
                SocketRoute::Cell(_) => cello::js::failed_write_position(&error),
                SocketRoute::Facet { .. } => None,
            };
            if let Some(position) = position {
                // The barrier is registered before the activity guard
                // drops: the core reads the still-pinned request when it
                // opens the barrier, and a guard dropped first would let
                // the cell be released under an unregistered write.
                if let Err(stopped) = app
                    .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
                    .await
                {
                    tracing::warn!(scope, position, %stopped, "no barrier for a failed webSocketMessage handler's write");
                }
            }
            drop(activity);
            return Err(error);
        }
    };
    // A read-only frame can reveal another event's unproven write, so all
    // captured frames pass through the cell's barrier queue before emission.
    if !dispatch.frames.is_empty() || dispatch.write_position.is_some() {
        if let Err(stopped) = app
            .ws_output(
                request,
                scope.to_string(),
                dispatch.frames,
                dispatch.write_position,
                dispatch.observed_position,
            )
            .await
        {
            tracing::warn!(scope, %stopped, "no barrier for a webSocketMessage handler's output");
        }
    }
    drop(activity);
    Ok(())
}

async fn dispatch_ws_closed(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    code: u16,
    reason: String,
    was_clean: bool,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket close {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    let _activity = app.activity(request, socket.cell().to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    match socket {
        SocketRoute::Cell(cell) => {
            let answer = runtime
                .ws_closed(cell.clone(), ws_id, code, reason, was_clean)
                .await;
            gate_lifecycle_write(app, request, cell, &answer).await;
            answer.map(|_| ())
        }
        // No lifecycle barrier, for the reason a failed facet message opens
        // none.
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_closed(scope.clone(), facet, ws_id, code, reason, was_clean)
                .await
        }
    }
}

/// Open the barrier a lifecycle handler's write needs.
///
/// `webSocketOpen` and `webSocketClose` answer nothing a client sees, so a
/// write they made opens a barrier with no frames behind it, whether the
/// handler returned or failed after it committed. A read-only batch or
/// response that follows then trails that barrier instead of revealing the
/// write while a crash can still lose it (#715).
async fn gate_lifecycle_write(
    app: &AppHandle,
    request: u64,
    scope: &str,
    answer: &anyhow::Result<Option<u64>>,
) {
    let position = match answer {
        Ok(position) => *position,
        Err(error) => cello::js::failed_write_position(error),
    };
    if let Some(position) = position {
        tracing::debug!(
            scope,
            position,
            failed = answer.is_err(),
            "gate lifecycle write"
        );
        if let Err(stopped) = app
            .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
            .await
        {
            tracing::warn!(scope, position, %stopped, "no barrier for a lifecycle handler's write");
        }
    }
}

async fn finish_websocket(
    app: &AppHandle,
    target: &cello::js::WsTarget,
    code: u16,
    reason: String,
    was_clean: bool,
) {
    let socket = SocketRoute::of(target);
    let _ = dispatch_ws_closed(app, &socket, target.id, code, reason, was_clean).await;
    app.websocket_closed(socket.cell().to_string(), target.id);
    cello::js::ws_unregister(target.id);
}

/// Reason workerd reports when a transport ends with no Close frame.
pub(crate) const WS_DISCONNECTED_REASON: &str =
    "WebSocket disconnected without sending Close frame.";

/// Deliver the abnormal 1006 close for a local-only hibernatable endpoint
/// whose peer isolate went away, then release the endpoint.
pub(super) async fn retire_local_websocket(app: &AppHandle, scope: String, id: u64) {
    let socket = SocketRoute::Cell(scope.clone());
    let _ = dispatch_ws_closed(
        app,
        &socket,
        id,
        1006,
        WS_DISCONNECTED_REASON.to_string(),
        false,
    )
    .await;
    app.websocket_closed(scope, id);
    cello::js::ws_unregister(id);
}

/// Release a WebSocket that the Worker accepted but that Cello will not upgrade.
///
/// `accept()` registers the socket and charges it to the scope's regular-socket
/// count before the Worker's response reaches this code, and `WsTarget` is plain
/// data: dropping it releases nothing. A rejection that only returns an error
/// status therefore leaks the registration and the count for the life of the
/// process, and the Worker never sees a close. A remote target is registered on
/// the owner node instead, so the entry node has nothing to release — the same
/// split that the upgrade-failure path makes. 1006 is the code for a connection
/// that closed without a close frame, which is exactly what happened.
pub(super) async fn reject_accepted_websocket(
    app: &AppHandle,
    target: &cello::js::WsTarget,
    reason: &str,
) {
    if target.tunnel.is_none() {
        finish_websocket(app, target, 1006, reason.to_string(), false).await;
    }
}

/// Answer a Worker response on a connection that did not upgrade.
///
/// A response with a socket reaches a client only through `handle_websocket`
/// or a tunneled upgrade, so every other response path answers through this
/// function. workerd checks each response against the request it answers and
/// throws a `TypeError`, which an HTTP client receives as a 500. The object
/// that answers a Durable Object call applies the same check in
/// `dispatch_local_fetch` and `dispatch_forwarded_fetch`. This check therefore
/// covers the top-level Worker's own response, and a path such as `/do/` that
/// cannot upgrade at all.
pub(super) async fn reply_without_upgrade(
    app: &AppHandle,
    mut worker_response: HttpResponse,
    preserve_representation_length: bool,
) -> HttpReply {
    let Some(websocket) = worker_response.websocket.take() else {
        return runtime_response(worker_response, preserve_representation_length);
    };
    refuse_websocket_without_upgrade(app, websocket).await
}

/// Release a socket on a path that cannot upgrade, and answer with a 500.
///
/// Dropping a Worker socket or a tunnel claim releases it, and a local cell
/// socket needs the explicit close. workerd's 500 has an empty body; cello
/// names the `TypeError` in the body, as it does for any other Worker failure.
pub(super) async fn refuse_websocket_without_upgrade(
    app: &AppHandle,
    websocket: HttpResponseWebSocket,
) -> HttpReply {
    let error = format!("TypeError: {WEBSOCKET_WITHOUT_UPGRADE}");
    if let Ok(PendingWebSocket::Cell(target)) = PendingWebSocket::new(websocket) {
        reject_accepted_websocket(app, &target, &error).await;
    }
    response(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("Worker failed: {error}"),
    )
}

/// One accepted WebSocket response after it returns from JavaScript.
///
/// Keep the response shape in one value through every validation and executor
/// exit. A tunneled response attaches its parked connection lifetime here,
/// so dropping an unfinished response cannot leave host state behind.
enum PendingWebSocket {
    Worker(cello::js::websocket::WorkerWebSocket),
    Cell(cello::js::WsTarget),
    Tunnel {
        target: cello::js::WsTarget,
        upgrade: super::peer_tunnel::TunnelUpgradeClaim,
    },
}

impl PendingWebSocket {
    fn new(websocket: HttpResponseWebSocket) -> anyhow::Result<Self> {
        Ok(match websocket {
            HttpResponseWebSocket::Worker(worker) => Self::Worker(worker),
            HttpResponseWebSocket::Cell(target) => match target.tunnel {
                Some(parked) => Self::Tunnel {
                    target,
                    upgrade: super::peer_tunnel::claim_upgrade(parked)?,
                },
                None => Self::Cell(target),
            },
        })
    }

    fn target(&self) -> Option<&cello::js::WsTarget> {
        match self {
            Self::Worker(_) => None,
            Self::Cell(target) => Some(target),
            Self::Tunnel { target, .. } => Some(target),
        }
    }
}

enum OutboundWebSocketSink {
    /// A socket that a Durable Object dialed. A facet's socket routes,
    /// registers, and gates through the facet's root, as an accepted facet
    /// socket does.
    Cell {
        app: Box<AppHandle>,
        socket: SocketRoute,
    },
    Isolate(cello::js::WsPullSender),
}

impl OutboundWebSocketSink {
    /// Open a dialed socket in the cell. `activation` names the runtime
    /// instance that dialed it, which a reset's replacement must not receive
    /// (issue #370); the runtime refuses the dispatch with
    /// [`cello::runtime::DialingRuntimeGone`] when it is no longer current.
    async fn open(
        &self,
        websocket: u64,
        protocol: String,
        activation: Option<u64>,
    ) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let cell = socket.cell();
                let Routed { request, route } = app
                    .request(cell.to_string())
                    .await
                    .map_err(|error| anyhow::anyhow!("route outbound WebSocket: {error:?}"))?;
                anyhow::ensure!(
                    route == Route::Local,
                    "outbound WebSocket cell moved off node"
                );
                let _activity = app.activity(request, cell.to_string());
                app.websocket_opened(cell.to_string(), websocket, WebSocketKind::Outbound)
                    .await?;
                let runtime = app.runtime.as_ref().context("no cell runtime")?;
                let answer = match socket {
                    SocketRoute::Cell(cell) => {
                        let answer = runtime
                            .ws_open(cell.clone(), websocket, protocol, activation)
                            .await;
                        gate_lifecycle_write(app, request, cell, &answer).await;
                        answer.map(|_| ())
                    }
                    // No lifecycle barrier, for the reason a failed facet
                    // message opens none.
                    SocketRoute::Facet { scope, facet } => {
                        runtime
                            .facet_ws_open(scope.clone(), facet, websocket, protocol, activation)
                            .await
                    }
                };
                if answer.is_err() {
                    app.websocket_closed(cell.to_string(), websocket);
                }
                answer
            }
            Self::Isolate(tx) => tx
                .send(cello::js::WsPull::Open(protocol))
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn message(&self, websocket: u64, data: cello::js::WsIn) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => dispatch_ws_message(app, socket, websocket, data).await,
            Self::Isolate(tx) => tx
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn closed(
        &self,
        websocket: u64,
        code: u16,
        reason: String,
        was_clean: bool,
        host_auto_replied: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let result =
                    dispatch_ws_closed(app, socket, websocket, code, reason, was_clean).await;
                app.websocket_closed(socket.cell().to_string(), websocket);
                result
            }
            Self::Isolate(tx) => tx
                .send_close_with_auto_reply(code, reason, was_clean, host_auto_replied)
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    /// Register the socket before any event of it can be dispatched. A
    /// facet's socket takes its record in the same insertion, so the
    /// registry never holds it under the facet's scope without the route.
    fn register(&self, websocket: u64) {
        if let Self::Cell { socket, .. } = self {
            let facet = match socket {
                SocketRoute::Cell(_) => None,
                SocketRoute::Facet { facet, .. } => Some(facet.clone()),
            };
            cello::js::ws_register_outbound(
                websocket,
                socket.scope(),
                facet,
                cello::js::WsOwner::Cell(socket.scope().to_string()),
            );
        }
    }
}

/// Carry frames between a Durable Object's socket and a client end another
/// isolate in this process kept, after a `stub.fetch` upgrade.
///
/// A same-isolate pair links its two ends directly and never involves the
/// host. This pair cannot: the cell end lives in the cell's isolate and the
/// client end in the caller's, and neither can reach the other's heap. So
/// each direction takes the route an external client's frames take —
/// `dispatch_ws_message` into the cell, a pull queue out to the caller —
/// which is also why a hibernatable server end needs nothing special here.
///
/// The task ends when either side closes, and it unregisters both.
/// Carry frames between a loaded worker's socket and a client end another
/// isolate in this process kept, after a loader-fetch upgrade.
///
/// The cell pipe above cannot serve this pair: the worker end is an
/// isolate-polled socket, not a cell, so there is no cell to dispatch into.
/// Each direction instead takes the isolate-queue route — the caller's
/// `WsOut` frames cross into the loaded socket's pull queue, and the loaded
/// socket's `WsOut` frames cross into the caller's pull queue — which is the
/// same exchange the top-level upgrade task runs for a Worker socket.
///
/// The task ends when either side closes, and it unregisters both. The
/// stashed handoff is dropped with the task: it owns the only remaining
/// `WsPullSender` for the loaded socket, and dropping it lets that input
/// queue drain.
async fn local_isolate_websocket_pipe(
    id: u64,
    target: cello::js::WsTarget,
    worker: cello::js::WorkerWebSocket,
    pull: cello::js::WsPullSender,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<cello::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let inbound = worker.inbound();
    let loaded_id = worker.id();
    let _loaded_hold = WsHoldGuard(loaded_id);
    // Both registrations flush whatever each end queued before it had
    // anywhere to send, as in the cell pipe above. Each direction carries
    // an admission budget for its output channel, so neither the backlog
    // flushed here nor live sends can stage more than the cap before the
    // forwarder runs.
    let (caller_tx, from_caller) = mpsc::unbounded_channel();
    let (loaded_tx, from_loaded) = mpsc::unbounded_channel();
    // The registration returns the budget the direction is policed by: a
    // backlog buffered before registration keeps the budget it was charged
    // against, and the forwarder must release against that same one.
    let caller_budget = cello::js::ws_register_budgeted(
        id,
        caller_tx,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    let loaded_budget = cello::js::ws_register_budgeted(
        loaded_id,
        loaded_tx,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    let _ = reply.send(Ok(cello::js::OutboundWsOpen {
        protocol: None,
        declined: None,
    }));
    // One loop per direction: capacity is reserved before a frame moves, so a
    // single loop awaiting inline could not observe a close from the other
    // side — or a close queued behind flooded frames on its own side — while
    // a frame is pending. The first direction to see a close, a failed
    // reservation, or its socket's retirement shuts the other one down.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let caller = cello::asyncrt::spawn({
        let shutdown_tx = shutdown_tx.clone();
        let inbound = inbound.clone();
        let shutdown = shutdown_rx.clone();
        async move {
            let end =
                forward_isolate_direction(from_caller, inbound, shutdown, caller_budget).await;
            let _ = shutdown_tx.send(true);
            end
        }
    });
    let loaded = cello::asyncrt::spawn({
        let shutdown_tx = shutdown_tx.clone();
        let pull = pull.clone();
        async move {
            let end =
                forward_isolate_direction(from_loaded, pull, shutdown_rx, loaded_budget).await;
            let _ = shutdown_tx.send(true);
            end
        }
    });
    // Either direction ending shuts the other one down, so both joins
    // complete: a direction only ever waits on its socket's channel, its
    // parked reservation, or the shutdown signal. The extra send covers a
    // task that ended without sending one. A panicked task reports
    // retirement, so the teardown below just unregisters: fail-closed.
    let caller_end = caller.await.unwrap_or(PipeDirectionEnd::Retired);
    let _ = shutdown_tx.send(true);
    let loaded_end = loaded.await.unwrap_or(PipeDirectionEnd::Retired);
    let mut caller_close: Option<(u16, String)> = None;
    let mut loaded_close: Option<(u16, String)> = None;
    let mut overloaded = false;
    for (slot, end) in [
        (&mut caller_close, caller_end),
        (&mut loaded_close, loaded_end),
    ] {
        match end {
            PipeDirectionEnd::Close(code, reason) => *slot = Some((code, reason)),
            PipeDirectionEnd::OverLimit => overloaded = true,
            PipeDirectionEnd::Retired => {}
        }
    }
    // Set only by a close the caller sent. A close from the loaded worker
    // is forwarded to the caller below; telling the loaded socket again
    // would be a second close.
    if overloaded {
        // A flood into a peer that never reads stages frames upstream of the
        // pull queue without bound: close both ends loudly instead. 1011 is
        // the codebase's host-failure code, and the close is abnormal — no
        // peer sent it — so it is not clean. Wins over a raced close, which
        // loses to the teardown either way.
        tracing::warn!(
            caller_ws = id,
            loaded_ws = loaded_id,
            staged_cap = ISOLATE_PIPE_MAX_STAGED_BYTES,
            "isolate WebSocket pipe staged past its cap; closing both ends",
        );
        let _ = pull.send_close(
            cello::js::WS_PIPE_OVERLOAD_CODE,
            cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
            false,
        );
        let _ = inbound.send_close(
            cello::js::WS_PIPE_OVERLOAD_CODE,
            cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
            false,
        );
    } else if let Some((code, reason)) = caller_close {
        // A close the caller sent still ends at the caller: without a
        // terminal on its own pull queue, unregistering below would make
        // its pump report an abnormal 1006 instead of the close it sent.
        let _ = pull.send_close(code, reason.clone(), true);
        let _ = inbound.send_close(code, reason, true);
    } else if let Some((code, reason)) = loaded_close {
        let _ = pull.send_close(code, reason, true);
    }
    // Stop accepting output, but keep both pull endpoints: each stays
    // reachable, owner-checked, until its terminal is consumed or its request
    // retires, so a close queued behind text is delivered instead of turning
    // into a synthetic 1006 on the next `__ws_next`. `drop_handoff`
    // unregisters the loaded output registration through its `Drop` (output
    // and budget entries included), so no separate `ws_unregister(loaded_id)`
    // belongs here: only the pull endpoint stays, owned by the handoff the
    // joining request tracks from bind time.
    cello::js::ws_unregister(id);
    worker.drop_handoff();
    let _ = target;
    Ok(())
}

async fn local_websocket_pipe(
    app: AppHandle,
    id: u64,
    target: cello::js::WsTarget,
    pull: Option<cello::js::WsPullSender>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<cello::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let Some(pull) = pull else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a bound WebSocket target needs an isolate queue"
        )));
        return Ok(());
    };
    // A loaded worker's own 101 joins isolate-to-isolate: the stash holds
    // its handoff, and only the single-use bind token could have authorized
    // this request. A cell target has no stash and takes the cell pipe.
    if let Some(worker) = cello::js::ws_take_join_handoff(target.id) {
        return local_isolate_websocket_pipe(id, target, worker, pull, reply).await;
    }
    // Both registrations flush whatever each end queued before it had
    // anywhere to send: the cell's greeting frame is queued while its own
    // fetch handler still runs, and the caller can send the moment it
    // accepts. Each direction carries an admission budget for its output
    // channel, so neither the backlog flushed here nor live sends can stage
    // more than the cap before the forwarder runs.
    let socket = SocketRoute::of(&target);
    let (caller_tx, from_caller) = mpsc::unbounded_channel();
    let (cell_tx, from_cell) = mpsc::unbounded_channel();
    // The registration returns the budget the direction is policed by, as
    // in the isolate pipe above.
    let caller_budget = cello::js::ws_register_budgeted(
        id,
        caller_tx,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    let cell_budget = cello::js::ws_register_budgeted(
        target.id,
        cell_tx,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    let _ = reply.send(Ok(cello::js::OutboundWsOpen {
        protocol: None,
        declined: None,
    }));
    // One forwarder per direction: a `pull.send` parked on a full queue (or
    // a cell dispatch parked behind backpressure) owns no frame the loop has
    // to keep, so the loop keeps receiving — and keeps observing closes,
    // retirements, and the shutdown signal — while it waits. The first
    // direction to see a close, an overload, or its socket's retirement
    // shuts the other one down.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let caller = cello::asyncrt::spawn({
        let shutdown_tx = shutdown_tx.clone();
        let app = app.clone();
        let socket = socket.clone();
        let target_id = target.id;
        let target_scope = target.scope.clone();
        let shutdown = shutdown_rx.clone();
        async move {
            let end = forward_pipe_direction(
                from_caller,
                move |frame| {
                    let app = app.clone();
                    let socket = socket.clone();
                    let target_scope = target_scope.clone();
                    async move {
                        let data = match frame {
                            cello::js::WsOut::Text(text) => cello::js::WsIn::Text(text),
                            cello::js::WsOut::Binary(bytes) => cello::js::WsIn::Binary(bytes),
                            // The forwarder only sends data frames; anything
                            // else ends the direction retired instead of
                            // panicking it.
                            cello::js::WsOut::Close(..) | cello::js::WsOut::Overload => {
                                return PipeSendOutcome::Gone;
                            }
                        };
                        match dispatch_ws_message(&app, &socket, target_id, data).await {
                            Ok(()) => PipeSendOutcome::Sent,
                            Err(error) => {
                                tracing::warn!(
                                    %error,
                                    scope = %target_scope,
                                    "kept WebSocket message failed"
                                );
                                PipeSendOutcome::Gone
                            }
                        }
                    }
                },
                shutdown,
                caller_budget,
            )
            .await;
            let _ = shutdown_tx.send(true);
            end
        }
    });
    let cell = cello::asyncrt::spawn({
        let shutdown_tx = shutdown_tx.clone();
        let pull = pull.clone();
        async move {
            let end = forward_pipe_direction(
                from_cell,
                move |frame| {
                    let to = pull.clone();
                    async move {
                        let data = match frame {
                            cello::js::WsOut::Text(text) => cello::js::WsPull::Text(text),
                            cello::js::WsOut::Binary(bytes) => cello::js::WsPull::Binary(bytes),
                            // The forwarder only sends data frames; anything
                            // else ends the direction retired instead of
                            // panicking it.
                            cello::js::WsOut::Close(..) | cello::js::WsOut::Overload => {
                                return PipeSendOutcome::Gone;
                            }
                        };
                        let bytes = cello::js::WsPullSender::permit_bytes(&data);
                        match to.reserve(bytes).await {
                            Some(permit) => {
                                if to.send_reserved(data, permit).is_err() {
                                    PipeSendOutcome::Gone
                                } else {
                                    PipeSendOutcome::Sent
                                }
                            }
                            None => PipeSendOutcome::Gone,
                        }
                    }
                },
                shutdown_rx,
                cell_budget,
            )
            .await;
            let _ = shutdown_tx.send(true);
            end
        }
    });
    // Either direction ending shuts the other one down, so both joins
    // complete: a direction only ever waits on its socket's channel, its
    // parked send, or the shutdown signal. The extra send covers a task that
    // ended without sending one. A panicked task reports retirement, so the
    // teardown below just unregisters: fail-closed.
    let caller_end = caller
        .await
        .map(|(end, _)| end)
        .unwrap_or(PipeDirectionEnd::Retired);
    let _ = shutdown_tx.send(true);
    let cell_end = cell
        .await
        .map(|(end, _)| end)
        .unwrap_or(PipeDirectionEnd::Retired);
    // Set only by a close the caller sent. A close from the cell needs no
    // entry of its own: the isolate that sent it has already told the cell's
    // own handler, and telling it again would be a second `webSocketClose`.
    // An overload marker is host-originated, so both ends still need the
    // 1011. A close from the cell is forwarded to the caller's pull queue.
    let mut caller_close: Option<(u16, String)> = None;
    let mut cell_close: Option<(u16, String)> = None;
    // Set by an overload on either side: a flood past the cap ends the pipe
    // loudly instead of growing host memory without bound.
    let mut overloaded = false;
    for (slot, end) in [(&mut caller_close, caller_end), (&mut cell_close, cell_end)] {
        match end {
            PipeDirectionEnd::Close(code, reason) => *slot = Some((code, reason)),
            PipeDirectionEnd::OverLimit => overloaded = true,
            PipeDirectionEnd::Retired => {}
        }
    }
    if overloaded {
        // A flood staged past the cap: close both ends loudly instead of
        // growing host memory without bound. 1011 is the codebase's
        // host-failure code, and the close is abnormal — no peer sent it —
        // so it is not clean. Wins over a raced close, which loses to the
        // teardown either way.
        tracing::warn!(
            scope = %target.scope,
            staged_cap = ISOLATE_PIPE_MAX_STAGED_BYTES,
            "cell WebSocket pipe staged past its cap; closing both ends",
        );
        let _ = pull.send_close(
            cello::js::WS_PIPE_OVERLOAD_CODE,
            cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
            false,
        );
        let _ = dispatch_ws_closed(
            &app,
            &socket,
            target.id,
            cello::js::WS_PIPE_OVERLOAD_CODE,
            cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
            false,
        )
        .await;
    } else if let Some((code, reason)) = caller_close {
        // A close the caller sent still ends at the caller: without a
        // terminal on its own pull queue, unregistering below would make
        // its pump report an abnormal 1006 instead of the close it sent.
        let _ = pull.send_close(code, reason.clone(), true);
        let _ = dispatch_ws_closed(&app, &socket, target.id, code, reason, true).await;
    } else if let Some((code, reason)) = cell_close {
        // A close the cell sent ends at the caller: the cell already knows.
        let _ = pull.send_close(code, reason, true);
    }
    app.websocket_closed(socket.cell().to_string(), target.id);
    cello::js::ws_unregister(target.id);
    cello::js::ws_unregister(id);
    // The caller's pull endpoint stays reachable, owner-checked, until its
    // terminal is consumed or its request retires — same rule as the
    // isolate-to-isolate pipe.
    Ok(())
}

/// The close a dialed socket ends with when the runtime that dialed it is
/// gone. 1012 is RFC 6455's "service restart", the same code a cell's own
/// sockets end with when a reset discards their runtime (issue #370).
const LATE_HANDSHAKE_CODE: u16 = 1012;

/// What the peer is told when its late handshake has no runtime left. The
/// dial is the application's, so the reason names the runtime that stopped.
const LATE_HANDSHAKE_REASON: &str = "initiating runtime stopped";

/// Whether the runtime that dialed this socket is gone.
///
/// Two witnesses, because a cell can lose its dialer two ways. `reply` is the
/// dial's channel to the operation that awaits it: dropping that operation —
/// an event a reset terminated, a cancelled background wait, a discarded
/// runtime — closes it, and the socket then has no consumer at all. The
/// activation token names the runtime instance that dialed (#370): a stop,
/// eviction, park, or handoff removes or replaces it while the cell's epoch
/// stays the same, so a replacement runtime must not be handed the socket
/// even before the dead operation's channel is observed closed.
///
/// `activation` is `None` only for a Worker's isolate socket, which keeps
/// `reply` as its single witness.
fn dialer_gone(
    app: &AppHandle,
    dial_cell: &str,
    activation: Option<u64>,
    reply: &tokio::sync::oneshot::Sender<anyhow::Result<cello::js::OutboundWsOpen>>,
) -> bool {
    if reply.is_closed() {
        return true;
    }
    activation.is_some_and(|activation| app.cell_activation(dial_cell) != Some(activation))
}

pub(crate) async fn outbound_websocket_task(
    app: AppHandle,
    request: cello::js::OutboundWsReq,
) -> anyhow::Result<()> {
    use hyper::header::{HeaderMap, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};

    let cello::js::OutboundWsReq {
        scope,
        id,
        url,
        protocols,
        activation,
        pull,
        headers,
        want_response,
        target,
        facet,
        reply,
    } = request;
    if let Some(target) = target {
        return local_websocket_pipe(app, id, target, pull, reply).await;
    }
    // Read before `app` moves into the cell sink below: a draining node
    // flushes and half-closes the client socket without waiting on a drain.
    let draining = app.is_draining();
    // The cell whose runtime dialed this socket: the dialing scope, or a
    // facet's root, because the root's reset discards every facet of it.
    let dial_cell = facet
        .as_ref()
        .map_or(scope.as_str(), |facet| facet.root.as_str())
        .to_string();
    let mut handshake = HeaderMap::new();
    for (name, value) in &headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "upgrade"
                | "connection"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-protocol"
                | "host"
        ) {
            continue;
        }
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        handshake.insert(name, value);
    }
    if !protocols.is_empty() {
        handshake.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(&protocols.join(", "))
                .context("invalid WebSocket subprotocol")?,
        );
    }
    let timeout = std::time::Duration::from_secs(10);
    let connected = if want_response {
        tokio::time::timeout(timeout, cello::ws_client::connect(&url, handshake)).await
    } else {
        tokio::time::timeout(
            timeout,
            cello::ws_client::connect_discarding_body(&url, handshake),
        )
        .await
    };
    let connection = match connected {
        Ok(Ok(connection)) => connection,
        Ok(Err(cello::ws_client::Error::Declined(declined))) => {
            let status = declined.status.as_u16();
            let (headers, body) = if want_response {
                (
                    declined
                        .headers
                        .iter()
                        .map(|(name, value)| {
                            (
                                name.as_str().to_string(),
                                value.to_str().unwrap_or_default().to_string(),
                            )
                        })
                        .collect(),
                    declined.body,
                )
            } else {
                (Vec::new(), Vec::new())
            };
            let declined = cello::js::DeclinedUpgrade {
                status,
                headers,
                body,
            };
            let _ = reply.send(Ok(cello::js::OutboundWsOpen {
                protocol: None,
                declined: Some(declined),
            }));
            return Ok(());
        }
        Ok(Err(error)) => {
            let _ = reply.send(Err(anyhow::anyhow!("{error}")));
            return Ok(());
        }
        Err(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "outbound WebSocket handshake timed out after {}ms",
                timeout.as_millis()
            )));
            return Ok(());
        }
    };
    let socket = connection.socket;
    let protocol = connection
        .headers
        .get(SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if protocol
        .as_ref()
        .is_some_and(|selected| !protocols.iter().any(|offered| offered == selected))
    {
        let _ = reply.send(Err(anyhow::anyhow!(
            "server selected an unrequested WebSocket subprotocol"
        )));
        return Ok(());
    }

    // The handshake may finish after the runtime that dialed it was reset,
    // evicted, parked, or handed off. Register nothing then: the replacement
    // never dialed this socket, and the application that asked for it is
    // gone. The peer reports a clean 1012 instead of an abnormal end (#370).
    if dialer_gone(&app, &dial_cell, activation, &reply) {
        close_late_handshake(socket, id, draining).await;
        let _ = reply.send(Err(anyhow::Error::new(cello::runtime::DialingRuntimeGone)));
        return Ok(());
    }

    let sink = match pull {
        Some(pull) => OutboundWebSocketSink::Isolate(pull),
        None => OutboundWebSocketSink::Cell {
            // A clone: the dialer's liveness is asked again if the open is
            // refused, after the sink owns the socket's route.
            app: Box::new(app.clone()),
            socket: match facet {
                Some(facet) => SocketRoute::Facet { scope, facet },
                None => SocketRoute::Cell(scope),
            },
        },
    };
    let (outbound, outputs) = mpsc::unbounded_channel();
    sink.register(id);
    // Admit outbound frames under the pipe's staged cap: a cell that floods
    // a peer which never reads trips the budget, and the pump ends the
    // socket loudly with 1011 instead of staging the flood without bound.
    // The registration returns the effective budget, which the pump releases
    // as it receives.
    let budget = cello::js::ws_register_budgeted(
        id,
        outbound,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    if let Err(error) = sink
        .open(
            id,
            protocol.as_deref().unwrap_or_default().to_string(),
            activation,
        )
        .await
    {
        cello::js::ws_unregister(id);
        // The check above and the open are not one atomic step, and a refusal
        // can hide its cause (route failed, cell moved, a handoff declined,
        // the facet that dialed is gone). The dialer's liveness decides the
        // close: the typed refusal, or a witness that went away while the
        // open ran, still ends the peer with the late-handshake 1012. Nothing
        // was registered when the open failed.
        if error.is::<cello::runtime::DialingRuntimeGone>()
            || dialer_gone(&app, &dial_cell, activation, &reply)
        {
            close_late_handshake(socket, id, draining).await;
        }
        let _ = reply.send(Err(error));
        return Ok(());
    }
    if reply
        .send(Ok(cello::js::OutboundWsOpen {
            protocol,
            declined: None,
        }))
        .is_err()
    {
        let _ = sink
            .closed(id, 1006, "opening event was cancelled".into(), false, false)
            .await;
        cello::js::ws_unregister(id);
        return Ok(());
    }

    // The pump keeps reading after the application's Close until the peer's
    // Close frame or a transport failure, and auto-replies only under the
    // socket's reply policy.
    let options = PumpOptions {
        outbound_close_is_clean: true,
        wait_after_local_close: true,
        auto_reply_to_close: false,
        socket_id: Some(id),
    };
    let (close, writer, mut outputs, budget) = {
        let sink = &sink;
        pump_cell_socket_with(
            socket,
            outputs,
            options,
            move |data| sink.message(id, data),
            budget,
        )
        .await
    };
    let auto_replied =
        close.initiator == CloseInitiator::Peer && cello::js::ws_host_auto_replied(id);
    let manual_peer_close = close.initiator == CloseInitiator::Peer && !auto_replied;
    // A cell-owned outbound socket (a DO's fetch-upgrade dial) that receives
    // a peer Close with no application reply must not pin its transport after
    // the owning cell retires. Register the same retirement watch before
    // dispatching so an eviction racing the close event wakes us as soon as
    // the handler has completed.
    let retire = if manual_peer_close && !draining && !writer.poisoned() {
        match &sink {
            OutboundWebSocketSink::Cell { socket, .. } => {
                Some(cello::js::ws_watch_cell_retirement(id, socket.cell()))
            }
            OutboundWebSocketSink::Isolate(_) => None,
        }
    } else {
        None
    };
    let _ = sink
        .closed(
            id,
            close.state.0,
            close.state.1,
            close.state.2,
            auto_replied,
        )
        .await;
    let mut transport_failed = false;
    let mut cell_retired = false;
    match &sink {
        OutboundWebSocketSink::Cell { .. } => {
            if manual_peer_close && !draining && !writer.poisoned() {
                let (retire_rx, _retire_guard) = match retire {
                    Some((rx, guard)) => (Some(rx), Some(guard)),
                    None => (None, None),
                };
                let retired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let retired_signal = retired.clone();
                let wait_end = await_close_outputs(&writer, &mut outputs, &budget, async move {
                    if let Some(rx) = retire_rx {
                        let _ = rx.await;
                        retired_signal.store(true, std::sync::atomic::Ordering::SeqCst);
                    } else {
                        std::future::pending::<()>().await;
                    }
                })
                .await;
                cell_retired = retired.load(std::sync::atomic::Ordering::SeqCst);
                transport_failed = wait_end == CloseWaitEnd::TransportFailed;
            } else if !writer.poisoned() {
                drain_close_outputs(&writer, &mut outputs, &budget).await;
            }
        }
        OutboundWebSocketSink::Isolate(_) => {
            drop(retire);
            if manual_peer_close {
                transport_failed = await_close_outputs(
                    &writer,
                    &mut outputs,
                    &budget,
                    std::future::pending::<()>(),
                )
                .await
                    == CloseWaitEnd::TransportFailed;
            }
        }
    }
    // The peer's echo or the cell's close is the last frame: linger so a
    // peer still sending cannot answer it with an RST that discards it. A
    // poisoned writer lingers too — no further frame may follow the partial
    // one, but the flush, FIN, and drain keep whatever did cross readable.
    // A draining node skips the drain; a retired cell or a transport failure
    // drops the transport promptly instead.
    if !transport_failed {
        writer.linger_close(!draining && !cell_retired).await;
    }
    cello::js::ws_unregister(id);
    Ok(())
}

/// End a handshake whose dialing runtime is gone with the close its peer
/// deserves.
///
/// Dropping the transport would leave the peer with an abnormal 1006 and no
/// name for it. The close rides the same pump as every other socket, so the
/// frame is written behind everything already staged and a peer still writing
/// cannot answer it with an RST that discards it. `linger_close` then flushes,
/// half-closes, and drains the peer's reply within its bound.
async fn close_late_handshake<S>(socket: fastwebsockets::WebSocket<S>, id: u64, draining: bool)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (outbound, outputs) = mpsc::unbounded_channel();
    let _ = outbound.send(cello::js::WsOut::Close(
        LATE_HANDSHAKE_CODE,
        LATE_HANDSHAKE_REASON.to_string(),
    ));
    let budget = cello::js::ws_register_budgeted(
        id,
        outbound,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    // No cell owns this socket any more, so nothing it receives is dispatched:
    // the peer's closing handshake is all that is left to read. This synthetic
    // close does not wait for a peer reply.
    let (_, writer, _outputs, _budget) = pump_cell_socket_with(
        socket,
        outputs,
        PumpOptions {
            outbound_close_is_clean: true,
            wait_after_local_close: false,
            auto_reply_to_close: false,
            socket_id: None,
        },
        move |_data: cello::js::WsIn| async { Ok::<(), anyhow::Error>(()) },
        budget,
    )
    .await;
    writer.linger_close(!draining).await;
    cello::js::ws_unregister(id);
}

/// A close frame the peer sent is a clean close, as workerd reports it, even
/// when its payload is malformed and the code becomes a protocol error; only
/// a transport end without a frame (1006) is unclean.
fn websocket_close_details(payload: &[u8]) -> (u16, String) {
    match payload {
        [] => (1005, String::new()),
        [_] => (1002, String::new()),
        [first, second, reason @ ..] => {
            let Ok(reason) = std::str::from_utf8(reason) else {
                return (1007, String::new());
            };
            let code = u16::from_be_bytes([*first, *second]);
            if !cello_logic::schedule::websocket_close_code_is_allowed(code) {
                return (1002, String::new());
            }
            (code, reason.to_string())
        }
    }
}

/// Longest one lingering close may take: the flush, the half-close, and the
/// read-and-discard drain share this one deadline, so a socket that lingers
/// pins its task and descriptor for at most this long. 500 ms under
/// `cfg(test)` so the deadline test still runs at test speed with margin for
/// a loaded suite; production keeps 2 s.
const LINGER_CLOSE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_millis(if cfg!(test) { 500 } else { 2_000 });

/// Bound on the bytes a dangling close discards. A peer may keep sending
/// after its close is refused; past this the transport is dropped anyway, so
/// the discard never grows host memory or the wait without end.
const LINGER_CLOSE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// How many sockets may drain at once, process-wide. A peer makes an
/// oversize header or a close cheaply, and each linger would otherwise hold
/// one descriptor and one task for up to `LINGER_CLOSE_TIMEOUT`; the cap
/// keeps a peer opening connections in a loop from pinning the node's
/// descriptors and tasks for the bound in bulk. Over the cap, teardown
/// flushes and half-closes but drops without draining, which costs only the
/// best-effort RST avoidance. Every close still gets its frame.
const LINGER_CLOSE_MAX_LINGERERS: usize = 256;

/// The process-wide linger permits, shared by every socket task of every
/// runtime, so the cap holds for the node rather than per runtime.
static LINGER_CLOSE_PERMITS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(LINGER_CLOSE_MAX_LINGERERS);

/// The pump's read stream: the split read half behind a lock shared with the
/// transport teardown. The reader parses frames through it while the pump
/// runs; after the pump stops reading, the lingering close drains and
/// discards through the same half, so a peer still sending cannot turn the
/// final close frame into an RST that discards it.
///
/// The lock is never contended: the reader polls at most one read at a time,
/// and the teardown's drain starts only after the pump's futures are
/// dropped. A `try_lock` → `Pending` path would need a waker registry to
/// avoid a lost wakeup, so the invariant keeps the blocking lock instead.
struct SharedRead<R> {
    inner: std::sync::Arc<std::sync::Mutex<R>>,
}

impl<R> SharedRead<R> {
    fn new(inner: R) -> Self {
        Self {
            inner: std::sync::Arc::new(std::sync::Mutex::new(inner)),
        }
    }
}

impl<R> Clone for SharedRead<R> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<R> tokio::io::AsyncRead for SharedRead<R>
where
    R: tokio::io::AsyncRead + Unpin,
{
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::pin::Pin::new(&mut *inner).poll_read(cx, buf)
    }
}

/// The pump's write stream: the split write half behind a lock shared with
/// the transport teardown, so teardown can flush and half-close (TCP
/// `shutdown(Write)`) after the final frame without writing another one.
///
/// The lock is never contended: every pump write serialises on the pump
/// writer's own mutex before it reaches this half, `is_write_vectored` runs
/// inside such a write, and the teardown flushes and half-closes only after
/// the pump's writers are gone. Same `try_lock` reasoning as `SharedRead`.
struct HalfCloseWrite<W> {
    inner: std::sync::Arc<std::sync::Mutex<W>>,
}

impl<W> HalfCloseWrite<W> {
    fn new(inner: W) -> Self {
        Self {
            inner: std::sync::Arc::new(std::sync::Mutex::new(inner)),
        }
    }
}

impl<W> Clone for HalfCloseWrite<W> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<W> tokio::io::AsyncWrite for HalfCloseWrite<W>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::pin::Pin::new(&mut *inner).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::pin::Pin::new(&mut *inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::pin::Pin::new(&mut *inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::pin::Pin::new(&mut *inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.is_write_vectored()
    }
}

/// The halves a teardown still owns after the pump returns: the read half the
/// lingering close drains, the write half it half-closes, and whether it ran.
struct PumpTearDown<S> {
    read: SharedRead<tokio::io::ReadHalf<S>>,
    write: HalfCloseWrite<tokio::io::WriteHalf<S>>,
    lingered: std::sync::atomic::AtomicBool,
}

/// The write half of a cell socket, shared by the reader and the writer.
///
/// The reader needs it because auto-pong and auto-close hand their reply back to
/// the caller once a socket is split. The writer needs it for the cell's own
/// frames, and the close path needs it after both directions stop.
type SocketWriter<S> = std::sync::Arc<
    tokio::sync::Mutex<fastwebsockets::WebSocketWrite<HalfCloseWrite<tokio::io::WriteHalf<S>>>>,
>;

/// Close details: the code, the reason, and whether the close was clean.
type CloseState = (u16, String, bool);

/// Progress bound for one pump socket write while the pipe is closing — a
/// close flush, an automatic reply, or a loud-1011 attempt — that makes no
/// progress within it ends the wait instead of parking teardown. Normal
/// writes run unbounded, like the pipe forwarder's own sends, so a slow but
/// live peer still drains fully. Same interval as the pipe close-flush
/// bound, for the same reason; well under any caller close timeout.
const PUMP_SEND_PROGRESS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CloseInitiator {
    Peer,
    Application,
    Transport,
    /// The application sent Close first and the peer then answered with its
    /// own Close: report the peer's code/reason without echoing a second one.
    PeerAfterApplication,
    /// The reader failed on a protocol error rather than an ordinary EOF.
    ProtocolError,
}

/// Host-transport options for one socket pump.
#[derive(Clone, Copy)]
struct PumpOptions {
    /// Legacy/synthetic: report an application close as clean only when its
    /// frame reached the wire.
    outbound_close_is_clean: bool,
    /// Keep reading after the application sent Close until the peer's Close
    /// frame or a transport failure arrives (workerd's closing handshake).
    wait_after_local_close: bool,
    /// Reply policy used when `socket_id` is absent (tests/synthetic).
    auto_reply_to_close: bool,
    /// Registry socket whose live reply policy is consulted at peer close.
    socket_id: Option<u64>,
}

impl PumpOptions {
    fn auto_reply_now(&self) -> bool {
        match self.socket_id {
            Some(id) => cello::js::ws_auto_reply_to_close(id),
            None => self.auto_reply_to_close,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct PumpClose {
    state: CloseState,
    initiator: CloseInitiator,
}

/// The pump's write half: the shared socket writer plus whether a write may
/// have stopped mid-frame. A write future dropped while it holds the writer
/// — a timed-out close flush, a loud-1011 attempt that never acquired it, an
/// abandoned reply — can leave a partial frame on the socket: the peer would
/// read any frame written after as a continuation of the unfinished one
/// ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)). Once set, no
/// further frame may be written; teardown drops the transport instead.
struct PumpWriter<S> {
    writer: SocketWriter<S>,
    poisoned: std::sync::Arc<std::sync::atomic::AtomicBool>,
    teardown: std::sync::Arc<PumpTearDown<S>>,
}

impl<S> Clone for PumpWriter<S> {
    fn clone(&self) -> Self {
        Self {
            writer: self.writer.clone(),
            poisoned: self.poisoned.clone(),
            teardown: self.teardown.clone(),
        }
    }
}

impl<S> PumpWriter<S> {
    fn poisoned(&self) -> bool {
        self.poisoned.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl<S> PumpWriter<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    /// Close the transport without discarding the final close frame.
    ///
    /// Dropping a TCP transport that still has unread inbound data makes
    /// Linux answer with RST instead of FIN, and an RST discards data the
    /// peer has not read yet — including the close frame just written. So
    /// after the last frame: flush and half-close the write side (FIN), then
    /// read and discard whatever the peer is still sending until it ends or
    /// the bound trips. Every byte is discarded rather than buffered, and one
    /// deadline covers the whole linger, so a peer that keeps sending or
    /// never closes cannot pin the connection or the task past it.
    ///
    /// `drain` false (node shutdown) still flushes and half-closes but skips
    /// the drain, so teardown is not delayed the way `ws_await_flushes` is
    /// skipped while draining. Past `LINGER_CLOSE_MAX_LINGERERS` concurrent
    /// drains the permit is refused and the same flush-and-half-close-only
    /// path runs: the close frame is already on the wire, and only the
    /// best-effort RST avoidance is lost.
    ///
    /// Runs once per socket, after the caller's final write, and returns the
    /// bytes discarded (zero when it did not drain). A poisoned writer still
    /// lingers: no further frame may follow the possibly partial one, but the
    /// flush, the FIN, and the drain all keep whatever did cross readable.
    async fn linger_close(&self, drain: bool) -> usize {
        if self
            .teardown
            .lingered
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return 0;
        }
        // One deadline for the flush, the half-close, and the drain.
        let deadline = cello::asyncrt::sleep(LINGER_CLOSE_TIMEOUT);
        tokio::pin!(deadline);
        let mut write = self.teardown.write.clone();
        let flushed = cello::asyncrt::select! {
            _ = &mut deadline => false,
            result = tokio::io::AsyncWriteExt::flush(&mut write) => {
                let _ = result;
                true
            }
        };
        if !flushed {
            return 0;
        }
        let half_closed = cello::asyncrt::select! {
            _ = &mut deadline => false,
            result = tokio::io::AsyncWriteExt::shutdown(&mut write) => {
                let _ = result;
                true
            }
        };
        if !half_closed {
            return 0;
        }
        drop(write);
        if !drain {
            return 0;
        }
        let Ok(_permit) = LINGER_CLOSE_PERMITS.try_acquire() else {
            return 0;
        };
        let mut read = self.teardown.read.clone();
        // Heap-allocate lazily after acquiring the permit instead of embedding
        // a 16 KiB array inline in every sleeping/hibernated WebSocket future.
        let mut buf = vec![0u8; 16 * 1024];
        let mut discarded = 0usize;
        loop {
            let step = cello::asyncrt::select! {
                _ = &mut deadline => break,
                result = tokio::io::AsyncReadExt::read(&mut read, &mut buf) => result,
            };
            match step {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    discarded = discarded.saturating_add(n);
                    if discarded >= LINGER_CLOSE_MAX_BYTES {
                        break;
                    }
                }
            }
        }
        discarded
    }
}

/// Split a handshaken socket into the pump's reader and writer, keeping the
/// shared read and write halves the lingering close needs after the pump
/// returns. The reader parses frames through its share while the pump runs;
/// teardown later drains the same read half and half-closes the same write
/// half, never while a pump future still polls them.
fn split_pump_socket<S>(
    socket: fastwebsockets::WebSocket<S>,
) -> (
    fastwebsockets::WebSocketRead<SharedRead<tokio::io::ReadHalf<S>>>,
    PumpWriter<S>,
)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    type SharedHalves<S> = (
        SharedRead<tokio::io::ReadHalf<S>>,
        HalfCloseWrite<tokio::io::WriteHalf<S>>,
    );
    let halves: std::cell::RefCell<Option<SharedHalves<S>>> = std::cell::RefCell::new(None);
    let (reader, writer) = socket.split(|stream| {
        let (read, write) = tokio::io::split(stream);
        let read = SharedRead::new(read);
        let write = HalfCloseWrite::new(write);
        *halves.borrow_mut() = Some((read.clone(), write.clone()));
        (read, write)
    });
    let (read, write) = halves
        .into_inner()
        .expect("the socket splits its halves exactly once");
    (
        reader,
        PumpWriter {
            writer: std::sync::Arc::new(tokio::sync::Mutex::new(writer)),
            poisoned: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            teardown: std::sync::Arc::new(PumpTearDown {
                read,
                write,
                lingered: std::sync::atomic::AtomicBool::new(false),
            }),
        },
    )
}

/// Marks the pump writer poisoned unless the write it guards completes: a
/// future dropped mid-write — timed out, or cancelled by teardown — may
/// have left a partial frame on the socket.
struct WriteGuard<'a> {
    poisoned: &'a std::sync::atomic::AtomicBool,
    complete: bool,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.poisoned
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Write one frame on the pump socket, tracking frame-boundary status. An
/// abandoned write poisons the writer: every later pump write refuses and
/// teardown drops the transport instead of writing another frame. A write
/// that never acquires the writer — a close attempt parked behind a stuck
/// outbound write — poisons it too: the in-flight write may finish partial.
///
/// `write_bound` limits only the write itself, never the wait for the
/// writer: a reply queued behind a slow but progressing data write must not
/// time out — and poison the socket — for time the data write spent.
async fn pump_write_frame<S>(
    ws: &PumpWriter<S>,
    frame: fastwebsockets::Frame<'_>,
    write_bound: Option<std::time::Duration>,
) -> Result<(), fastwebsockets::WebSocketError>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use std::sync::atomic::Ordering;
    if ws.poisoned.load(Ordering::SeqCst) {
        return Err(fastwebsockets::WebSocketError::ConnectionClosed);
    }
    // Guards the lock wait itself: a write cancelled while parked behind a
    // stuck outbound write never acquires the writer, yet the in-flight
    // write may still finish partial — so the wait poisons too, and hands
    // off to the in-flight guard once the lock is held.
    let mut wait_guard = WriteGuard {
        poisoned: &ws.poisoned,
        complete: false,
    };
    let mut writer = ws.writer.lock().await;
    wait_guard.complete = true;
    // Declared after `writer` so it drops first: the poison flag is stored
    // before the lock releases, and a waiter woken by the unlock always
    // observes it instead of writing a frame after the partial one.
    let mut guard = WriteGuard {
        poisoned: &ws.poisoned,
        complete: false,
    };
    // Re-check under the lock: a write abandoned while this one waited may
    // have left a partial frame ahead of it.
    if ws.poisoned.load(Ordering::SeqCst) {
        return Err(fastwebsockets::WebSocketError::ConnectionClosed);
    }
    // A bound that fires drops the write mid-frame; the guard poisons.
    let result = match write_bound {
        Some(bound) => cello::asyncrt::timeout(bound, writer.write_frame(frame))
            .await
            .unwrap_or(Err(fastwebsockets::WebSocketError::ConnectionClosed)),
        None => writer.write_frame(frame).await,
    };
    if result.is_ok() {
        guard.complete = true;
    }
    result
}

/// Build a Close frame without ever putting a reporting sentinel (1005 or
/// 1006) on the wire. A peer close with no status (reported as 1005) is
/// answered with a statusless Close payload; 1006 marks an abnormal end and
/// is never a sendable frame code.
fn close_frame(code: u16, reason: &[u8]) -> fastwebsockets::Frame<'static> {
    use fastwebsockets::{Frame, Payload};
    if matches!(code, 1005 | 1006) {
        Frame::close_raw(Payload::Owned(Vec::new()))
    } else {
        Frame::close(code, reason)
    }
}

async fn write_ws_out<S>(ws: &PumpWriter<S>, out: cello::js::WsOut) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use fastwebsockets::Frame;
    let keep_open = matches!(out, cello::js::WsOut::Text(_) | cello::js::WsOut::Binary(_));
    let frame = match out {
        cello::js::WsOut::Text(text) => Frame::text(text.into_bytes().into()),
        cello::js::WsOut::Binary(data) => Frame::binary(data.into()),
        cello::js::WsOut::Close(code, reason) => close_frame(code, reason.as_bytes()),
        // A pre-registration burst flushes its overload marker into this
        // never-budgeted pipe: end the socket loudly with the 1011 the
        // isolate forwarder would have sent.
        cello::js::WsOut::Overload => Frame::close(
            cello::js::WS_PIPE_OVERLOAD_CODE,
            cello::js::WS_PIPE_OVERLOAD_REASON.as_bytes(),
        ),
    };
    pump_write_frame(ws, frame, None).await.is_ok() && keep_open
}

/// Answer a peer close on the wire, reporting whether the reply was sent.
///
/// True when no reply is required (the handler already answered, or the end
/// was abnormal) or the reply crossed; false when the reply was skipped or
/// failed — a poisoned writer, or a peer that stopped reading mid-drain. A
/// caller that reports a peer-initiated close marks it unclean when the
/// reply never crossed: the handshake did not complete, however clean the
/// peer's frame was. Application-initiated closes keep their own
/// `close_reached_wire` handling.
#[cfg(test)]
async fn echo_websocket_close<S>(
    writer: &PumpWriter<S>,
    close: &CloseState,
    application_sent_close: bool,
) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    if let Some(code) =
        cello_logic::schedule::websocket_echo_close(close.0, close.2, application_sent_close)
    {
        // Bounded like every other pump socket write: a peer that stopped
        // reading must not park teardown. The echo is best-effort; the cell
        // already learned the close through its own dispatch.
        // `write_ws_out` reports channel order, not delivery — a Close
        // always reads back false — so the frame write itself decides.
        matches!(
            cello::asyncrt::timeout(
                PUMP_SEND_PROGRESS_TIMEOUT,
                pump_write_frame(writer, close_frame(code, close.1.as_bytes()), None,),
            )
            .await,
            Ok(Ok(()))
        )
    } else {
        true
    }
}

/// One frame's staged bytes, charged the way the pull queue charges its own
/// frames: payload plus the frame value itself.
fn ws_in_staged_bytes(data: &cello::js::WsIn) -> usize {
    let payload = match data {
        cello::js::WsIn::Text(text) => text.len(),
        cello::js::WsIn::Binary(bytes) => bytes.len(),
    };
    std::mem::size_of::<cello::js::WsIn>().saturating_add(payload)
}

/// How the pump's read direction ended.
enum ReadEnd {
    /// The transport ended or a dispatch failed: ordinary EOF/connection
    /// drop, reported as workerd's abnormal 1006 close.
    Transport,
    /// A protocol error (invalid UTF-8, fragments, framing): reported as an
    /// error event, not an ordinary transport close.
    ProtocolError(String),
    /// The peer sent a close frame, after every data frame ahead of it was
    /// dispatched in order.
    Peer(PumpClose),
    /// Frames staged past the cap behind a cell or isolate that never reads
    /// its inbound queue: end loudly with 1011 instead of growing host
    /// memory without bound. A slow handler never trips this: dispatches
    /// run without any time bound, and the cap polices only bytes already
    /// held ahead of each message, so a small backlog never dooms the large
    /// message behind it — only a backlog already at the cap ends here.
    OverLimit,
    /// One message's fragments passed the message cap (or a single frame
    /// reached it): end loudly with 1009 instead of growing the assembly
    /// buffer without bound. The reader drops the partial assembly with the
    /// error, so no further frame may be read on this socket — the pump
    /// ends, and the teardown below is the last write, on an unpoisoned
    /// writer only.
    MessageTooBig,
}

/// A control-frame reply on a pump socket: the copied-out frame the reader's
/// callback answers pings and echoes with. Boxed: the callback's concrete
/// closure type is unnameable, and the owned read future below must name the
/// state it carries.
type PumpReplyFut =
    std::pin::Pin<Box<dyn Future<Output = Result<(), fastwebsockets::WebSocketError>> + Send>>;
type PumpReply = Box<dyn for<'f> FnMut(fastwebsockets::Frame<'f>) -> PumpReplyFut + Send>;

/// The socket-reader half of the pump: the fragment reader plus the callback
/// its control-frame replies need. Travels into the in-flight read and back
/// with every outcome, so arming a read moves values instead of borrowing
/// the pump loop's locals across iterations.
struct PumpReader<S> {
    reader: cello::ws_message::CappedFragmentReader<SharedRead<tokio::io::ReadHalf<S>>>,
    reply: PumpReply,
}

/// What one owned socket read produced. The reader comes back with every
/// outcome — including the transport end — so the pump loop rearms from
/// values it owns.
enum PumpReadEvent {
    /// A data frame, copied out of the reader's buffer.
    Data(cello::js::WsIn),
    /// The peer's close, after every data frame ahead of it was staged.
    PeerClose(u16, String),
    /// Any other control frame: answered by the reply callback, if it needs
    /// one, and otherwise ignored.
    Ignored,
    /// The peer ended its write side with no close frame: orderly EOF, not
    /// a failure. The loop stops reading and drains the accepted staged
    /// messages in order before reporting the transport close.
    Eof,
    /// One message's fragments passed the message cap, or a single frame
    /// reached it: fail loud with 1009, never by buffering further.
    MessageTooBig,
    /// An ordinary transport end (EOF or I/O failure): fail-closed.
    Transport,
    /// A WebSocket protocol error, distinct from an ordinary EOF.
    ProtocolError(String),
}

/// Read one frame on `state` and hand the state back with what it produced.
/// The future owns everything it polls, so the pump loop can keep it across
/// iterations without borrowing its own locals — and dropping it ends the
/// pump, never a live read. The read half itself outlives the future in the
/// teardown, which drains it raw only after the pump's futures are dropped,
/// so no frame is ever parsed again on a stream the drop desynchronised.
async fn pump_read_one<S>(mut state: PumpReader<S>) -> (PumpReadEvent, PumpReader<S>)
where
    S: tokio::io::AsyncRead + Unpin + Send,
{
    let frame = state.reader.read_frame(&mut state.reply).await;
    let event = match frame {
        Err(fastwebsockets::WebSocketError::UnexpectedEOF) => PumpReadEvent::Eof,
        Err(fastwebsockets::WebSocketError::FrameTooLarge) => PumpReadEvent::MessageTooBig,
        Err(
            fastwebsockets::WebSocketError::IoError(_)
            | fastwebsockets::WebSocketError::SendError(_)
            | fastwebsockets::WebSocketError::ConnectionClosed,
        ) => PumpReadEvent::Transport,
        Err(error) => PumpReadEvent::ProtocolError(error.to_string()),
        Ok(frame) => match frame.opcode {
            fastwebsockets::OpCode::Text => PumpReadEvent::Data(cello::js::WsIn::Text(
                String::from_utf8_lossy(&frame.payload).into_owned(),
            )),
            fastwebsockets::OpCode::Binary => {
                PumpReadEvent::Data(cello::js::WsIn::Binary(frame.payload.to_vec()))
            }
            fastwebsockets::OpCode::Close => {
                let (code, reason) = websocket_close_details(&frame.payload);
                PumpReadEvent::PeerClose(code, reason)
            }
            _ => PumpReadEvent::Ignored,
        },
    };
    (event, state)
}

/// One owned socket read in flight: the reader and its reply callback travel
/// with the read and come back with every outcome, so arming it moves values
/// instead of borrowing the pump loop's locals across iterations.
type PumpReadInFlight<S> =
    std::pin::Pin<Box<dyn Future<Output = (PumpReadEvent, PumpReader<S>)> + Send>>;

/// Carry frames between a socket and the cell behind it until one side stops.
///
/// The read is never cancelled. `fastwebsockets::read_frame` consumes header
/// bytes from its buffer and then awaits for the payload, holding what it parsed
/// in local variables, so dropping that future keeps the buffer advanced and
/// loses the header. The next read then treats a payload byte as a frame header
/// and the stream never realigns. Earlier versions of both callers read the
/// socket in the same select as the cell's outbound queue, which drops the losing
/// future on every iteration. Cancelling a read mid-payload fails against that
/// shape.
///
/// One async block therefore owns each direction. The halves are split so that
/// the writer can write while the reader reads, and the writer stops on a signal
/// instead of being dropped, because dropping it can leave a partial frame on
/// the socket.
///
/// The caller sets `auto_close` and `auto_pong` on the socket before the pump
/// runs, and the pump keeps that choice: an automatic reply is written on the
/// same socket, exactly as the unsplit collector wrote it.
///
/// `outbound_close_is_clean` reports a close that the application sends as the
/// close state of the socket — but only when the close actually reaches the
/// wire. A close skipped behind a poisoned writer, or one whose own write
/// times out, reports the abnormal 1006 / unclean the peer observes instead
/// of claiming the handshake completed. The local path leaves that false
/// in any case, because it answers an unclean end with its own protocol
/// echo after the pump returns.
/// The initiator remains separate because only a peer close needs that echo.
/// The mirror image holds for a peer close: when the writer is poisoned at
/// the pump's return, the reply can never cross, so the peer's code and
/// reason report `wasClean: false` — the abnormal end the peer observes.
/// And a tripped outbound budget reports the loud 1011 even when its marker
/// is still unread: the trip means the marker was queued, so the peer's
/// clean close must not mask the flood that already tripped it.
///
/// Reads stage ahead of a slow cell instead of parking behind its dispatch:
/// dispatches run without any time bound, so a slow handler never trips the
/// pipe — only a backlog already at the cap ends it loudly. The cap polices
/// only bytes already held ahead of each message, so one message up to the
/// message cap stages whatever small backlog precedes it. Fragments assemble
/// in the reader under the message cap, uncharged against the staged
/// budget: the worst case per socket is the reader's bound (the assembly
/// plus the parser's read buffer, under about 100 MiB) plus one staged
/// budget and the message ahead of it (just under 16 MiB plus one message,
/// see `cello::ws_message`), and a message whose fragments
/// pass the cap ends the socket loudly with 1009 instead of staging
/// anything. A peer close
/// pending behind a stuck dispatch ends the read with the pending close
/// after one unrenewed progress interval instead of parking teardown; each
/// completed dispatch restarts that wait. An orderly EOF with no close
/// frame stops new reads but still dispatches every staged message in order
/// before reporting the transport close — under the same progress bound
/// once the dispatch behind it stops completing, because the parser
/// reports a truncation mid-frame exactly like a clean end and a truncated
/// frame must take the Transport path instead of hanging a full pull
/// queue. The write direction
/// is one pipe forwarder: normal writes run unbounded so a slow but live
/// peer still drains fully, while the close flush runs under the progress
/// bound. Each completed send restarts the wait; a peer that stopped
/// reading ends the closing pipe instead of blocking closure.
/// The automatic replies and the loud-close attempts (1011 and 1009) run
/// under the same bound, and every pump socket write is poison tracked: a
/// write abandoned mid-frame poisons the writer before the lock releases,
/// after which no further frame may be written and teardown drops the
/// transport instead.
///
/// The returned writer is still live, so the caller can write the close frames
/// that follow — unless a write may have stopped mid-frame, which the
/// poison flag records: after that no further frame may be written, and the
/// caller drops the transport instead. After its final frame the caller runs
/// `PumpWriter::linger_close`, which flushes, half-closes the write side, and
/// drains what the peer still sends under one deadline, so the close frame is
/// not lost to an RST. The returned budget still covers the
/// handed-back receiver: the forwarder released what it received, and the
/// caller releases each data frame its post-pump drain removes, even when
/// its write fails.
#[cfg(test)]
async fn pump_cell_socket<S, F, Fut>(
    socket: fastwebsockets::WebSocket<S>,
    outputs: mpsc::UnboundedReceiver<cello::js::WsOut>,
    outbound_close_is_clean: bool,
    inbound: F,
    budget: cello::js::WsPipeBudget,
) -> (
    PumpClose,
    PumpWriter<S>,
    mpsc::UnboundedReceiver<cello::js::WsOut>,
    cello::js::WsPipeBudget,
)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    F: FnMut(cello::js::WsIn) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    pump_cell_socket_with(
        socket,
        outputs,
        PumpOptions {
            outbound_close_is_clean,
            wait_after_local_close: false,
            auto_reply_to_close: false,
            socket_id: None,
        },
        inbound,
        budget,
    )
    .await
}

async fn pump_cell_socket_with<S, F, Fut>(
    mut socket: fastwebsockets::WebSocket<S>,
    outputs: mpsc::UnboundedReceiver<cello::js::WsOut>,
    options: PumpOptions,
    mut inbound: F,
    budget: cello::js::WsPipeBudget,
) -> (
    PumpClose,
    PumpWriter<S>,
    mpsc::UnboundedReceiver<cello::js::WsOut>,
    cello::js::WsPipeBudget,
)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    F: FnMut(cello::js::WsIn) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    use cello::ws_message::CappedFragmentReader;
    use fastwebsockets::{Frame as WsFrame, Payload};

    // The host decides auto-replies from the per-socket policy; never let
    // fastwebsockets echo a Close behind the policy's back.
    socket.set_auto_close(false);
    let (reader, writer) = split_pump_socket(socket);
    let reader = CappedFragmentReader::new(reader);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let budget_out = budget.clone();
    let obligated_writer = writer.clone();
    let obligated: PumpReply = Box::new({
        let obligated_writer = obligated_writer.clone();
        move |frame: WsFrame<'_>| {
            let writer = obligated_writer.clone();
            let reply = WsFrame::new(
                frame.fin,
                frame.opcode,
                None,
                Payload::Owned(frame.payload.to_vec()),
            );
            Box::pin(async move {
                pump_write_frame(&writer, reply, Some(PUMP_SEND_PROGRESS_TIMEOUT)).await
            }) as PumpReplyFut
        }
    });

    let read = async {
        let mut staged: std::collections::VecDeque<cello::js::WsIn> =
            std::collections::VecDeque::new();
        let mut staged_bytes: usize = 0;
        let mut pending: Option<(u16, String)> = None;
        let mut read_done = false;
        let mut flush_deadline: Option<cello::asyncrt::Sleep> = None;
        let mut state = Some(PumpReader {
            reader,
            reply: obligated,
        });
        let mut reading: Option<PumpReadInFlight<S>> = None;
        let mut dispatching: Option<std::pin::Pin<Box<Fut>>> = None;
        loop {
            if dispatching.is_none() {
                if let Some(data) = staged.pop_front() {
                    staged_bytes = staged_bytes.saturating_sub(ws_in_staged_bytes(&data));
                    dispatching = Some(Box::pin(inbound(data)));
                } else if let Some((code, reason)) = pending.take() {
                    return ReadEnd::Peer(PumpClose {
                        state: (code, reason, true),
                        initiator: CloseInitiator::Peer,
                    });
                } else if read_done {
                    return ReadEnd::Transport;
                }
            }
            if (pending.is_some() || read_done) && dispatching.is_some() && flush_deadline.is_none()
            {
                flush_deadline = Some(cello::asyncrt::sleep(PUMP_SEND_PROGRESS_TIMEOUT));
            }
            if reading.is_none() && pending.is_none() && !read_done {
                if let Some(reader_state) = state.take() {
                    reading = Some(Box::pin(pump_read_one(reader_state)));
                }
            }
            cello::asyncrt::select! {
                outcome = async {
                    match reading.as_mut() {
                        Some(read) => Some(read.as_mut().await),
                        None => std::future::pending().await,
                    }
                } => {
                    let Some((event, reader_state)) = outcome else { continue };
                    state = Some(reader_state);
                    reading = None;
                    match event {
                        PumpReadEvent::Data(data) => {
                            let bytes = ws_in_staged_bytes(&data);
                            let fits_one_message = bytes
                                <= cello::ws_message::single_message_stage_bytes::<
                                    cello::js::WsIn,
                                >();
                            if !fits_one_message
                                || staged_bytes >= ISOLATE_PIPE_MAX_STAGED_BYTES
                            {
                                return ReadEnd::OverLimit;
                            }
                            staged_bytes = staged_bytes.saturating_add(bytes);
                            staged.push_back(data);
                        }
                        PumpReadEvent::PeerClose(code, reason) => {
                            pending.get_or_insert((code, reason));
                        }
                        PumpReadEvent::Ignored => {}
                        PumpReadEvent::Eof => {
                            read_done = true;
                        }
                        PumpReadEvent::MessageTooBig => {
                            return ReadEnd::MessageTooBig;
                        }
                        PumpReadEvent::Transport => {
                            return ReadEnd::Transport;
                        }
                        PumpReadEvent::ProtocolError(error) => {
                            return ReadEnd::ProtocolError(error);
                        }
                    }
                }
                result = async {
                    match dispatching.as_mut() {
                        Some(dispatch) => Some(dispatch.as_mut().await),
                        None => std::future::pending().await,
                    }
                } => {
                    let Some(result) = result else { continue };
                    dispatching = None;
                    flush_deadline = None;
                    if result.is_err() {
                        return ReadEnd::Transport;
                    }
                }
                _ = async {
                    match flush_deadline.as_mut() {
                        Some(deadline) => deadline.await,
                        None => std::future::pending().await,
                    }
                } => {
                    match pending.take() {
                        Some((code, reason)) => {
                            return ReadEnd::Peer(PumpClose {
                                state: (code, reason, true),
                                initiator: CloseInitiator::Peer,
                            });
                        }
                        None => return ReadEnd::Transport,
                    }
                }
            }
        }
    };

    let fwd_writer = writer.clone();
    let write = async move {
        let (end, receiver) = forward_pipe_direction(
            outputs,
            move |frame| {
                let writer = fwd_writer.clone();
                async move {
                    if write_ws_out(&writer, frame).await {
                        PipeSendOutcome::Sent
                    } else {
                        PipeSendOutcome::Gone
                    }
                }
            },
            shutdown_rx,
            budget,
        )
        .await;
        (end, receiver)
    };

    let mut read = Box::pin(read);
    let mut write = Some(Box::pin(write));
    let mut held: Option<(PipeDirectionEnd, mpsc::UnboundedReceiver<cello::js::WsOut>)> = None;
    let mut local_close_sent = false;
    loop {
        cello::asyncrt::select! {
            result = read.as_mut() => {
                let was_local_close = local_close_sent;
                let read_loud_1011 = matches!(result, ReadEnd::OverLimit);
                let read_loud_1009 = matches!(result, ReadEnd::MessageTooBig);
                let mut close = match result {
                    ReadEnd::Peer(details) => PumpClose {
                        state: details.state,
                        initiator: if was_local_close {
                            CloseInitiator::PeerAfterApplication
                        } else {
                            details.initiator
                        },
                    },
                    ReadEnd::OverLimit => PumpClose {
                        state: (
                            cello::js::WS_PIPE_OVERLOAD_CODE,
                            cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                            false,
                        ),
                        initiator: CloseInitiator::Application,
                    },
                    ReadEnd::MessageTooBig => PumpClose {
                        state: (
                            cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                            cello::ws_message::WS_MESSAGE_TOO_BIG_REASON.to_string(),
                            false,
                        ),
                        initiator: CloseInitiator::Application,
                    },
                    ReadEnd::Transport => PumpClose {
                        state: (
                            1006,
                            WS_DISCONNECTED_REASON.to_string(),
                            false,
                        ),
                        initiator: CloseInitiator::Transport,
                    },
                    ReadEnd::ProtocolError(error) => PumpClose {
                        state: (1006, error, false),
                        initiator: CloseInitiator::ProtocolError,
                    },
                };
                drop(read);
                let _ = shutdown_tx.send(true);
                let (write_end, receiver) = match write.take() {
                    Some(write) => write.await,
                    None => held.take().expect("a held receiver when write already ended"),
                };
                let write_overload = matches!(write_end, PipeDirectionEnd::OverLimit)
                    || budget_out.is_tripped();
                if write_overload && !was_local_close {
                    close = PumpClose {
                        state: (
                            cello::js::WS_PIPE_OVERLOAD_CODE,
                            cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                            false,
                        ),
                        initiator: CloseInitiator::Application,
                    };
                }
                let loud_1011 = (read_loud_1011 || write_overload) && !was_local_close;
                if loud_1011 && !writer.poisoned() {
                    let _ = cello::asyncrt::timeout(
                        PUMP_SEND_PROGRESS_TIMEOUT,
                        write_ws_out(&writer, cello::js::WsOut::Overload),
                    )
                    .await;
                }
                if read_loud_1009 && !was_local_close && !writer.poisoned() {
                    let _ = cello::asyncrt::timeout(
                        PUMP_SEND_PROGRESS_TIMEOUT,
                        pump_write_frame(
                            &writer,
                            fastwebsockets::Frame::close(
                                cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                                cello::ws_message::WS_MESSAGE_TOO_BIG_REASON.as_bytes(),
                            ),
                            None,
                        ),
                    )
                    .await;
                }
                if close.initiator == CloseInitiator::Peer
                    && !was_local_close
                    && options.auto_reply_now()
                {
                    if let Some(code) = cello_logic::schedule::websocket_echo_close(
                        close.state.0,
                        close.state.2,
                        false,
                    ) {
                        let sent = if writer.poisoned() {
                            false
                        } else {
                            matches!(
                                cello::asyncrt::timeout(
                                    PUMP_SEND_PROGRESS_TIMEOUT,
                                    pump_write_frame(
                                        &writer,
                                        close_frame(code, close.state.1.as_bytes()),
                                        None,
                                    ),
                                )
                                .await,
                                Ok(Ok(()))
                            )
                        };
                        if !sent {
                            close.state.2 = false;
                        } else if let Some(id) = options.socket_id {
                            cello::js::ws_mark_host_auto_replied(id);
                        }
                    }
                }
                if matches!(
                    close.initiator,
                    CloseInitiator::Peer | CloseInitiator::PeerAfterApplication
                ) && writer.poisoned()
                {
                    close.state.2 = false;
                }
                return (close, writer, receiver, budget_out);
            }
            outcome = async {
                match write.as_mut() {
                    Some(write) => Some(write.as_mut().await),
                    None => std::future::pending().await,
                }
            } => {
                let Some((write_end, receiver)) = outcome else { continue };
                match write_end {
                    PipeDirectionEnd::Close(code, reason) => {
                        let close_reached_wire = if writer.poisoned() {
                            false
                        } else {
                            matches!(
                                cello::asyncrt::timeout(
                                    PUMP_SEND_PROGRESS_TIMEOUT,
                                    pump_write_frame(
                                        &writer,
                                        close_frame(code, reason.as_bytes()),
                                        None,
                                    ),
                                )
                                .await,
                                Ok(Ok(()))
                            )
                        };
                        if options.wait_after_local_close && close_reached_wire {
                            local_close_sent = true;
                            if let Some(id) = options.socket_id {
                                cello::js::ws_mark_outgoing_close(id);
                            }
                            held = Some((
                                PipeDirectionEnd::Close(code, reason),
                                receiver,
                            ));
                            write = None;
                            continue;
                        }
                        let close = PumpClose {
                            state: if options.wait_after_local_close {
                                (1006, WS_DISCONNECTED_REASON.to_string(), false)
                            } else if options.outbound_close_is_clean && close_reached_wire {
                                (code, reason, true)
                            } else {
                                (1006, String::new(), false)
                            },
                            initiator: CloseInitiator::Application,
                        };
                        return (close, writer, receiver, budget_out);
                    }
                    PipeDirectionEnd::OverLimit => {
                        let close = PumpClose {
                            state: (
                                cello::js::WS_PIPE_OVERLOAD_CODE,
                                cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                                false,
                            ),
                            initiator: CloseInitiator::Application,
                        };
                        if !writer.poisoned() {
                            let _ = cello::asyncrt::timeout(
                                PUMP_SEND_PROGRESS_TIMEOUT,
                                write_ws_out(&writer, cello::js::WsOut::Overload),
                            )
                            .await;
                        }
                        return (close, writer, receiver, budget_out);
                    }
                    PipeDirectionEnd::Retired => {
                        let close = PumpClose {
                            state: (1006, String::new(), false),
                            initiator: CloseInitiator::Transport,
                        };
                        return (close, writer, receiver, budget_out);
                    }
                }
            }
        }
    }
}

/// Carry a client socket into the top-level Worker request that returned it.
///
/// A Durable Object has a stable scope, so its frames can return through a
/// later cell dispatch. A stateless Worker has no such address. Its pending
/// `__ws_next` operation therefore keeps this request and isolate resident,
/// and this task carries each client frame through that operation's queue.
async fn worker_websocket_task<S>(
    worker: cello::js::WorkerWebSocket,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    socket.set_auto_close(false);
    let id = worker.id();
    let _hold = WsHoldGuard(id);
    let inbound = worker.inbound();
    let (outbound, outputs) = mpsc::unbounded_channel();
    // Same admission cap as every other pipe direction: an isolate that
    // floods a peer which never reads ends loudly with 1011. The
    // registration returns the effective budget, which the pump releases
    // as it receives.
    let budget = cello::js::ws_register_budgeted(
        id,
        outbound,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    let options = PumpOptions {
        outbound_close_is_clean: true,
        wait_after_local_close: true,
        auto_reply_to_close: false,
        socket_id: Some(id),
    };
    let (close, writer, mut outputs, budget) = pump_cell_socket_with(
        socket,
        outputs,
        options,
        move |data| {
            let inbound = inbound.clone();
            async move {
                inbound
                    .send(data.into())
                    .await
                    .map_err(|_| anyhow::anyhow!("Worker stopped reading WebSocket"))
            }
        },
        budget,
    )
    .await;
    let auto_replied =
        close.initiator == CloseInitiator::Peer && cello::js::ws_host_auto_replied(id);
    if close.initiator == CloseInitiator::ProtocolError {
        let _ = worker.inbound().send_error(close.state.1.clone());
    } else {
        let _ = worker.inbound().send_close_with_auto_reply(
            close.state.0,
            close.state.1.clone(),
            close.state.2,
            auto_replied,
        );
    }
    // In manual-reply mode the worker's close handler answers with its own
    // exact code and reason; wait for that frame, ignoring a read-side EOF
    // because a half-closed peer can still receive our reply. Workerd holds
    // the native socket for the handler.
    let mut transport_failed = false;
    if close.initiator == CloseInitiator::Peer && !auto_replied {
        transport_failed =
            await_close_outputs(&writer, &mut outputs, &budget, std::future::pending::<()>()).await
                == CloseWaitEnd::TransportFailed;
    }
    // The close frame the worker or its peer observed is the last write on
    // the socket: linger so a peer still sending cannot answer it with an
    // RST that discards it. The worker already got the close above, and this
    // path has no app handle to ask about a node drain. A poisoned writer
    // lingers too: no further frame may follow the partial one, but the
    // flush, the FIN, and the drain keep whatever did cross readable. A real
    // transport failure has no readable peer left: drop it and end the hold.
    if !transport_failed {
        writer.linger_close(true).await;
    }
    // Leave the isolate's pull endpoint in place until its waiting __ws_next
    // consumes the queued terminal; dropping the handoff here would make the
    // next poll synthesize "socket is not registered" before the close event.
    worker.drop_handoff();
}

/// Drain the close handler's queued frames after the pump: the handler runs
/// while `dispatch_ws_closed` drives V8, so its output lands in the channel
/// only after the pump handed the receiver back. Each drained write still
/// runs under the progress bound, and a terminal frame — or a peer that
/// stopped reading mid-drain — ends the drain instead of holding the socket
/// task open. Best-effort: the cell already learned the close, and the write
/// forwarder owns no frames of its own.
///
/// A poisoned writer ends the drain without writing: a write may have
/// stopped mid-frame, so no further frame may follow it — the transport is
/// dropped instead.
///
/// Each data frame the drain removes releases its admission charge, even
/// when its write fails: the pump returned the receiver but not the budget,
/// and a pending output gate can release more frames after the drain. With
/// the drained bytes still charged, the registry would refuse the new frames
/// for bytes no longer queued. Close and Overload markers carry no charge.
async fn drain_close_outputs<S>(
    writer: &PumpWriter<S>,
    outputs: &mut mpsc::UnboundedReceiver<cello::js::WsOut>,
    budget: &cello::js::WsPipeBudget,
) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let mut handler_sent_close = false;
    while !writer.poisoned() {
        let Ok(output) = outputs.try_recv() else {
            break;
        };
        if let data @ (cello::js::WsOut::Text(_) | cello::js::WsOut::Binary(_)) = &output {
            budget.release(cello::js::ws_out_bytes(data));
        }
        handler_sent_close |= matches!(output, cello::js::WsOut::Close(_, _));
        let written =
            cello::asyncrt::timeout(PUMP_SEND_PROGRESS_TIMEOUT, write_ws_out(writer, output)).await;
        if !matches!(written, Ok(true)) {
            break;
        }
    }
    handler_sent_close
}

/// Write one handler-queued frame during close teardown, reporting whether
/// the frame crossed intact. A Close is written through `pump_write_frame`
/// directly so its success is observable (`write_ws_out` returns false for a
/// terminal by design).
async fn write_close_output<S>(writer: &PumpWriter<S>, output: cello::js::WsOut) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    match output {
        cello::js::WsOut::Text(_) | cello::js::WsOut::Binary(_) => matches!(
            cello::asyncrt::timeout(PUMP_SEND_PROGRESS_TIMEOUT, write_ws_out(writer, output)).await,
            Ok(true)
        ),
        cello::js::WsOut::Close(code, reason) => matches!(
            cello::asyncrt::timeout(
                PUMP_SEND_PROGRESS_TIMEOUT,
                pump_write_frame(writer, close_frame(code, reason.as_bytes()), None,)
            )
            .await,
            Ok(Ok(()))
        ),
        cello::js::WsOut::Overload => matches!(
            cello::asyncrt::timeout(
                PUMP_SEND_PROGRESS_TIMEOUT,
                pump_write_frame(
                    writer,
                    fastwebsockets::Frame::close(
                        cello::js::WS_PIPE_OVERLOAD_CODE,
                        cello::js::WS_PIPE_OVERLOAD_REASON.as_bytes(),
                    ),
                    None,
                )
            )
            .await,
            Ok(Ok(()))
        ),
    }
}

/// Hold a peer-closed socket open in manual-reply mode until the application
/// writes its Close, the transport channel closes, or an owning cell retires.
/// A read-side EOF alone is not a reason to stop: the peer may have shut down
/// only its write side and still be waiting for our delayed reply. Workerd
/// keeps the write side until that reply is written or the write fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CloseWaitEnd {
    /// The application's Close crossed the wire.
    Replied,
    /// The owning cell retired or released the socket.
    Released,
    /// The transport failed (reset, EPIPE, or a failed write).
    TransportFailed,
    /// The output channel closed without a Close.
    Closed,
}

async fn await_close_outputs<S, R>(
    writer: &PumpWriter<S>,
    outputs: &mut mpsc::UnboundedReceiver<cello::js::WsOut>,
    budget: &cello::js::WsPipeBudget,
    release: R,
) -> CloseWaitEnd
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    R: std::future::Future<Output = ()>,
{
    let app_reply = async {
        while !writer.poisoned() {
            let Some(output) = outputs.recv().await else {
                return CloseWaitEnd::Closed;
            };
            if let data @ (cello::js::WsOut::Text(_) | cello::js::WsOut::Binary(_)) = &output {
                budget.release(cello::js::ws_out_bytes(data));
            }
            let is_close = matches!(output, cello::js::WsOut::Close(_, _));
            if !write_close_output(writer, output).await {
                return CloseWaitEnd::TransportFailed;
            }
            if is_close {
                return CloseWaitEnd::Replied;
            }
        }
        CloseWaitEnd::TransportFailed
    };
    // A clean read EOF is a half-close: the peer may still receive a delayed
    // reply, so it never ends the hold. A read error is a real transport
    // failure (ECONNRESET etc.): release everything and end the hold.
    let read_failure = async {
        let mut read = writer.teardown.read.clone();
        let mut buf = [0u8; 1024];
        loop {
            match tokio::io::AsyncReadExt::read(&mut read, &mut buf).await {
                Ok(0) => break,
                Ok(_) => {}
                Err(_) => return,
            }
        }
        // A FIN is a half-close, not a failure: keep the write side open for
        // a delayed reply. The peer may still reset after its FIN, so probe
        // the write side with a zero-byte write (no data is emitted) until a
        // definitive transport error arrives.
        let mut write = writer.teardown.write.clone();
        loop {
            cello::asyncrt::sleep(std::time::Duration::from_millis(20)).await;
            if tokio::io::AsyncWriteExt::write(&mut write, &[])
                .await
                .is_err()
            {
                return;
            }
        }
    };
    cello::asyncrt::select! {
        _ = release => CloseWaitEnd::Released,
        _ = read_failure => CloseWaitEnd::TransportFailed,
        sent = app_reply => sent,
    }
}

pub(super) async fn websocket_task<S>(
    app: AppHandle,
    target: cello::js::WsTarget,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    socket.set_auto_close(false);
    let hibernatable = cello::js::ws_core_registration(&target).1;
    let route = SocketRoute::of(&target);
    let (outbound, outputs) = mpsc::unbounded_channel();
    // Admit the cell's frames under the pipe's staged cap, as in the cell
    // pipe: a flood into a peer that never reads trips the budget, and the
    // pump ends the socket loudly with 1011. The registration returns the
    // effective budget, which the pump releases as it receives.
    let budget = cello::js::ws_register_budgeted(
        target.id,
        outbound,
        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
    );
    // A close the cell sends does not become the close state here: the echo
    // below decides what the peer observes, so the pump must not claim the
    // close was clean.
    let options = PumpOptions {
        outbound_close_is_clean: false,
        wait_after_local_close: true,
        auto_reply_to_close: false,
        socket_id: Some(target.id),
    };
    let (close, writer, mut outputs, budget) = {
        let app = &app;
        let route = &route;
        let id = target.id;
        pump_cell_socket_with(
            socket,
            outputs,
            options,
            move |data| dispatch_ws_message(app, route, id, data),
            budget,
        )
        .await
    };
    let manual_peer_close =
        close.initiator == CloseInitiator::Peer && !cello::js::ws_host_auto_replied(target.id);
    // Hibernatable sockets survive their cell's eviction, but a peer Close
    // with no application reply must not pin the host transport after the
    // owning cell retires. Register the retirement watch before dispatching
    // so an eviction racing the close event wakes us as soon as the handler
    // has completed.
    let retire = (hibernatable && manual_peer_close)
        .then(|| cello::js::ws_watch_cell_retirement(target.id, route.cell()));
    // A poisoned writer may have stopped mid-frame, so no further frame may
    // follow it: drop it — closing the transport — before the close handler
    // runs, instead of making the peer wait on the handler for EOF. The
    // drain and the echo below are skipped alike.
    let writer = (!writer.poisoned()).then_some(writer);
    if let Err(error) = dispatch_ws_closed(
        &app,
        &route,
        target.id,
        close.state.0,
        close.state.1.clone(),
        close.state.2,
    )
    .await
    {
        tracing::warn!(
            %error,
            scope = %target.scope,
            websocket = target.id,
            "WebSocket close dispatch failed"
        );
    }

    // The close handler is allowed to choose the response code and reason.
    // Its output is queued while dispatch_ws_closed drives V8, so flush it
    // before unregistering the socket or considering a protocol-level echo.
    //
    // Its output can also still be behind the output gate: the handler may
    // read, and what it reads can belong to a write another request has not
    // proved durable yet. The drain below does not block, so a frame still in
    // flight leaves `handler_sent_close` false and the peer is answered with
    // the echo of its own close -- a clean close carrying the wrong reason,
    // which is indistinguishable from the handler choosing it.
    //
    // Bounded, and skipped outright on a draining node. The drain loop polls
    // the gate calls it already dispatched but never receives a new one: it
    // has no `gate_rx` arm. A ticket taken after the main loop broke is sent
    // to a live but unread channel and parks for good, so waiting on it here
    // would hold the socket task open until the drain hits its deadline. The
    // bound covers the same park reached the other way: `is_draining` is read
    // once, and shutdown can begin between that read and the wait. Giving up
    // costs the reason the handler chose, never a frame the gate has not
    // cleared -- the drain below still finds nothing, the echo still answers
    // the peer, and a frame released later lands on a socket that is gone.
    if !app.is_draining() {
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cello::js::ws_await_flushes(target.id),
        )
        .await;
        if waited.is_err() {
            tracing::warn!(
                scope = %target.scope,
                websocket = target.id,
                "gave up waiting for the close handler's frames"
            );
        }
    }
    // Each drained write still runs under the progress bound, and a terminal
    // frame — or a peer that stopped reading mid-drain — ends the drain
    // instead of holding the socket task open. Best-effort: the cell
    // already learned the close above, and the write forwarder owns no
    // frames of its own.
    let mut cell_retired = false;
    if let Some(writer) = &writer {
        // The pump already auto-echoed under the reply policy; in manual or
        // hibernatable mode the handler's close output is written verbatim.
        // A manual peer close holds the socket open until the handler answers
        // (even after an await), an owning cell retires a hibernatable
        // unanswered socket, or the write side fails.
        let mut transport_failed = false;
        if manual_peer_close && !app.is_draining() {
            let (retire_rx, _retire_guard) = match retire {
                Some((rx, guard)) => (Some(rx), Some(guard)),
                None => (None, None),
            };
            let retired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let retired_signal = retired.clone();
            let wait_end = await_close_outputs(writer, &mut outputs, &budget, async move {
                if let Some(rx) = retire_rx {
                    let _ = rx.await;
                    retired_signal.store(true, std::sync::atomic::Ordering::SeqCst);
                } else {
                    std::future::pending::<()>().await;
                }
            })
            .await;
            cell_retired = retired.load(std::sync::atomic::Ordering::SeqCst);
            transport_failed = wait_end == CloseWaitEnd::TransportFailed;
        } else {
            let _handler_sent_close = drain_close_outputs(writer, &mut outputs, &budget).await;
        }
        // The last close frame is on the wire; half-close the write side and
        // drain what the peer still sends, so its kernel does not answer the
        // frame with an RST that can discard it before the peer reads it. A
        // draining node or a retired owning cell only flushes and half-closes
        // (no drain), so the transport and registration release promptly.
        // This is the one call site that does not linger for a poisoned
        // writer: the writer was dropped above before the close handler ran.
        if !transport_failed {
            writer
                .linger_close(!app.is_draining() && !cell_retired)
                .await;
        }
    }
    app.websocket_closed(route.cell().to_string(), target.id);
    cello::js::ws_unregister(target.id);
}

/// Headers that the WebSocket server must compute or remove for a 101.
///
/// `fastwebsockets` creates its response before the Worker runs, so blindly
/// appending the Worker's response afterwards can replace the accept hash or
/// restore framing fields that an upgrade cannot carry. This is the exclusion
/// set in kj's `acceptWebSocket`: it forces the three handshake fields, drops
/// the obsolete or request-only fields, and drops `Sec-WebSocket-Extensions`.
fn forwards_worker_websocket_header(name: &str) -> bool {
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "upgrade"
            | "sec-websocket-accept"
            | "keep-alive"
            | "te"
            | "trailer"
            | "content-length"
            | "transfer-encoding"
            | "sec-websocket-key"
            | "sec-websocket-version"
            | "sec-websocket-extensions"
    )
}

pub(crate) async fn handle_websocket(mut request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let started = Instant::now();
    let cancellation = cello::runtime::RequestCancellationLifetime::stateless();
    let request_id = cancellation.request_id();
    let (mut upgrade_response, upgrade) = match fastwebsockets::upgrade::upgrade(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => return response(StatusCode::BAD_REQUEST, format!("ws upgrade: {error}")),
    };
    let runtime = app.runtime.as_ref().expect("WebSocket runtime checked");
    let body_started = Instant::now();
    // The shared ingress parser, so a bodyless upgrade GET reaches the Worker
    // with `body === null` exactly as an ordinary HTTP GET does (#142).
    let (url, method, body, headers) = match ingress_payload(
        request,
        app.trust_forwarded_headers,
        app.max_request_body_bytes,
    )
    .await
    {
        Ok(payload) => payload,
        Err(response) => return *response,
    };
    let body_read_us = body_started.elapsed().as_micros() as u64;
    let worker_started = Instant::now();
    let mut worker_response = match runtime
        .fetch_worker_pool(url, method, body, headers, cancellation)
        .await
    {
        Ok(response) => response,
        Err(error) => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_started.elapsed().as_micros() as u64,
                WebSocketConnectionOutcome {
                    outcome: "worker_error",
                    route: "",
                    scope: "",
                    status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                },
            );
            return response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Worker failed: {error:#}"),
            );
        }
    };
    let worker_dispatch_us = worker_started.elapsed().as_micros() as u64;
    let websocket = match worker_response.websocket.take() {
        Some(websocket) => match PendingWebSocket::new(websocket) {
            Ok(websocket) => websocket,
            Err(error) => {
                return response(
                    StatusCode::BAD_GATEWAY,
                    format!("tunneled WebSocket upgrade: {error}"),
                );
            }
        },
        None => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: "",
                    status: worker_response.status,
                },
            );
            return runtime_response(worker_response, false);
        }
    };
    let target = websocket.target();
    if worker_response.status != 101 {
        emit_websocket_connection_timing(
            runtime,
            request_id,
            started,
            body_read_us,
            worker_dispatch_us,
            WebSocketConnectionOutcome {
                outcome: "rejected",
                route: "",
                scope: target.map_or("", |target| target.scope.as_str()),
                status: worker_response.status,
            },
        );
        if let Some(target) = target {
            reject_accepted_websocket(&app, target, "unsupported WebSocket route").await;
        }
        return response(StatusCode::BAD_GATEWAY, "unsupported WebSocket route");
    }
    // Workerd shallow-copies the Worker's complete header list into
    // `acceptWebSocket`, which preserves duplicate application fields such as
    // `Set-Cookie`. Validate the complete batch before changing the response,
    // because returning a partially copied handshake is never useful.
    let mut worker_headers = Vec::new();
    for (name, value) in &worker_response.headers {
        if !forwards_worker_websocket_header(name) {
            continue;
        }
        let parsed = hyper::header::HeaderName::from_bytes(name.as_bytes())
            .ok()
            .zip(hyper::header::HeaderValue::from_str(value).ok());
        let Some(header) = parsed else {
            let reason = format!("invalid WebSocket response header: {name}");
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: target.map_or("", |target| target.scope.as_str()),
                    status: StatusCode::BAD_GATEWAY.as_u16(),
                },
            );
            if let Some(target) = target {
                reject_accepted_websocket(&app, target, &reason).await;
            }
            return response(StatusCode::BAD_GATEWAY, "invalid WebSocket response header");
        };
        worker_headers.push(header);
    }
    for (name, value) in worker_headers {
        upgrade_response.headers_mut().append(name, value);
    }
    emit_websocket_connection_timing(
        runtime,
        request_id,
        started,
        body_read_us,
        worker_dispatch_us,
        WebSocketConnectionOutcome {
            outcome: "accepted",
            route: match target {
                Some(target) if target.tunnel.is_some() => "remote",
                Some(_) => "local",
                None => "worker",
            },
            scope: target.map_or("", |target| target.scope.as_str()),
            status: 101,
        },
    );
    let task_app = app.clone();
    let task = Box::pin(run_websocket_upgrade(task_app, upgrade, websocket));
    if app.websockets.send(task).is_err() {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebSocket executor stopped",
        );
    }
    upgrade_response.map(|body| body.map_err(|never| match never {}).boxed_unsync())
}

/// Finish the client upgrade through the same owned response value that
/// survives validation. Keeping this work in one future makes a failed client
/// upgrade and a cancelled executor task drop the same owned response.
async fn run_websocket_upgrade(
    task_app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: PendingWebSocket,
) {
    match (upgrade.await, websocket) {
        (Ok(socket), PendingWebSocket::Worker(worker)) => {
            worker_websocket_task(worker, socket).await;
        }
        (Ok(socket), PendingWebSocket::Tunnel { upgrade, .. }) => {
            if let Err(error) = super::peer_tunnel::splice(socket.into_inner(), upgrade).await {
                cello::diagnostic!("cello tunneled WebSocket splice ended: {error:#}");
            }
        }
        (Ok(socket), PendingWebSocket::Cell(target)) => {
            websocket_task(task_app, target, socket).await;
        }
        (Err(error), PendingWebSocket::Worker(_)) => {
            cello::diagnostic!("cello Worker WebSocket upgrade failed: {error}");
        }
        (Err(error), PendingWebSocket::Cell(target)) => {
            cello::diagnostic!("cello WebSocket upgrade failed: {error}");
            finish_websocket(&task_app, &target, 1006, String::new(), false).await;
        }
        (Err(error), PendingWebSocket::Tunnel { .. }) => {
            cello::diagnostic!("cello tunneled WebSocket upgrade failed: {error}");
        }
    }
}

struct WebSocketConnectionOutcome<'a> {
    outcome: &'a str,
    route: &'a str,
    scope: &'a str,
    status: u16,
}

fn emit_websocket_connection_timing(
    runtime: &RuntimeManager,
    request_id: cello::js::RequestId,
    started: Instant,
    body_read_us: u64,
    worker_dispatch_us: u64,
    event_outcome: WebSocketConnectionOutcome<'_>,
) {
    let WebSocketConnectionOutcome {
        outcome,
        route,
        scope,
        status,
    } = event_outcome;
    tracing::debug!(
        target: "timing",
        event = "websocket_connection_timing",
        outcome,
        route,
        scope,
        request_id = %cello::js::request_id_string(request_id),
        node = runtime.node(),
        region = runtime.region(),
        runtime_version = env!("CARGO_PKG_VERSION"),
        status,
        total_us = started.elapsed().as_micros() as u64,
        body_read_us,
        worker_dispatch_us,
        "WebSocket connection resolved"
    );
}

// Both cell socket loops had the same hazard as the tunnel: they read the socket
// in the same select! as the cell's outbound queue, so an outbound frame that
// won the race dropped a read in progress. A lost frame keeps the workload
// ledger exact while delivery is not, so frame-level observation is required.

#[cfg(test)]
mod tests;
