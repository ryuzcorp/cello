use super::*;

#[cfg(test)]
mod overload_tests {
    use super::*;

    /// A pre-registration burst flushes its overload marker into a plain
    /// external pump: the socket must end with a loud 1011 close frame, not
    /// a panic. The reverted `unreachable!` arm fails this test instead of
    /// passing it (in production the same panic aborts the node).
    #[test]
    fn overload_marker_writes_loud_1011_close() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime builds");
        runtime.block_on(async {
            let (mut client, server) = tokio::io::duplex(64 * 1024);
            let socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            let (_reader, writer) = split_pump_socket(socket);
            let open = write_ws_out(&writer, cello::js::WsOut::Overload).await;
            assert!(!open, "the overload marker ends the socket");
            drop(writer);
            // The peer observes one unmasked close frame: 1011 + reason.
            use tokio::io::AsyncReadExt;
            let mut head = [0u8; 2];
            client
                .read_exact(&mut head)
                .await
                .expect("close frame head");
            assert_eq!(head[0], 0x88, "FIN + close opcode");
            let len = (head[1] & 0x7f) as usize;
            let mut payload = vec![0u8; len];
            client
                .read_exact(&mut payload)
                .await
                .expect("close payload");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::js::WS_PIPE_OVERLOAD_CODE,
                "loud 1011 close"
            );
            assert_eq!(
                &payload[2..],
                cello::js::WS_PIPE_OVERLOAD_REASON.as_bytes(),
                "overload reason"
            );
        });
    }
}

#[cfg(test)]
mod pump_tests {
    use super::*;

    /// A process-shared runtime for the pump tests: the crate-root
    /// `bin_test_runtime`, shared with every other bin test module, which
    /// installs the asyncrt host handle exactly once for the whole test
    /// process. The pump's `asyncrt::timeout` reads the process domain
    /// clock, and a second install would trip `set_host_handle`'s
    /// exactly-once assert and poison every later pump test.
    fn test_runtime() -> &'static tokio::runtime::Runtime {
        crate::bin_test_runtime()
    }

    /// One server-to-client frame off a duplex pair: server frames are
    /// unmasked. Handles the short, 16-bit, and 64-bit length forms, so the
    /// trickle test reads its 64 KiB frame through the same helper.
    async fn read_server_frame(client: &mut (impl tokio::io::AsyncRead + Unpin)) -> (u8, Vec<u8>) {
        use tokio::io::AsyncReadExt;
        let mut head = [0u8; 2];
        client.read_exact(&mut head).await.expect("frame head");
        assert_eq!(head[0] & 0x80, 0x80, "FIN must be set");
        assert_eq!(head[1] & 0x80, 0, "server frames are unmasked");
        let len = match head[1] & 0x7f {
            126 => {
                let mut ext = [0u8; 2];
                client.read_exact(&mut ext).await.expect("extended length");
                u16::from_be_bytes(ext) as usize
            }
            127 => {
                let mut ext = [0u8; 8];
                client.read_exact(&mut ext).await.expect("extended length");
                u64::from_be_bytes(ext) as usize
            }
            len => len as usize,
        };
        let mut payload = vec![0u8; len];
        client
            .read_exact(&mut payload)
            .await
            .expect("frame payload");
        (head[0] & 0x0f, payload)
    }

    /// One masked client-to-server frame onto a raw write half: the flood
    /// test splits its client stream so its sender can park while its reader
    /// still observes the loud close. Masked, as a server-role socket
    /// requires; written in chunks so the flood never holds two copies.
    /// Always final: fragmented tests use `write_masked_fragment`.
    async fn write_masked_frame(
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
        opcode: u8,
        payload: &[u8],
    ) -> std::io::Result<()> {
        write_masked_fragment(writer, true, opcode, payload).await
    }

    /// One masked client-to-server frame with an explicit FIN bit: a
    /// fragment flood starts with FIN clear and never sets it, while the
    /// reassembly test ends its message with FIN set. Same masking and
    /// chunking as `write_masked_frame`.
    async fn write_masked_fragment(
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
        fin: bool,
        opcode: u8,
        payload: &[u8],
    ) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt;
        let mut head = vec![(if fin { 0x80 } else { 0x00 }) | opcode, 0x80];
        if payload.len() < 126 {
            head[1] |= payload.len() as u8;
        } else if payload.len() <= u16::MAX as usize {
            head[1] |= 126;
            head.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            head[1] |= 127;
            head.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        let mask = [0x12u8, 0x34, 0x56, 0x78];
        head.extend_from_slice(&mask);
        writer.write_all(&head).await?;
        for (i, chunk) in payload.chunks(8192).enumerate() {
            let base = i * 8192;
            let masked: Vec<u8> = chunk
                .iter()
                .enumerate()
                .map(|(j, byte)| byte ^ mask[(base + j) % 4])
                .collect();
            writer.write_all(&masked).await?;
        }
        Ok(())
    }

    /// A slow handler keeps its socket: the handler stalls six real seconds
    /// — an AI call, not queue backlog — past the old 5 s dispatch bound,
    /// and the pump still ends on the peer's close, clean. The stall is real
    /// time because the old bound measured it, but nothing synchronizes on
    /// it: the entered and done gates order every assertion. Reintroducing
    /// a 5 s dispatch bound drops the parked handler at 5 s, so the done
    /// gate never arrives and this fails before the change.
    #[test]
    fn slow_handler_keeps_socket() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            // As the production callers do: the pump owns the close echo,
            // so the collector must not auto-echo a peer close through the
            // bounded reply write behind a parked socket write.
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let (entered_tx, mut entered_rx) = mpsc::unbounded_channel::<()>();
            let (done_tx, mut done_rx) = mpsc::unbounded_channel::<cello::js::WsIn>();
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                move |data| {
                    let entered_tx = entered_tx.clone();
                    let done_tx = done_tx.clone();
                    async move {
                        let _ = entered_tx.send(());
                        tokio::time::sleep(std::time::Duration::from_secs(6)).await;
                        let _ = done_tx.send(data);
                        Ok::<(), anyhow::Error>(())
                    }
                },
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let mut client = fastwebsockets::WebSocket::after_handshake(
                client_stream,
                fastwebsockets::Role::Client,
            );
            client
                .write_frame(fastwebsockets::Frame::text(b"hello".to_vec().into()))
                .await
                .expect("peer sends one frame");
            entered_rx.recv().await.expect("dispatch starts");
            // Six real seconds, past the old bound: the handler must run to
            // completion instead of the pump timing it out.
            let data = tokio::time::timeout(std::time::Duration::from_secs(30), done_rx.recv())
                .await
                .expect("a slow handler must run, not time out")
                .expect("handler records its frame");
            assert!(
                matches!(&data, cello::js::WsIn::Text(text) if text == "hello"),
                "the handler ran to completion on its frame"
            );
            assert!(
                !pump.is_finished(),
                "the pump must still be parked on the live socket"
            );
            client
                .write_frame(fastwebsockets::Frame::close(1000, b"bye"))
                .await
                .expect("peer closes");
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the peer close must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "bye".to_string(), true),
                    initiator: CloseInitiator::Peer,
                },
                "the pump ends on the peer close, clean"
            );
        });
    }

    /// A slow but live peer is never killed on the normal write path: the
    /// write parks for six real seconds with no progress and still drains
    /// fully — no terminal, no skipped data. The stall is real time because
    /// the old bound measured it, but nothing synchronizes on it: the first
    /// frame the trickle reads is the whole assertion. Reintroducing a 5 s
    /// per-write bound skips the parked data for a terminal, so the trickle
    /// reads a close instead of its data and this fails before the change.
    #[test]
    fn trickle_client_stays_connected() {
        test_runtime().block_on(async {
            let (mut client_stream, server) = tokio::io::duplex(1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: in production the registry owns the sender
            // until the pump returns, so a channel close here would retire
            // the write direction before the test even starts stalling it.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let data = vec![7u8; 64 * 1024];
            _outbound
                .send(cello::js::WsOut::Binary(data.clone()))
                .expect("stage frame");
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            // Six real seconds with no progress on a parked write: a slow but
            // live peer must not be killed for it.
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            assert!(
                !pump.is_finished(),
                "a slow but live peer must not be killed on the normal write path"
            );
            // Then the trickle drains: the full frame, intact, first.
            let (opcode, payload) = read_server_frame(&mut client_stream).await;
            assert_eq!(opcode, 0x2, "the parked data drains, not a terminal");
            assert_eq!(payload, data, "the drained frame is intact");
            // No terminal follows the data: dropping the client ends the pump
            // on the transport instead.
            drop(client_stream);
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("dropping the peer must end the pump")
                .expect("pump joins");
            assert_eq!(close.initiator, CloseInitiator::Transport);
            assert_eq!(
                close.state,
                (1006, WS_DISCONNECTED_REASON.to_string(), false)
            );
        });
    }

    /// A ping behind a parked data write must not kill a slow but live peer:
    /// the pong waits for the writer as long as the data write does, and its
    /// own bound starts only once it holds the writer. The peer pings while
    /// the server's 64 KiB write is parked on a full pipe, stays silent for
    /// six real seconds, then reads: the data arrives intact, followed by
    /// the pong. A reply bound that also covers the wait for the writer
    /// fires at 5 s, poisons the writer and ends the pump, so this fails
    /// before the change.
    #[test]
    fn ping_behind_parked_write_keeps_socket() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let data = vec![7u8; 64 * 1024];
            _outbound
                .send(cello::js::WsOut::Binary(data.clone()))
                .expect("stage frame");
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (mut reader, mut writer) = tokio::io::split(client_stream);
            // The data frame's head proves its write holds the writer; the
            // 64 KiB payload still parks on the 1 KiB pipe. Only then ping,
            // so the pong queues behind the parked write.
            use tokio::io::AsyncReadExt;
            let mut head = [0u8; 10];
            reader.read_exact(&mut head).await.expect("data frame head");
            assert_eq!(head[0], 0x82, "the data frame's write starts first");
            assert_eq!(head[1], 127, "64 KiB uses the 64-bit length form");
            assert_eq!(
                u64::from_be_bytes(head[2..].try_into().expect("length")),
                data.len() as u64
            );
            write_masked_frame(&mut writer, 0x9, b"ping")
                .await
                .expect("peer pings");
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            assert!(
                !pump.is_finished(),
                "a pong queued behind a parked data write must not end the pump"
            );
            let mut payload = vec![0u8; data.len()];
            reader
                .read_exact(&mut payload)
                .await
                .expect("the parked data drains intact");
            assert_eq!(payload, data, "the drained frame is intact");
            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the pong must follow the data");
            assert_eq!(opcode, 0xA, "the pong follows the data");
            assert_eq!(payload, b"ping", "the pong echoes the ping payload");
            drop((reader, writer));
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("dropping the peer must end the pump")
                .expect("pump joins");
            assert_eq!(close.initiator, CloseInitiator::Transport);
        });
    }

    /// A flood past the staged cap ends loudly: the cell never reads, the
    /// pump stages past 16 MiB and reports the application-sent 1011, which
    /// also crosses the socket. The bound covers only staged bytes — handler
    /// runtime stays unbounded (see slow_handler_keeps_socket). Removing the
    /// cap check parks the pump forever, so the guard fails before the
    /// change.
    #[test]
    fn flood_past_cap_gets_1011() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (mut reader, mut writer) = tokio::io::split(client_stream);
            // Twenty megabytes into a cell that never reads, through the
            // independent write direction while the reader still observes.
            // The sender stops on error: the pump stops reading once it
            // reports the flood.
            let sender = tokio::spawn(async move {
                for _ in 0..20 {
                    let chunk = vec![0u8; 1024 * 1024];
                    if write_masked_frame(&mut writer, 0x2, &chunk).await.is_err() {
                        break;
                    }
                }
            });
            // The loud close is the only frame the server ever sends here.
            // Under a deadline of its own: without the pump's close the
            // frame never arrives, and the read must fail rather than stall
            // the test run ahead of the join timeout below.
            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the loud close must arrive");
            assert_eq!(opcode, 0x8, "the flood ends in a close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::js::WS_PIPE_OVERLOAD_CODE,
                "loud 1011 close"
            );
            assert_eq!(
                &payload[2..],
                cello::js::WS_PIPE_OVERLOAD_REASON.as_bytes(),
                "overload reason"
            );
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the flood must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (
                        cello::js::WS_PIPE_OVERLOAD_CODE,
                        cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                        false,
                    ),
                    initiator: CloseInitiator::Application,
                },
                "the pump reports the application-sent 1011"
            );
            sender.abort();
        });
    }

    /// A fragment flood past the message cap ends loudly with 1009: a FIN=0
    /// frame plus continuations past 32 MiB, into a pump whose dispatch is
    /// parked, ends the socket with the application-sent 1009. The close
    /// arrives while the sender is still parked mid-flood, proving the
    /// server never buffers the whole flood — only the cap plus the frame
    /// in flight. Without the cap the pump keeps buffering and the close
    /// never arrives, so the read times out and this fails before the fix.
    #[test]
    fn fragment_flood_past_cap_gets_1009() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (mut reader, mut writer) = tokio::io::split(client_stream);
            // Forty-eight megabytes that never ends: the sender parks once
            // the pump stops reading past the cap, and the close below
            // arrives while megabytes are still unsent.
            let sender = tokio::spawn(async move {
                let chunk = vec![0u8; 1024 * 1024];
                if write_masked_fragment(&mut writer, false, 0x2, &chunk)
                    .await
                    .is_err()
                {
                    return;
                }
                for _ in 1..48 {
                    if write_masked_fragment(&mut writer, false, 0x0, &chunk)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(60),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the loud close must arrive");
            assert_eq!(opcode, 0x8, "the fragment flood ends in a close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                "loud 1009 close"
            );
            assert_eq!(
                &payload[2..],
                cello::ws_message::WS_MESSAGE_TOO_BIG_REASON.as_bytes(),
                "message-too-big reason"
            );
            assert!(
                !sender.is_finished(),
                "the close arrives before the endless flood is fully sent"
            );
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the flood must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (
                        cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                        cello::ws_message::WS_MESSAGE_TOO_BIG_REASON.to_string(),
                        false,
                    ),
                    initiator: CloseInitiator::Application,
                },
                "the pump reports the application-sent 1009"
            );
            sender.abort();
        });
    }

    /// The loud 1009 close must reach a real TCP peer that is still sending.
    ///
    /// A client declares one byte past the 32 MiB cap and queues a 1 MiB
    /// prefix before the pump starts. The pump refuses the header, writes
    /// 1009 and ends. Dropping the transport with that prefix unread makes
    /// Linux answer with RST instead of FIN, and an RST discards data the
    /// peer has not read yet — often the close frame itself — so a real
    /// client sees ECONNRESET or an unclean 1006 instead of 1009. The
    /// lingering close half-closes the write side and drains the prefix, so
    /// the client reads the close frame and then EOF.
    ///
    /// The order is enforced, not timed: the client queues the prefix first,
    /// the test waits until the listener's receive buffer holds part of it,
    /// and only then does the pump read the header. Five iterations repeat
    /// the observation; the drop-with-unread-data path fails every one of
    /// them, which is what a reverted linger (a no-op `linger_close`) shows.
    #[test]
    fn oversize_close_reaches_a_tcp_peer_still_sending() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _serial = linger_test_lock();
        // Big enough that the header read cannot consume it all: the pump
        // reads a few header bytes, so the rest stays unread at drop time.
        const QUEUED_PREFIX_BYTES: usize = 64 * 1024;
        const PREFIX_BYTES: usize = 1024 * 1024;
        test_runtime().block_on(async {
            for iteration in 0..5 {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("the test listener binds");
                let addr = listener.local_addr().expect("the listener address");
                let (queued_tx, queued_rx) = tokio::sync::oneshot::channel::<()>();
                let server = tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.expect("the client connects");
                    stream.set_nodelay(true).expect("nodelay on the server");
                    queued_rx.await.expect("the client queues its prefix");
                    // The pump starts only once the prefix sits in this
                    // socket's receive buffer: the drop below then always
                    // has unread data, which is what turns it into an RST.
                    let mut probe = [0u8; QUEUED_PREFIX_BYTES];
                    loop {
                        stream
                            .readable()
                            .await
                            .expect("the prefix arrives on the listener socket");
                        match stream.peek(&mut probe).await {
                            Ok(0) => panic!("the client ended without queueing a prefix"),
                            Ok(n) if n >= QUEUED_PREFIX_BYTES => break,
                            Ok(_) => continue,
                            Err(error) => panic!("peeking the queued prefix failed: {error}"),
                        }
                    }
                    let mut socket = fastwebsockets::WebSocket::after_handshake(
                        stream,
                        fastwebsockets::Role::Server,
                    );
                    socket.set_auto_close(false);
                    let (_outbound, outputs) = mpsc::unbounded_channel();
                    let (close, writer, _outputs, _budget) = pump_cell_socket(
                        socket,
                        outputs,
                        false,
                        |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                        cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                    )
                    .await;
                    assert_eq!(
                        close.state.0,
                        cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                        "iteration {iteration}: the pump refuses the oversize header"
                    );
                    writer.linger_close(true).await;
                });

                let stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .expect("the test client connects");
                stream.set_nodelay(true).expect("nodelay on the client");
                let (mut reader, mut write_half) = stream.into_split();
                let declared = cello::ws_message::WS_MAX_MESSAGE_BYTES + 1;
                let mask = [0x12u8, 0x34, 0x56, 0x78];
                let mut head = Vec::with_capacity(14);
                head.push(0x82);
                head.push(0x80 | 127);
                head.extend_from_slice(&(declared as u64).to_be_bytes());
                head.extend_from_slice(&mask);
                write_half
                    .write_all(&head)
                    .await
                    .expect("the frame header writes");
                let mut prefix = vec![0u8; PREFIX_BYTES];
                for (i, byte) in prefix.iter_mut().enumerate() {
                    *byte = (i & 0xff) as u8 ^ mask[i & 3];
                }
                // The client may block once kernel buffers fill while the
                // pump still has not read; the write runs beside the reader.
                let prefix_writer = tokio::spawn(async move {
                    let _ = write_half.write_all(&prefix).await;
                    let _ = write_half.shutdown().await;
                });
                queued_tx.send(()).expect("the server starts the pump");

                let mut frame_head = [0u8; 2];
                let read = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    reader.read_exact(&mut frame_head),
                )
                .await
                .expect("the close frame must arrive within 30 s");
                if let Err(error) = read {
                    panic!(
                        "iteration {iteration}: the socket ended with {error} before the \
                         close frame; a drop with the prefix unread sent an RST"
                    );
                }
                assert_eq!(frame_head[0], 0x88, "iteration {iteration}: close frame");
                assert_eq!(frame_head[1] & 0x80, 0, "server frames are unmasked");
                let length = match frame_head[1] & 0x7f {
                    126 => {
                        let mut ext = [0u8; 2];
                        reader.read_exact(&mut ext).await.expect("extended length");
                        u16::from_be_bytes(ext) as usize
                    }
                    127 => {
                        let mut ext = [0u8; 8];
                        reader.read_exact(&mut ext).await.expect("extended length");
                        u64::from_be_bytes(ext) as usize
                    }
                    len => len as usize,
                };
                let mut payload = vec![0u8; length];
                reader
                    .read_exact(&mut payload)
                    .await
                    .expect("the close payload follows its frame");
                assert_eq!(
                    u16::from_be_bytes([payload[0], payload[1]]),
                    cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                    "iteration {iteration}: loud 1009 close"
                );
                assert_eq!(
                    &payload[2..],
                    cello::ws_message::WS_MESSAGE_TOO_BIG_REASON.as_bytes(),
                    "iteration {iteration}: message-too-big reason"
                );
                let mut tail = [0u8; 1];
                let tail = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    reader.read(&mut tail),
                )
                .await
                .expect("iteration {iteration}: the socket must end within 30 s");
                match tail {
                    Ok(0) => {}
                    Ok(n) => {
                        panic!("iteration {iteration}: {n} unexpected bytes follow the close frame")
                    }
                    Err(error) => panic!(
                        "iteration {iteration}: the socket ended with {error}, not EOF: \
                         the lingering close did not drain what the peer was sending"
                    ),
                }
                server.await.expect("the server task joins");
                prefix_writer.await.expect("the prefix writer joins");
            }
        });
    }

    /// Serialises the tests that exercise the process-wide linger permits:
    /// one of them takes every permit, so the others must not run beside it.
    static LINGER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn linger_test_lock() -> std::sync::MutexGuard<'static, ()> {
        LINGER_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The masked header of a binary frame declaring one byte past the
    /// message cap, plus its mask. The pump refuses it from the header alone.
    fn oversize_frame_head() -> (Vec<u8>, [u8; 4]) {
        let declared = cello::ws_message::WS_MAX_MESSAGE_BYTES + 1;
        let mask = [0x12u8, 0x34, 0x56, 0x78];
        let mut head = Vec::with_capacity(14);
        head.push(0x82);
        head.push(0x80 | 127);
        head.extend_from_slice(&(declared as u64).to_be_bytes());
        head.extend_from_slice(&mask);
        (head, mask)
    }

    /// `bytes` of masked payload, so the frame body is well formed even
    /// though the pump never reads it.
    fn masked_prefix(bytes: usize, mask: [u8; 4]) -> Vec<u8> {
        let mut prefix = vec![0u8; bytes];
        for (i, byte) in prefix.iter_mut().enumerate() {
            *byte = (i & 0xff) as u8 ^ mask[i & 3];
        }
        prefix
    }

    /// Wait until at least `bytes` sit unread in the listener socket's
    /// receive buffer, so a later drop without a drain always has unread data
    /// to turn into an RST.
    async fn wait_for_queued(stream: &tokio::net::TcpStream, bytes: usize) {
        let mut probe = vec![0u8; bytes];
        loop {
            stream
                .readable()
                .await
                .expect("queued data arrives on the listener socket");
            match stream.peek(&mut probe).await {
                Ok(0) => panic!("the client ended without queueing a prefix"),
                Ok(n) if n >= bytes => return,
                Ok(_) => continue,
                Err(error) => panic!("peeking the queued prefix failed: {error}"),
            }
        }
    }

    /// Run the pump over `stream` with a dispatch that never completes, so an
    /// oversize header ends it loudly. Returns the close code it reported and
    /// the writer the caller's teardown uses.
    async fn oversize_pump(
        stream: tokio::net::TcpStream,
    ) -> (u16, PumpWriter<tokio::net::TcpStream>) {
        let mut socket =
            fastwebsockets::WebSocket::after_handshake(stream, fastwebsockets::Role::Server);
        socket.set_auto_close(false);
        // Kept for the whole pump so the forwarder does not retire first.
        let (_outbound, outputs) = mpsc::unbounded_channel();
        let (close, writer, _outputs, _budget) = pump_cell_socket(
            socket,
            outputs,
            false,
            |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
            cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
        )
        .await;
        (close.state.0, writer)
    }

    /// A peer that trickles forever is cut at the linger deadline.
    ///
    /// The peer never closes and never stops sending, so the drain can end
    /// only on the deadline: without it the socket task and descriptor would
    /// stay pinned for as long as the peer keeps writing. The bytes that did
    /// arrive are discarded (bounded by the deadline), and the whole linger
    /// stays inside its one time bound.
    #[test]
    fn linger_stops_a_trickling_peer_at_its_deadline() {
        use tokio::io::AsyncWriteExt;
        let _serial = linger_test_lock();
        test_runtime().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("the test listener binds");
            let addr = listener.local_addr().expect("the listener address");
            let (queued_tx, queued_rx) = tokio::sync::oneshot::channel::<()>();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.expect("the client connects");
                stream.set_nodelay(true).expect("nodelay on the server");
                queued_rx.await.expect("the client queues its frame");
                wait_for_queued(&stream, 1024).await;
                let (code, writer) = oversize_pump(stream).await;
                assert_eq!(
                    code,
                    cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                    "the pump refuses the oversize header"
                );
                let started = tokio::time::Instant::now();
                let discarded = writer.linger_close(true).await;
                (discarded, started.elapsed())
            });

            let stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("the test client connects");
            stream.set_nodelay(true).expect("nodelay on the client");
            let (mut reader, write_half) = stream.into_split();
            let (head, mask) = oversize_frame_head();
            let mut write_half = write_half;
            write_half
                .write_all(&head)
                .await
                .expect("the frame header writes");
            write_half
                .write_all(&masked_prefix(1024, mask))
                .await
                .expect("the prefix writes");
            // One byte every few milliseconds, forever as far as the linger
            // is concerned, and no close: the drain cannot end on its own.
            let trickle = tokio::spawn(async move {
                let mut writer = write_half;
                for _ in 0..600 {
                    if writer.write_all(&[0x00]).await.is_err() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                let _ = release_rx.await;
                drop(writer);
            });
            queued_tx.send(()).expect("the server starts the pump");

            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the loud close must arrive");
            assert_eq!(opcode, 0x8, "the trickle still gets the close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                "loud 1009 close"
            );

            let (discarded, elapsed) =
                tokio::time::timeout(std::time::Duration::from_secs(30), server)
                    .await
                    .expect("the linger must end on its own")
                    .expect("the server task joins");
            assert!(
                discarded < LINGER_CLOSE_MAX_BYTES,
                "the deadline, not the byte bound, ends a trickle: {discarded} bytes"
            );
            assert!(
                elapsed >= LINGER_CLOSE_TIMEOUT,
                "the drain must run until the deadline: {elapsed:?}"
            );
            assert!(
                elapsed < std::time::Duration::from_secs(5),
                "one deadline bounds the whole linger: {elapsed:?}"
            );
            let _ = release_tx.send(());
            trickle.await.expect("the trickle task joins");
        });
    }

    /// A peer that floods after the close is cut at the byte bound.
    ///
    /// The peer never closes and keeps writing megabytes, so only the byte
    /// bound can end the drain this quickly; what it discards stays inside
    /// the bound plus the one read that crossed it.
    #[test]
    fn linger_stops_a_flooding_peer_at_its_byte_bound() {
        use tokio::io::AsyncWriteExt;
        let _serial = linger_test_lock();
        test_runtime().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("the test listener binds");
            let addr = listener.local_addr().expect("the listener address");
            let (queued_tx, queued_rx) = tokio::sync::oneshot::channel::<()>();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.expect("the client connects");
                stream.set_nodelay(true).expect("nodelay on the server");
                queued_rx.await.expect("the client queues its prefix");
                wait_for_queued(&stream, 64 * 1024).await;
                let (code, writer) = oversize_pump(stream).await;
                assert_eq!(
                    code,
                    cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                    "the pump refuses the oversize header"
                );
                let started = tokio::time::Instant::now();
                let discarded = writer.linger_close(true).await;
                (discarded, started.elapsed())
            });

            let stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("the test client connects");
            stream.set_nodelay(true).expect("nodelay on the client");
            let (mut reader, mut write_half) = stream.into_split();
            let (head, mask) = oversize_frame_head();
            write_half
                .write_all(&head)
                .await
                .expect("the frame header writes");
            write_half
                .write_all(&masked_prefix(64 * 1024, mask))
                .await
                .expect("the first prefix writes");
            // Eight megabytes, four times the bound, with no close: only the
            // byte bound can end the drain.
            let flood = tokio::spawn(async move {
                let mut writer = write_half;
                let chunk = vec![0x5au8; 64 * 1024];
                for _ in 0..128 {
                    if writer.write_all(&chunk).await.is_err() {
                        break;
                    }
                }
                let _ = release_rx.await;
                drop(writer);
            });
            queued_tx.send(()).expect("the server starts the pump");

            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the loud close must arrive");
            assert_eq!(opcode, 0x8, "the flood still gets the close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                "loud 1009 close"
            );

            let (discarded, elapsed) =
                tokio::time::timeout(std::time::Duration::from_secs(30), server)
                    .await
                    .expect("the linger must end on its own")
                    .expect("the server task joins");
            assert!(
                discarded >= LINGER_CLOSE_MAX_BYTES,
                "the flood is cut at the byte bound: {discarded} bytes"
            );
            assert!(
                discarded < LINGER_CLOSE_MAX_BYTES + 16 * 1024,
                "the bound plus at most the crossing read: {discarded} bytes"
            );
            assert!(
                elapsed < LINGER_CLOSE_TIMEOUT,
                "the byte bound, not the deadline, ends a flood: {elapsed:?}"
            );
            let _ = release_tx.send(());
            flood.await.expect("the flood task joins");
        });
    }

    /// With every linger permit taken, the close still reaches the peer and
    /// teardown does not wait for a drain.
    ///
    /// The permit cap exists so a peer cannot pin many descriptors and tasks
    /// by opening connections in a loop; past it the linger flushes and
    /// half-closes but drops at once. The client reads its 1009 before the
    /// teardown starts, so the check does not race the RST a stateless drop
    /// over unread data sends.
    #[test]
    fn linger_without_a_permit_still_closes_without_draining() {
        use tokio::io::AsyncWriteExt;
        let _serial = linger_test_lock();
        // The pool starts full and no other test runs beside this one.
        let permits: Vec<_> =
            std::iter::from_fn(|| LINGER_CLOSE_PERMITS.try_acquire().ok()).collect();
        assert_eq!(
            permits.len(),
            LINGER_CLOSE_MAX_LINGERERS,
            "the test holds every linger permit"
        );
        test_runtime().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("the test listener binds");
            let addr = listener.local_addr().expect("the listener address");
            let (queued_tx, queued_rx) = tokio::sync::oneshot::channel::<()>();
            let (read_tx, read_rx) = tokio::sync::oneshot::channel::<()>();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.expect("the client connects");
                stream.set_nodelay(true).expect("nodelay on the server");
                queued_rx.await.expect("the client queues its prefix");
                wait_for_queued(&stream, 64 * 1024).await;
                let (code, writer) = oversize_pump(stream).await;
                assert_eq!(
                    code,
                    cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                    "the pump refuses the oversize header"
                );
                // Without a drain the drop sends RST over the unread prefix,
                // so the client reads the close first; that is the delivery
                // this test asserts, not a property of the drain.
                tokio::time::timeout(std::time::Duration::from_secs(30), read_rx)
                    .await
                    .expect("the client reads the close")
                    .expect("the read signal arrives");
                let started = tokio::time::Instant::now();
                let discarded = writer.linger_close(true).await;
                (discarded, started.elapsed())
            });

            let stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("the test client connects");
            stream.set_nodelay(true).expect("nodelay on the client");
            let (mut reader, write_half) = stream.into_split();
            let (head, mask) = oversize_frame_head();
            let mut write_half = write_half;
            write_half
                .write_all(&head)
                .await
                .expect("the frame header writes");
            // A megabyte stays unread, so a drain would visibly discard it;
            // the half stays open until the server is done.
            let prefix_writer = tokio::spawn(async move {
                let mut writer = write_half;
                let _ = writer.write_all(&masked_prefix(1024 * 1024, mask)).await;
                let _ = release_rx.await;
                drop(writer);
            });
            queued_tx.send(()).expect("the server starts the pump");

            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the close frame must arrive");
            assert_eq!(opcode, 0x8, "the close still reaches the peer");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                "loud 1009 close"
            );
            read_tx.send(()).expect("the server lingers now");

            let (discarded, elapsed) =
                tokio::time::timeout(std::time::Duration::from_secs(30), server)
                    .await
                    .expect("a permit-starved linger must not hang")
                    .expect("the server task joins");
            assert_eq!(discarded, 0, "no permit: the linger must not drain");
            assert!(
                elapsed < LINGER_CLOSE_TIMEOUT,
                "flush and half-close do not wait: {elapsed:?}"
            );
            let _ = release_tx.send(());
            prefix_writer.await.expect("the prefix writer joins");
        });
        drop(permits);
    }

    /// Fragments reassemble in order below the caps: a FIN=0 frame plus two
    /// continuations arrive as the one message the peer sent, proving the
    /// capped reader still defragments the ordinary case, and the peer's
    /// close then ends the pump as its own clean close. Returning a
    /// fragment per read — instead of waiting for FIN — would dispatch
    /// three messages, so the single dispatch fails before the fix.
    #[test]
    fn fragmented_message_reassembles_in_order() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let (dispatch_tx, mut dispatch_rx) = mpsc::unbounded_channel::<cello::js::WsIn>();
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                move |data| {
                    let dispatch_tx = dispatch_tx.clone();
                    async move {
                        let _ = dispatch_tx.send(data);
                        Ok::<(), anyhow::Error>(())
                    }
                },
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (_, mut writer) = tokio::io::split(client_stream);
            write_masked_fragment(&mut writer, false, 0x2, b"first")
                .await
                .expect("first fragment writes");
            write_masked_fragment(&mut writer, false, 0x0, b"second")
                .await
                .expect("continuation writes");
            write_masked_fragment(&mut writer, true, 0x0, b"third")
                .await
                .expect("final fragment writes");
            let data = tokio::time::timeout(std::time::Duration::from_secs(30), dispatch_rx.recv())
                .await
                .expect("the reassembled message must dispatch")
                .expect("dispatch channel stays open");
            assert!(
                matches!(&data, cello::js::WsIn::Binary(bytes) if bytes == b"firstsecondthird"),
                "fragments arrive as the one message the peer sent"
            );
            write_masked_frame(&mut writer, 0x8, &[0x03, 0xe8])
                .await
                .expect("peer closes");
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the peer close must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, String::new(), true),
                    initiator: CloseInitiator::Peer,
                },
                "the peer close still ends the socket as its own clean close"
            );
        });
    }

    /// A close queued behind data crosses in order: the pump flushes the
    /// queued frames and writes the close behind them before reporting the
    /// application close. The whole queue is staged before the pump starts,
    /// so no timing is involved. Returning the close without the flush drops
    /// the data, so the first frame is a close and this fails before the
    /// change; never writing the close leaves the peer at EOF, which fails
    /// the terminal read the same way.
    #[test]
    fn close_behind_data_arrives_in_order() {
        test_runtime().block_on(async {
            let (mut client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the flush would
            // retire the write direction instead of reporting the close.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            for text in ["one", "two", "three"] {
                _outbound
                    .send(cello::js::WsOut::Text(text.into()))
                    .expect("stage data");
            }
            _outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            // Awaited inline: the read parks on a silent peer while the write
            // direction flushes, writes the close, and reports it on its own.
            let (close, writer, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                pump_cell_socket(
                    socket,
                    outputs,
                    true,
                    |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                    cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                ),
            )
            .await
            .expect("the queued close must end the pump");
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "done".to_string(), true),
                    initiator: CloseInitiator::Application,
                },
                "the pump reports the queued application close"
            );
            // The write half is dropped so a missing terminal ends the reads
            // on EOF instead of parking on an open socket.
            drop(writer);
            for want in ["one", "two", "three"] {
                let (opcode, payload) = read_server_frame(&mut client_stream).await;
                assert_eq!(opcode, 0x1, "data crosses before the close");
                assert_eq!(payload, want.as_bytes(), "frames keep channel order");
            }
            let (opcode, payload) = read_server_frame(&mut client_stream).await;
            assert_eq!(opcode, 0x8, "the terminal is a close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                1000,
                "the queued close keeps its code"
            );
            assert_eq!(&payload[2..], b"done", "the queued close keeps its reason");
        });
    }

    /// The cell's close reaches the peer on the local path: the pump writes
    /// the queued close frame before the socket shuts, even though the local
    /// close state stays an unclean 1006 for the dispatch. Without the
    /// pump-side write the peer reads EOF instead of the close — the
    /// `server_close_reaches_the_client` conformance regression — so the
    /// terminal read fails before the fix. Staged before the pump starts, so
    /// no timing is involved.
    #[test]
    fn cell_close_reaches_the_peer_before_shutdown() {
        test_runtime().block_on(async {
            let (mut client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the close would
            // retire the write direction instead of reporting it.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            _outbound
                .send(cello::js::WsOut::Close(1008, "refused".into()))
                .expect("stage close");
            // Awaited inline: the read parks on a silent peer while the write
            // direction writes the close and reports it on its own.
            let (close, writer, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                pump_cell_socket(
                    socket,
                    outputs,
                    false,
                    |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                    cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                ),
            )
            .await
            .expect("the queued close must end the pump");
            assert_eq!(
                close,
                PumpClose {
                    state: (1006, String::new(), false),
                    initiator: CloseInitiator::Application,
                },
                "the local path still reports the close as unclean"
            );
            drop(writer);
            let (opcode, payload) = read_server_frame(&mut client_stream).await;
            assert_eq!(opcode, 0x8, "the terminal is a close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                1008,
                "the cell close keeps its code"
            );
            assert_eq!(&payload[2..], b"refused", "the cell close keeps its reason");
        });
    }

    /// Shutdown still ends the pump while a socket send is parked: the
    /// 1 MiB write parks at once on a client that goes silent, the peer's
    /// close ends the read on the independent direction, and the parked write
    /// retires instead of holding the pump open. A parked send that ignores
    /// the shutdown parks forever, so the guard fails before the change.
    /// The settle drops the parked send mid-frame and poisons the writer, so
    /// the close reply can never cross: the pump still ends on the peer
    /// close, but reports it unclean with the peer's code and reason.
    /// Sequenced, not timed: the client reads the data frame's head first —
    /// proving the send holds the writer — and only then sends the close, so
    /// the settle below always drops a live parked send. A close written
    /// before the write direction's first poll can retire the idle direction
    /// clean instead, which is a different (also correct) outcome, not this
    /// test's parked-send case.
    #[test]
    fn shutdown_during_parked_send_ends_pump() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the parked send
            // would retire the write direction before the peer close lands.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            _outbound
                .send(cello::js::WsOut::Binary(vec![0u8; 1024 * 1024]))
                .expect("stage frame");
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (mut reader, mut writer) = tokio::io::split(client_stream);
            // The 1 MiB write holds the writer from its first poll: reading
            // only the frame's head proves the send parked holding the lock,
            // and the client then goes silent, so no further byte can drain.
            // Only then does the close cross on the independent read
            // direction: the two duplex directions buffer separately. Without
            // this order a close racing the write direction's first poll
            // retires the still-idle direction instead — unpoisoned and
            // clean — and the assertions below fail on the wrong case.
            use tokio::io::AsyncReadExt;
            let mut head = [0u8; 10];
            reader.read_exact(&mut head).await.expect("data frame head");
            assert_eq!(head[0], 0x82, "the data frame's write starts first");
            assert_eq!(head[1], 127, "1 MiB uses the 64-bit length form");
            assert_eq!(
                u64::from_be_bytes(head[2..].try_into().expect("length")),
                1024 * 1024,
                "the parked frame is the staged megabyte"
            );
            write_masked_frame(&mut writer, 0x8, &[0x03, 0xe8, b'b', b'y', b'e'])
                .await
                .expect("peer closes");
            let (close, writer, _, _) =
                tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                    .await
                    .expect("shutdown must end the parked send")
                    .expect("pump joins");
            assert!(
                writer.poisoned(),
                "the settled-away write poisons the writer"
            );
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "bye".to_string(), false),
                    initiator: CloseInitiator::Peer,
                },
                "the pump ends on the peer close, but the unanswered reply reports unclean"
            );
        });
    }

    /// An admission refusal ends the pump with the same loud 1011 the
    /// forwarder reports: the pump reports the application-sent 1011 and the
    /// socket observes the 1011 close frame. Staged alone — with data ahead
    /// of it the forwarder's immediate overload would race the in-flight
    /// head — so the loud close is the whole assertion.
    #[test]
    fn pump_overload_marker_writes_loud_1011_close() {
        test_runtime().block_on(async {
            let (mut client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: in production the registry owns the sender
            // until the pump returns.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            _outbound
                .send(cello::js::WsOut::Overload)
                .expect("stage marker");
            // Awaited inline: the read parks on a silent peer while the write
            // direction reports the overload on its own.
            let (close, _, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                pump_cell_socket(
                    socket,
                    outputs,
                    true,
                    |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                    cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                ),
            )
            .await
            .expect("the marker must end the pump");
            assert_eq!(
                close,
                PumpClose {
                    state: (
                        cello::js::WS_PIPE_OVERLOAD_CODE,
                        cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                        false,
                    ),
                    initiator: CloseInitiator::Application,
                },
                "the marker ends the pump loudly"
            );
            let (opcode, payload) = read_server_frame(&mut client_stream).await;
            assert_eq!(opcode, 0x8, "the terminal is a close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::js::WS_PIPE_OVERLOAD_CODE,
                "loud 1011 close"
            );
            assert_eq!(
                &payload[2..],
                cello::js::WS_PIPE_OVERLOAD_REASON.as_bytes(),
                "overload reason"
            );
        });
    }

    /// An inbound dispatch the test drives one frame at a time: each dispatch
    /// waits for a permit, then records the frame and signals entry. Lets a
    /// test park a dispatch (withhold the permit), stage whatever follows on
    /// the socket, and only then release it — proving what the pump did while
    /// the dispatch was parked. Boxed: the closure type is unnameable, so a
    /// nested `impl Future` return is not expressible.
    fn gated_inbound(
        entered: mpsc::UnboundedSender<Vec<u8>>,
        permits: std::sync::Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<()>>>,
        order: std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    ) -> impl FnMut(cello::js::WsIn) -> std::pin::Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
    {
        move |data: cello::js::WsIn| {
            let entered = entered.clone();
            let permits = permits.clone();
            let order = order.clone();
            Box::pin(async move {
                permits
                    .lock()
                    .await
                    .recv()
                    .await
                    .expect("the test drives dispatches");
                let bytes = match &data {
                    cello::js::WsIn::Text(text) => text.clone().into_bytes(),
                    cello::js::WsIn::Binary(bytes) => bytes.clone(),
                };
                order.lock().unwrap().push(bytes.clone());
                entered.send(bytes).expect("the test observes dispatches");
                Ok(())
            })
        }
    }

    /// A peer close pending behind a stuck dispatch ends the pump with the
    /// pending close instead of parking teardown: the blocked pull-queue
    /// flush runs under the progress bound, one interval unrenewed while no
    /// dispatch completes, while ordinary dispatches stay unbounded (see
    /// slow_handler_keeps_socket). Without the bound the pump parks behind
    /// the stuck dispatch forever, so the join below fails before the fix.
    #[test]
    fn stuck_dispatch_with_pending_close_ends_pump() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            // The inbound dispatch never completes: the isolate stopped
            // pulling.
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let mut client = fastwebsockets::WebSocket::after_handshake(
                client_stream,
                fastwebsockets::Role::Client,
            );
            // One data frame parks the stuck dispatch, then the peer close
            // waits behind it — with no bound the pump would park here
            // forever, and the peer would get no close response.
            client
                .write_frame(fastwebsockets::Frame::text(b"stuck".to_vec().into()))
                .await
                .expect("client data");
            client
                .write_frame(fastwebsockets::Frame::close(1000, b"bye"))
                .await
                .expect("peer closes");
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the progress bound must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "bye".to_string(), true),
                    initiator: CloseInitiator::Peer,
                },
                "the pump ends on the pending peer close"
            );
        });
    }

    /// A dispatch that resumes before the bound delivers its queued data
    /// before the pending peer close: the permit-gated handler parks the
    /// first frame while the second and the close stage behind it, then the
    /// test releases it and everything drains in order. Pins the other half
    /// of the peer-close flush: the bound above ends a stuck flush, this
    /// one proves a live flush still delivers before closing.
    #[test]
    fn resumed_dispatch_flushes_before_peer_close() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let (entered_tx, mut entered_rx) = mpsc::unbounded_channel::<Vec<u8>>();
            let (permit_tx, permit_rx) = mpsc::unbounded_channel::<()>();
            let permits = std::sync::Arc::new(tokio::sync::Mutex::new(permit_rx));
            let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                gated_inbound(entered_tx, permits, order.clone()),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (_reader, mut writer) = tokio::io::split(client_stream);
            write_masked_frame(&mut writer, 0x2, b"first")
                .await
                .expect("client data");
            // The first dispatch parks on its withheld permit only after it
            // started: entering proves the pump read and staged it.
            permit_tx.send(()).expect("release the first dispatch");
            let first = tokio::time::timeout(std::time::Duration::from_secs(30), entered_rx.recv())
                .await
                .expect("the first dispatch must start")
                .expect("entered signals");
            assert_eq!(first, b"first", "the first frame dispatches first");
            write_masked_frame(&mut writer, 0x2, b"second")
                .await
                .expect("client data");
            write_masked_frame(&mut writer, 0x8, &[0x03, 0xe8, b'b', b'y', b'e'])
                .await
                .expect("peer closes");
            drop(writer);
            // The second frame and the close stage behind the parked first
            // dispatch; releasing it drains everything in order before the
            // pending close ends the pump.
            permit_tx.send(()).expect("release the second dispatch");
            let second =
                tokio::time::timeout(std::time::Duration::from_secs(30), entered_rx.recv())
                    .await
                    .expect("the second dispatch must start")
                    .expect("entered signals");
            assert_eq!(second, b"second", "queued data flushes before the close");
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the pending close must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "bye".to_string(), true),
                    initiator: CloseInitiator::Peer,
                },
                "the pump ends on the pending peer close, clean"
            );
            assert_eq!(
                *order.lock().unwrap(),
                vec![b"first".to_vec(), b"second".to_vec()],
                "dispatches keep socket order"
            );
        });
    }

    /// An orderly EOF drains staged messages in order before reporting the
    /// transport close: the peer sends A and B then ends its write side
    /// while B's dispatch is parked, so the read-ahead stages B before
    /// observing EOF. The old inline loop dispatched B before reading EOF;
    /// dropping B with the transport close fails the order assertion before
    /// the fix. The drain behind a parked dispatch is bounded by one
    /// unrenewed progress interval — a truncation mid-frame is
    /// indistinguishable from this clean end — so the pump waits for the
    /// in-flight dispatch but not forever (see
    /// truncated_frame_with_stuck_dispatch_ends_transport for the bound
    /// firing).
    #[test]
    fn orderly_eof_drains_staged_in_order() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let (entered_tx, mut entered_rx) = mpsc::unbounded_channel::<Vec<u8>>();
            let (permit_tx, permit_rx) = mpsc::unbounded_channel::<()>();
            let permits = std::sync::Arc::new(tokio::sync::Mutex::new(permit_rx));
            let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                gated_inbound(entered_tx, permits, order.clone()),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let mut client_stream = client_stream;
            write_masked_frame(&mut client_stream, 0x2, b"aaa")
                .await
                .expect("client data");
            // The first dispatch parks on its withheld permit only after it
            // started: entering proves the pump read and staged it.
            permit_tx.send(()).expect("release the first dispatch");
            let first = tokio::time::timeout(std::time::Duration::from_secs(30), entered_rx.recv())
                .await
                .expect("the first dispatch must start")
                .expect("entered signals");
            assert_eq!(first, b"aaa", "the first frame dispatches first");
            // The second frame is already in the duplex buffer behind the
            // first, so the read-ahead must stage it before it can observe
            // the EOF that follows it in stream order. Dropping the whole
            // stream ends the write side: dropping only a split write half
            // would leave the peer open and the pump would never see EOF.
            write_masked_frame(&mut client_stream, 0x2, b"bbb")
                .await
                .expect("client data");
            drop(client_stream);
            // The pump must wait for the drain: B's dispatch is still
            // parked, so a pump that drops the in-flight dispatch with the
            // transport close returns here instead of timing out. Well under
            // the five-second progress bound the EOF drain runs under — the
            // bound firing is truncated_frame's case, not this one's.
            let waited = tokio::time::timeout(std::time::Duration::from_secs(1), &mut pump).await;
            assert!(
                waited.is_err(),
                "the pump must wait for the staged drain, not report the transport close early"
            );
            permit_tx.send(()).expect("release the second dispatch");
            let second =
                tokio::time::timeout(std::time::Duration::from_secs(30), entered_rx.recv())
                    .await
                    .expect("the second dispatch must start")
                    .expect("entered signals");
            assert_eq!(second, b"bbb", "the staged frame dispatches after EOF");
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the drained EOF must end the pump")
                .expect("pump joins");
            assert_eq!(close.initiator, CloseInitiator::Transport);
            assert_eq!(
                close.state,
                (1006, WS_DISCONNECTED_REASON.to_string(), false)
            );
            assert_eq!(
                *order.lock().unwrap(),
                vec![b"aaa".to_vec(), b"bbb".to_vec()],
                "staged messages drain in order before the transport close"
            );
        });
    }

    /// An inbound overload settles the outbound write before attempting the
    /// loud close: the 1 MiB outbound write parks on a client that never
    /// reads, holding the writer mutex, while the inbound flood trips the
    /// cap. The pump retires the write direction first — the settle keeps
    /// the parked send alive — and only then attempts the 1011 at a frame
    /// boundary. Attempting the close on the contended mutex instead would
    /// park behind the stuck write, and dropping the parked send outright
    /// would leave a partial frame ahead of the terminal, so the wire would
    /// carry a truncated frame instead of the intact data plus 1011.
    #[test]
    fn overload_settles_outbound_before_loud_close() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the parked send
            // would retire the write direction before the flood lands.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let data = vec![7u8; 1024 * 1024];
            _outbound
                .send(cello::js::WsOut::Binary(data.clone()))
                .expect("stage frame");
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let (mut reader, mut writer) = tokio::io::split(client_stream);
            // Twenty megabytes into a dispatch that never runs: the pump
            // stages past the cap and reports the overload. The sender stops
            // on error: the pump stops reading once it reports the flood.
            let sender = tokio::spawn(async move {
                for _ in 0..20 {
                    let chunk = vec![0u8; 1024 * 1024];
                    if write_masked_frame(&mut writer, 0x2, &chunk).await.is_err() {
                        break;
                    }
                }
            });
            // The outbound 1 MiB parks at once — the client never reads — and
            // the flood trips the cap behind it. Only once the test starts
            // reading does the settle complete the parked send whole: the
            // two seconds comfortably clear the read loop but stay well under
            // the five-second progress bound the settle waits out.
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            // The parked data drains first, intact, then the loud close: a
            // dropped send would leave a partial frame here, and a close
            // attempted on the contended mutex would have timed out instead.
            // Under a deadline of its own: a regressed pump that never drains
            // must fail rather than stall the test run.
            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the parked data must drain");
            assert_eq!(opcode, 0x2, "the parked data drains, not a terminal");
            assert_eq!(payload, data, "the drained frame is intact");
            let (opcode, payload) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                read_server_frame(&mut reader),
            )
            .await
            .expect("the loud close must arrive");
            assert_eq!(opcode, 0x8, "the terminal is a close frame");
            assert_eq!(
                u16::from_be_bytes([payload[0], payload[1]]),
                cello::js::WS_PIPE_OVERLOAD_CODE,
                "loud 1011 close"
            );
            assert_eq!(
                &payload[2..],
                cello::js::WS_PIPE_OVERLOAD_REASON.as_bytes(),
                "overload reason"
            );
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the flood must end the pump")
                .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (
                        cello::js::WS_PIPE_OVERLOAD_CODE,
                        cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                        false,
                    ),
                    initiator: CloseInitiator::Application,
                },
                "the pump reports the application-sent 1011"
            );
            sender.abort();
        });
    }

    /// A test stream whose writes the test gates: while the gate is closed
    /// every write parks forever. Every write attempt is recorded by the
    /// length of the buffer it presents, so a test can abandon a data write
    /// mid-frame — the pump's own progress bound drops it — and then tell
    /// whether the pump attempts any further frame: the data frame's head
    /// polls and the terminal close present different lengths. Counting
    /// attempts cannot tell them apart: each re-poll of the parked write
    /// future presents the head again. Parking forever without a wake is
    /// legal: the parked future is only ever dropped.
    #[derive(Clone)]
    struct Gate {
        open: std::sync::Arc<std::sync::atomic::AtomicBool>,
        attempts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        bytes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        lengths: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    }
    impl Gate {
        fn closed() -> Self {
            Self {
                open: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
                attempts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                bytes: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                lengths: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            }
        }
        fn open(&self) {
            self.open.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        fn attempts(&self) -> usize {
            self.attempts.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn bytes(&self) -> usize {
            self.bytes.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn lengths(&self) -> Vec<usize> {
            self.lengths.lock().expect("gate lengths").clone()
        }
    }
    struct GateStream {
        gate: Gate,
    }
    impl tokio::io::AsyncRead for GateStream {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            _buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            // The read parks: these tests end the pump through the write
            // direction, so an instant EOF must not win the race and report
            // a transport end the test never staged.
            std::task::Poll::Pending
        }
    }
    /// A test stream with a gated write side and a live read side: writes
    /// park while the gate is closed (exactly like `GateStream`), while
    /// reads come from a duplex the test feeds. Lets a test park an outbound
    /// write holding the pump's writer lock and only then deliver the peer's
    /// close — proving what the pump reports when its reply can never cross,
    /// or what wins when a trip marker is still queued — with no timing
    /// involved: the parked write is observed through the gate's attempt
    /// count, and the peer close is written only after it parks.
    struct ScriptedStream {
        gate: Gate,
        reader: tokio::io::DuplexStream,
    }
    impl tokio::io::AsyncRead for ScriptedStream {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            context: &mut std::task::Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().reader).poll_read(context, buffer)
        }
    }
    impl tokio::io::AsyncWrite for ScriptedStream {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            buffer: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            use std::sync::atomic::Ordering::SeqCst;
            self.gate.attempts.fetch_add(1, SeqCst);
            self.gate
                .lengths
                .lock()
                .expect("gate lengths")
                .push(buffer.len());
            if self.gate.open.load(SeqCst) {
                self.gate.bytes.fetch_add(buffer.len(), SeqCst);
                std::task::Poll::Ready(Ok(buffer.len()))
            } else {
                std::task::Poll::Pending
            }
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    impl tokio::io::AsyncWrite for GateStream {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            buffer: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            use std::sync::atomic::Ordering::SeqCst;
            self.gate.attempts.fetch_add(1, SeqCst);
            self.gate
                .lengths
                .lock()
                .expect("gate lengths")
                .push(buffer.len());
            if self.gate.open.load(SeqCst) {
                self.gate.bytes.fetch_add(buffer.len(), SeqCst);
                std::task::Poll::Ready(Ok(buffer.len()))
            } else {
                std::task::Poll::Pending
            }
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    /// A write cancelled while it holds the writer must poison before it
    /// unlocks: task A parks mid-write holding the mutex while spinners race
    /// for the lock, then A is dropped. Every spinner must observe the
    /// poison instead of writing after the partial frame. Spinners do not
    /// wait to be woken — they loop on `try_lock`, so one is already running
    /// on another worker inside the unlock-to-store gap and would slip
    /// through a poison-after-unlock order. Reversing the drop order lets a
    /// spinner complete its frame, and this fails before the fix.
    #[test]
    fn cancelled_write_poison_is_visible_before_unlock() {
        test_runtime().block_on(async {
            for _ in 0..50 {
                let gate = Gate::closed();
                let socket = fastwebsockets::WebSocket::after_handshake(
                    GateStream { gate: gate.clone() },
                    fastwebsockets::Role::Server,
                );
                let (_reader, pump_writer) = split_pump_socket(socket);
                // A acquires the lock and parks mid-write; the gate stays
                // closed so its frame never completes.
                let a_writer = pump_writer.clone();
                let a = tokio::spawn(async move {
                    pump_write_frame(
                        &a_writer,
                        fastwebsockets::Frame::binary(vec![9u8; 1024].into()),
                        None,
                    )
                    .await
                });
                while gate.attempts() == 0 {
                    tokio::task::yield_now().await;
                }
                // Spinners race for the lock A holds, mirroring the re-check
                // every pump write runs under the lock: first to acquire
                // after A drops wins the unlock-to-store gap.
                let mut spinners = Vec::new();
                for _ in 0..4 {
                    let spinner = pump_writer.clone();
                    spinners.push(tokio::spawn(async move {
                        loop {
                            // First to acquire after A drops wins the
                            // unlock-to-store gap. The guard drops before
                            // returning: recording the escape is the
                            // assertion, no frame needs to cross.
                            if let Ok(held) = spinner.writer.try_lock() {
                                let poisoned = spinner.poisoned();
                                drop(held);
                                return !poisoned;
                            }
                            tokio::task::yield_now().await;
                        }
                    }));
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                // Dropping A mid-write must poison before the unlock hands
                // the lock to the race.
                a.abort();
                for spinner in spinners {
                    let wrote = tokio::time::timeout(std::time::Duration::from_secs(30), spinner)
                        .await
                        .expect("spinners must finish once A drops")
                        .expect("spinner joins");
                    assert!(!wrote, "a write behind a cancelled one must see the poison");
                }
            }
        });
    }
    /// A data write abandoned mid-frame poisons the writer: the close-flush
    /// bound expires with the frame parked on the closed gate, so the send
    /// is dropped and no terminal may follow it — the peer would read a
    /// terminal as a continuation of the unfinished frame. The gated stream
    /// records every presented buffer length, so a regression that writes
    /// the terminal anyway presents its eight bytes and fails. The abandoned
    /// close is reported unclean: the peer sees a transport drop, not a
    /// handshake.
    #[test]
    fn partial_write_drops_transport_without_terminal() {
        test_runtime().block_on(async {
            let gate = Gate::closed();
            let mut socket = fastwebsockets::WebSocket::after_handshake(
                GateStream { gate: gate.clone() },
                fastwebsockets::Role::Server,
            );
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the flush would
            // retire the write direction instead of reporting the close.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            _outbound
                .send(cello::js::WsOut::Binary(vec![9u8; 64 * 1024]))
                .expect("stage frame");
            _outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            let (close, writer, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                pump_cell_socket(
                    socket,
                    outputs,
                    true,
                    |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                    cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                ),
            )
            .await
            .expect("the flush bound must end the pump");
            assert_eq!(
                close,
                PumpClose {
                    state: (1006, String::new(), false),
                    initiator: CloseInitiator::Application,
                },
                "an abandoned close reports the abnormal closure the peer sees"
            );
            assert!(writer.poisoned(), "the abandoned write poisons the writer");
            // The 64 KiB data frame goes out vectored, so every poll of the
            // parked write presents its ten-byte head; a terminal close
            // would present its own eight bytes (two head, two code, four
            // reason) instead. Each re-poll of the parked write presents the
            // head again, so only the lengths — never the count — tell a
            // re-poll from a terminal attempt.
            let lengths = gate.lengths();
            assert!(
                !lengths.is_empty(),
                "the abandoned data write is attempted"
            );
            assert!(
                lengths.iter().all(|&len| len == 10),
                "only the abandoned data head is presented, never the eight-byte terminal: {lengths:?}"
            );
        });
    }
    /// The frame-boundary control for the gated stream: with the gate open
    /// throughout, the data and the close both cross and the pump reports
    /// the clean application close. Proves the gate observes terminal
    /// writes — the attempt count above is not vacuous.
    #[test]
    fn unpoisoned_close_at_frame_boundary_writes_terminal() {
        test_runtime().block_on(async {
            let gate = Gate::closed();
            gate.open();
            let mut socket = fastwebsockets::WebSocket::after_handshake(
                GateStream { gate: gate.clone() },
                fastwebsockets::Role::Server,
            );
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the flush would
            // retire the write direction instead of reporting the close.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let data = vec![9u8; 1024];
            _outbound
                .send(cello::js::WsOut::Binary(data.clone()))
                .expect("stage frame");
            _outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            let (close, writer, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                pump_cell_socket(
                    socket,
                    outputs,
                    true,
                    |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                    cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                ),
            )
            .await
            .expect("the queued close must end the pump");
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "done".to_string(), true),
                    initiator: CloseInitiator::Application,
                },
                "a close that reaches the wire reports clean"
            );
            assert!(!writer.poisoned(), "nothing was abandoned");
            assert_eq!(
                gate.attempts(),
                2,
                "the data and the terminal are both attempted"
            );
            // The 1 KiB binary frame (two-byte head, sixteen-bit length)
            // plus the terminal close frame all cross intact.
            assert_eq!(
                gate.bytes(),
                4 + data.len() + 2 + 2 + "done".len(),
                "both frames cross whole"
            );
        });
    }
    /// A close write that times out is an abnormal closure: the gate stays
    /// closed so the terminal never completes, and the pump must report
    /// 1006 / unclean instead of the clean close the application queued.
    /// Reporting the queued close anyway (the pre-fix behavior) fails the
    /// close assertion below.
    #[test]
    fn timed_out_close_reports_unclean() {
        test_runtime().block_on(async {
            let gate = Gate::closed();
            let mut socket = fastwebsockets::WebSocket::after_handshake(
                GateStream { gate: gate.clone() },
                fastwebsockets::Role::Server,
            );
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the write would
            // retire the direction instead of reporting the close.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            _outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            let (close, writer, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                pump_cell_socket(
                    socket,
                    outputs,
                    true,
                    |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                    cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
                ),
            )
            .await
            .expect("the close bound must end the pump");
            assert_eq!(
                close,
                PumpClose {
                    state: (1006, String::new(), false),
                    initiator: CloseInitiator::Application,
                },
                "a close that never reaches the wire reports unclean"
            );
            assert!(writer.poisoned(), "the timed-out write poisons the writer");
        });
    }
    /// A truncated frame must take the Transport path: one data frame parks
    /// its dispatch forever — a full pull queue — then the peer ends
    /// mid-frame and drops. The parser reports `UnexpectedEOF` for a clean
    /// end and a truncation alike, so the EOF drain runs under the same
    /// progress bound as the peer-close flush: it ends Transport instead of
    /// hanging the pump behind the stuck dispatch. Without the bound the
    /// join below times out and this fails before the fix.
    #[test]
    fn truncated_frame_with_stuck_dispatch_ends_transport() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            let mut client_stream = client_stream;
            write_masked_frame(&mut client_stream, 0x2, b"stuck")
                .await
                .expect("client data");
            // A binary head claiming ten payload bytes with only three
            // behind the mask, then EOF: a frame truncated mid-payload.
            {
                use tokio::io::AsyncWriteExt;
                let mask = [0x12u8, 0x34, 0x56, 0x78];
                client_stream
                    .write_all(&[0x82, 0x8A])
                    .await
                    .expect("truncated head");
                client_stream
                    .write_all(&mask)
                    .await
                    .expect("truncated mask");
                let payload = [0u8, 1, 2]
                    .into_iter()
                    .enumerate()
                    .map(|(index, byte)| byte ^ mask[index % mask.len()])
                    .collect::<Vec<_>>();
                client_stream
                    .write_all(&payload)
                    .await
                    .expect("truncated payload");
            }
            drop(client_stream);
            let (close, _, _, _) = tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                .await
                .expect("the bound must end the pump behind the stuck dispatch")
                .expect("pump joins");
            assert_eq!(close.initiator, CloseInitiator::Transport);
            assert_eq!(
                close.state,
                (1006, WS_DISCONNECTED_REASON.to_string(), false)
            );
        });
    }
    /// An outbound overload is preserved when the read side ends first: a
    /// 1 MiB write parks on a client that never reads, the flood past the
    /// staged cap trips OverLimit while the write settles, and the peer's
    /// close ends the read first. The joined write outcome still reports
    /// the loud 1011 — the peer's clean close must not mask the flood.
    /// Dropping the joined outcome (the pre-fix behavior) reports the
    /// peer's clean close and fails the assertion below.
    #[test]
    fn outbound_overload_survives_read_end_first() {
        test_runtime().block_on(async {
            let (client_stream, server) = tokio::io::duplex(64 * 1024);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the parked send
            // would retire the write direction before the flood lands.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            // One parked megabyte, then past the 16 MiB staged cap: the
            // forwarder detects OverLimit while the first send is still
            // parked and settles it under the progress bound.
            for _ in 0..17 {
                _outbound
                    .send(cello::js::WsOut::Binary(vec![7u8; 1024 * 1024]))
                    .expect("stage frame");
            }
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                true,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            // Let the forwarder trip OverLimit and enter its settle: the
            // seventeen buffered channel sends stage in microseconds, while
            // the parked write settles out the five-second bound. The
            // peer's close below then deterministically ends the read
            // first, while the write is still settling.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let mut client = fastwebsockets::WebSocket::after_handshake(
                client_stream,
                fastwebsockets::Role::Client,
            );
            client
                .write_frame(fastwebsockets::Frame::close(1000, b"bye"))
                .await
                .expect("peer closes");
            let (close, writer, _, _) =
                tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                    .await
                    .expect("the overload must end the pump")
                    .expect("pump joins");
            assert_eq!(
                close,
                PumpClose {
                    state: (
                        cello::js::WS_PIPE_OVERLOAD_CODE,
                        cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                        false,
                    ),
                    initiator: CloseInitiator::Application,
                },
                "the joined write outcome still reports the loud 1011"
            );
            assert!(
                writer.poisoned(),
                "the settled-away parked write poisons the writer"
            );
        });
    }

    /// An `AsyncRead + AsyncWrite` that ends reads at EOF and fails every
    /// write: the closing drain's failed-write path without timing or
    /// duplex-buffer subtleties (a dropped duplex peer still buffers server
    /// writes, so it cannot fail them).
    struct FailingStream;
    impl tokio::io::AsyncRead for FailingStream {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            _buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    impl tokio::io::AsyncWrite for FailingStream {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            _buffer: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "failing stream",
            )))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "failing stream",
            )))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// The closing drain refunds admission charges as it removes data
    /// frames, even when their writes fail: the pump returned the receiver
    /// but not the budget, and a pending output gate can release more frames
    /// after the drain — with the drained bytes still charged, the registry
    /// would refuse the new frames for bytes no longer queued. Removing the
    /// release (the pre-fix behavior) leaves the charge behind, so the
    /// budget assertion fails before the fix. Close and Overload markers
    /// carry no charge.
    #[test]
    fn closing_drain_refunds_removed_frames_on_write_failure() {
        test_runtime().block_on(async {
            // Every write fails fast on the failing stream, so the drain
            // removes one data frame, refunds it, and stops.
            let socket = fastwebsockets::WebSocket::after_handshake(
                FailingStream,
                fastwebsockets::Role::Server,
            );
            let (_reader, pump_writer) = split_pump_socket(socket);
            // A one-frame budget: only the staged frame fits, so a later
            // charge succeeds exactly when the drain refunded it.
            let frame = cello::js::WsOut::Text("one".into());
            let frame_bytes = cello::js::ws_out_bytes(&frame);
            let budget = cello::js::WsPipeBudget::new(frame_bytes);
            let (outbound, mut outputs) = mpsc::unbounded_channel();
            // Charged the way the registry admit path charges it.
            assert!(
                budget.charge(frame_bytes),
                "the test budget admits the staged frame"
            );
            outbound.send(frame).expect("stage frame");
            outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            drop(outbound);
            let handler_sent_close = drain_close_outputs(&pump_writer, &mut outputs, &budget).await;
            assert!(
                !handler_sent_close,
                "the close marker is never reached on a failed drain"
            );
            assert!(
                budget.charge(frame_bytes),
                "the removed frame is refunded even though its write failed"
            );
            // The rest stays queued: the drain stopped at the failed write,
            // leaving the close marker behind the removed data frame.
            assert!(
                matches!(outputs.try_recv(), Ok(cello::js::WsOut::Close(_, _))),
                "the undrained close marker stays queued"
            );
            assert!(
                matches!(
                    outputs.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
                ),
                "nothing else remains queued"
            );
        });
    }

    /// The closing drain refunds everything it removes when the peer reads:
    /// both data frames and the handler's close cross, the handler-sent
    /// close is reported, and no charge is left behind.
    #[test]
    fn closing_drain_refunds_everything_it_removes() {
        test_runtime().block_on(async {
            let (mut client_stream, server) = tokio::io::duplex(64 * 1024);
            let socket =
                fastwebsockets::WebSocket::after_handshake(server, fastwebsockets::Role::Server);
            let (_reader, pump_writer) = split_pump_socket(socket);
            let first = cello::js::WsOut::Text("one".into());
            let second = cello::js::WsOut::Text("two".into());
            // A two-frame budget: a later charge succeeds exactly when the
            // drain refunded everything it removed.
            let budget = cello::js::WsPipeBudget::new(
                cello::js::ws_out_bytes(&first) + cello::js::ws_out_bytes(&second),
            );
            let (outbound, mut outputs) = mpsc::unbounded_channel();
            // Charged the way the registry admit path charges them.
            for frame in [first, second] {
                assert!(
                    budget.charge(cello::js::ws_out_bytes(&frame)),
                    "the test budget admits the staged frame"
                );
                outbound.send(frame).expect("stage frame");
            }
            outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            drop(outbound);
            let handler_sent_close = drain_close_outputs(&pump_writer, &mut outputs, &budget).await;
            assert!(handler_sent_close, "the handler's close marker is reported");
            assert!(
                budget.charge(cello::js::ws_out_bytes(&cello::js::WsOut::Text(
                    "three".into()
                ))),
                "every removed frame is refunded"
            );
            // The frames crossed in order ahead of the terminal.
            for want in ["one", "two"] {
                let (opcode, payload) = read_server_frame(&mut client_stream).await;
                assert_eq!(opcode, 0x1, "data crosses before the close");
                assert_eq!(payload, want.as_bytes(), "frames keep channel order");
            }
            let (opcode, _) = read_server_frame(&mut client_stream).await;
            assert_eq!(opcode, 0x8, "the terminal is a close frame");
        });
    }

    /// A poisoned writer skips the protocol echo: after a possibly partial
    /// write no further frame may follow, so the transport drops instead.
    /// The unpoisoned control proves the echo would otherwise cross.
    #[test]
    fn poisoned_writer_skips_echo() {
        test_runtime().block_on(async {
            use tokio::io::AsyncReadExt;
            for poisoned in [false, true] {
                let (mut client_stream, server) = tokio::io::duplex(64 * 1024);
                let socket = fastwebsockets::WebSocket::after_handshake(
                    server,
                    fastwebsockets::Role::Server,
                );
                let (_reader, pump_writer) = split_pump_socket(socket);
                pump_writer
                    .poisoned
                    .store(poisoned, std::sync::atomic::Ordering::SeqCst);
                // A clean peer close the handler did not answer: the echo
                // would carry the peer's own code back.
                let reply_sent =
                    echo_websocket_close(&pump_writer, &(1000, "bye".to_string(), true), false)
                        .await;
                assert_eq!(
                    reply_sent, !poisoned,
                    "the echo reports whether the reply crossed"
                );
                // Drop the whole server side: dropping only the write half
                // would leave the peer open and the client would never see
                // EOF below.
                drop(_reader);
                drop(pump_writer);
                if poisoned {
                    // No frame, just EOF: the transport drops instead.
                    let mut head = [0u8; 2];
                    let reader = &mut client_stream;
                    let mut filled = 0;
                    let mut eof = false;
                    while filled < head.len() && !eof {
                        match tokio::time::timeout(
                            std::time::Duration::from_secs(30),
                            reader.read(&mut head[filled..]),
                        )
                        .await
                        .expect("the wire read has a deadline")
                        {
                            Ok(0) => eof = true,
                            Ok(n) => filled += n,
                            Err(_) => eof = true,
                        }
                    }
                    assert!(eof, "a poisoned writer sends no echo");
                } else {
                    let (opcode, payload) = read_server_frame(&mut client_stream).await;
                    assert_eq!(opcode, 0x8, "the echo is a close frame");
                    assert_eq!(
                        u16::from_be_bytes([payload[0], payload[1]]),
                        1000,
                        "the echo carries the peer's code"
                    );
                }
            }
        });
    }

    /// A peer close the pump cannot answer is unclean: the outbound data
    /// parks on the closed gate holding the writer, the peer's close ends
    /// the read, and the shutdown settles the parked send out its progress
    /// bound — dropping it mid-frame and poisoning the writer — so the close
    /// reply can never cross. The cell must see `wasClean: false` with the
    /// peer's code and reason, like the 1011 and 1009 application closes.
    /// Reporting the peer's clean close anyway (the pre-fix behavior) fails
    /// the close assertion below. Sequenced through the gate and the duplex,
    /// not the clock: the peer close is written only after the parked write
    /// is observed, and the pump's own bound ends the settle.
    #[test]
    fn peer_close_with_poisoned_writer_reports_unclean() {
        test_runtime().block_on(async {
            let gate = Gate::closed();
            let (mut peer, reader) = tokio::io::duplex(64 * 1024);
            let mut socket = fastwebsockets::WebSocket::after_handshake(
                ScriptedStream {
                    gate: gate.clone(),
                    reader,
                },
                fastwebsockets::Role::Server,
            );
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the parked send
            // would retire the write direction before the peer close lands.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            _outbound
                .send(cello::js::WsOut::Binary(vec![9u8; 64 * 1024]))
                .expect("stage frame");
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES),
            ));
            // The data write parks holding the writer; only then may the
            // peer close arrive, so the settle below always drops a live
            // parked send instead of racing an idle direction.
            while gate.attempts() == 0 {
                tokio::task::yield_now().await;
            }
            write_masked_frame(&mut peer, 0x8, &[0x03, 0xe8, b'b', b'y', b'e'])
                .await
                .expect("peer closes");
            let (close, writer, _, _) =
                tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                    .await
                    .expect("the settle bound must end the pump")
                    .expect("pump joins");
            assert!(
                writer.poisoned(),
                "the settled-away write poisons the writer"
            );
            assert_eq!(
                close,
                PumpClose {
                    state: (1000, "bye".to_string(), false),
                    initiator: CloseInitiator::Peer,
                },
                "a peer close with no reply on the wire reports unclean"
            );
        });
    }

    /// An overload trip still wins when its marker is unread: the outbound
    /// data parks on the closed gate, the cell's close arrives behind it and
    /// pushes the forwarder into its settle — which stops polling the channel
    /// — and the tripped marker queues behind both, still unread when the
    /// peer's close ends the read first and the shutdown retires the
    /// direction. The pump must still end loudly with the 1011 instead of
    /// the peer's clean close. Keeping the clean close (the pre-fix
    /// behavior) fails the close assertion below. Sequenced, not timed: the
    /// channel order puts the marker behind the close, so the forwarder can
    /// only meet the shutdown with the marker still queued.
    #[test]
    fn unread_overload_marker_still_wins_over_peer_close() {
        test_runtime().block_on(async {
            let gate = Gate::closed();
            let (mut peer, reader) = tokio::io::duplex(64 * 1024);
            let mut socket = fastwebsockets::WebSocket::after_handshake(
                ScriptedStream {
                    gate: gate.clone(),
                    reader,
                },
                fastwebsockets::Role::Server,
            );
            socket.set_auto_close(false);
            // Held, not dropped: a channel close racing the parked send
            // would retire the write direction before the trip lands.
            let (_outbound, outputs) = mpsc::unbounded_channel();
            let budget = cello::js::WsPipeBudget::new(ISOLATE_PIPE_MAX_STAGED_BYTES);
            _outbound
                .send(cello::js::WsOut::Binary(vec![9u8; 1024 * 1024]))
                .expect("stage frame");
            let pump = tokio::spawn(pump_cell_socket(
                socket,
                outputs,
                false,
                |_: cello::js::WsIn| std::future::pending::<anyhow::Result<()>>(),
                budget.clone(),
            ));
            // The data write parks holding the writer; the close behind it
            // moves the forwarder into its settle, which no longer polls the
            // channel, so the marker queued after it stays unread.
            while gate.attempts() == 0 {
                tokio::task::yield_now().await;
            }
            _outbound
                .send(cello::js::WsOut::Close(1000, "done".into()))
                .expect("stage close");
            // Mirrors the registry's refusal path: the first refused frame
            // trips the budget and queues the marker behind the admitted
            // data, even though this test admits through the raw channel.
            assert!(budget.trip(), "the test trip records");
            _outbound
                .send(cello::js::WsOut::Overload)
                .expect("stage marker");
            write_masked_frame(&mut peer, 0x8, &[0x03, 0xe8, b'b', b'y', b'e'])
                .await
                .expect("peer closes");
            let (close, writer, _, _) =
                tokio::time::timeout(std::time::Duration::from_secs(30), pump)
                    .await
                    .expect("the settle bound must end the pump")
                    .expect("pump joins");
            assert!(
                writer.poisoned(),
                "the settled-away write poisons the writer"
            );
            assert_eq!(
                close,
                PumpClose {
                    state: (
                        cello::js::WS_PIPE_OVERLOAD_CODE,
                        cello::js::WS_PIPE_OVERLOAD_REASON.to_string(),
                        false,
                    ),
                    initiator: CloseInitiator::Application,
                },
                "the tripped marker still ends the pump loudly"
            );
        });
    }
}
