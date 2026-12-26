//! In-process tests of the HTTP and WebSocket transports, driven over real sockets.

mod common;

use std::io::Read as _;
use std::time::Duration;

use common::{
    Received, TOKEN, assert_silent, mutation, post_frame, raw_http, read_reply, recv, recv_any,
    recv_close, send, start, start_with, subscribe, try_ws_connect, ws_connect,
};
use lumen_sync_core::{Hlc, MutationEnvelope, PresenceState, SqliteAuthorityEngine, SyncFrame};
use lumen_sync_server::ServerConfig;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

fn presence(client: &str, room: &str, x: i32) -> SyncFrame {
    SyncFrame::Presence {
        state: PresenceState {
            room: room.to_owned(),
            client_id: client.to_owned(),
            cursor_x: x,
            cursor_y: 0,
            selection_id: None,
            left: false,
        },
    }
}

fn push(client: &str, ids: std::ops::RangeInclusive<u64>) -> SyncFrame {
    SyncFrame::Push {
        client_id: client.to_owned(),
        mutations: ids
            .map(|id| mutation(client, id, &format!("{client}-r{id}")))
            .collect(),
        authority_id: None,
    }
}

fn delta_rows(frame: &SyncFrame) -> (u64, u64, Vec<String>, bool) {
    let SyncFrame::PullDelta {
        server_version,
        last_mutation_id,
        records,
        has_more,
        ..
    } = frame
    else {
        panic!("expected pullDelta, got {frame:?}");
    };
    (
        *server_version,
        *last_mutation_id,
        records.iter().map(|r| r.row_id.clone()).collect(),
        *has_more,
    )
}

#[tokio::test]
async fn http_rejects_unauthorized_foreign_oversized_and_slow_requests() {
    let server = start(ServerConfig {
        auth_token: Some(TOKEN.to_owned()),
        cors_origins: vec!["https://app.example".to_owned()],
        max_body_bytes: 2_048,
        body_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    })
    .await;
    let addr = server.addr;
    let auth = format!("Authorization: Bearer {TOKEN}\r\n");
    let ping = SyncFrame::Ping { sent_at_ms: 7 };

    let anonymous = post_frame(addr, &ping, "").await;
    assert_eq!(
        (anonymous.status, anonymous.code()),
        (401, "unauthorized".to_owned())
    );
    assert_eq!(anonymous.header("www-authenticate"), Some("Bearer"));

    let ok = post_frame(addr, &ping, &auth).await;
    assert_eq!(ok.frame(), SyncFrame::Pong { sent_at_ms: 7 });

    let foreign = post_frame(
        addr,
        &ping,
        &format!("{auth}Origin: https://evil.example\r\n"),
    )
    .await;
    assert_eq!(
        (foreign.status, foreign.code()),
        (403, "origin_not_allowed".to_owned())
    );

    let allowed = post_frame(
        addr,
        &ping,
        &format!("{auth}Origin: https://app.example\r\n"),
    )
    .await;
    assert_eq!(allowed.status, 200);
    assert_eq!(
        allowed.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert!(allowed.head.to_ascii_lowercase().contains("vary: origin"));

    let preflight = raw_http(
        addr,
        b"OPTIONS /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\nOrigin: https://app.example\r\nAccess-Control-Request-Method: POST\r\n\r\n",
    )
    .await;
    assert_eq!(preflight.status, 204);
    assert_eq!(
        preflight.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert!(
        preflight
            .header("access-control-allow-headers")
            .is_some_and(|h| h.contains("authorization"))
    );
    let foreign_preflight = raw_http(
        addr,
        b"OPTIONS /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\nOrigin: https://evil.example\r\n\r\n",
    )
    .await;
    assert_eq!(foreign_preflight.status, 403);

    let text = raw_http(
        addr,
        format!("POST /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{auth}Content-Type: text/plain\r\nContent-Length: 2\r\n\r\nhi").as_bytes(),
    )
    .await;
    assert_eq!(
        (text.status, text.code()),
        (415, "unsupported_media_type".to_owned())
    );

    let declared = raw_http(
        addr,
        format!("POST /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{auth}Content-Type: application/octet-stream\r\nContent-Length: 4096\r\n\r\n").as_bytes(),
    )
    .await;
    assert_eq!(
        (declared.status, declared.code()),
        (413, "payload_too_large".to_owned())
    );

    let mut chunked = format!("POST /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{auth}Content-Type: application/octet-stream\r\nTransfer-Encoding: chunked\r\n\r\nbb8\r\n").into_bytes();
    chunked.extend(std::iter::repeat_n(b'x', 3_000));
    chunked.extend_from_slice(b"\r\n0\r\n\r\n");
    let streamed = raw_http(addr, &chunked).await;
    assert_eq!(
        (streamed.status, streamed.code()),
        (413, "payload_too_large".to_owned())
    );

    // Headers promise 100 bytes, only 10 arrive: the body timeout answers instead of waiting.
    let mut slow = TcpStream::connect(addr).await.expect("connect");
    slow.write_all(format!("POST /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{auth}Content-Type: application/octet-stream\r\nContent-Length: 100\r\n\r\n0123456789").as_bytes())
        .await
        .expect("write");
    let timed_out = read_reply(&mut slow).await.expect("reply");
    assert_eq!(
        (timed_out.status, timed_out.code()),
        (408, "body_timeout".to_owned())
    );

    let wrong_method = raw_http(
        addr,
        format!("GET /v1/sync HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{auth}\r\n").as_bytes(),
    )
    .await;
    assert_eq!(wrong_method.status, 405);
    let missing = raw_http(
        addr,
        b"GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(missing.status, 404);
    let health = raw_http(
        addr,
        b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(health.status, 200, "health checks need no token");
}

#[tokio::test]
async fn websocket_streams_deltas_from_any_transport_and_fans_presence_out_per_room() {
    let server = start(ServerConfig::default()).await;
    let addr = server.addr;
    let mut a = ws_connect(addr, &[]).await;
    let mut b = ws_connect(addr, &[]).await;
    let mut c = ws_connect(addr, &[]).await;

    for (ws, client) in [(&mut a, "a"), (&mut b, "b"), (&mut c, "c")] {
        send(ws, &subscribe(client, 0)).await;
        assert_eq!(delta_rows(&recv(ws).await), (0, 0, vec![], false));
    }

    // Presence: sending to a room joins it; frames reach the other members only. A ping round
    // trip after each join proves the session processed it before the next step.
    for (ws, client, room) in [(&mut b, "b", "board-1"), (&mut c, "c", "board-2")] {
        send(ws, &presence(client, room, 1)).await;
        send(ws, &SyncFrame::Ping { sent_at_ms: 0 }).await;
        assert_eq!(recv(ws).await, SyncFrame::Pong { sent_at_ms: 0 });
    }
    send(&mut a, &presence("a", "board-1", 42)).await;
    let SyncFrame::Presence { state } = recv(&mut b).await else {
        panic!("expected presence");
    };
    assert_eq!((state.client_id.as_str(), state.cursor_x), ("a", 42));
    // `a` may still receive `b`'s announcement if its own join was processed before that event
    // reached its session (presence is ephemeral, so either is fine), but never its own.
    send(&mut a, &SyncFrame::Ping { sent_at_ms: 1 }).await;
    loop {
        match recv(&mut a).await {
            SyncFrame::Pong { sent_at_ms: 1 } => break,
            SyncFrame::Presence { state } => assert_eq!(state.client_id, "b"),
            other => panic!("unexpected {other:?}"),
        }
    }

    // A push over the socket: ack, then the delta it produced, to the pusher and every
    // subscriber. Nobody received presence they should not have.
    send(&mut a, &push("a", 1..=2)).await;
    let SyncFrame::PushAck { receipt } = recv(&mut a).await else {
        panic!("expected pushAck");
    };
    assert_eq!(receipt.applied_count, 2);
    assert_eq!(
        delta_rows(&recv(&mut a).await),
        (2, 2, vec!["a-r1".into(), "a-r2".into()], false)
    );
    assert_eq!(
        delta_rows(&recv(&mut b).await),
        (2, 0, vec!["a-r1".into(), "a-r2".into()], false)
    );
    assert_eq!(
        delta_rows(&recv(&mut c).await),
        (2, 0, vec!["a-r1".into(), "a-r2".into()], false)
    );

    // A push over HTTP wakes the sockets too.
    let ack = post_frame(addr, &push("d", 1..=1), "").await;
    assert!(matches!(ack.frame(), SyncFrame::PushAck { .. }));
    assert_eq!(
        delta_rows(&recv(&mut a).await),
        (3, 2, vec!["d-r1".into()], false)
    );
    assert_eq!(delta_rows(&recv(&mut b).await).2, vec!["d-r1".to_owned()]);

    // Pings are answered in order with everything else.
    send(&mut a, &SyncFrame::Ping { sent_at_ms: 99 }).await;
    assert_eq!(recv(&mut a).await, SyncFrame::Pong { sent_at_ms: 99 });
    assert_eq!(delta_rows(&recv(&mut c).await).2, vec!["d-r1".to_owned()]);
    // `c` is in another room: it never saw `a`'s presence, and `a` never saw its own.
    assert_silent(&mut c, Duration::from_millis(100)).await;

    // Whoever leaves the room, or closes its last session, is gone at once.
    let mut leaving = presence("b", "board-1", 0);
    if let SyncFrame::Presence { state } = &mut leaving {
        state.left = true;
    }
    send(&mut b, &leaving).await;
    let gone = |frame| match frame {
        SyncFrame::Presence { state } => (state.client_id, state.left),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(gone(recv(&mut a).await), ("b".to_owned(), true));
    send(&mut c, &presence("c", "board-1", 1)).await;
    assert_eq!(gone(recv(&mut a).await), ("c".to_owned(), false));
    drop(c);
    assert_eq!(gone(recv(&mut a).await), ("c".to_owned(), true));
    assert_silent(&mut b, Duration::from_millis(100)).await;
}

#[tokio::test]
async fn websocket_pages_catch_up_and_retires_only_on_the_last_page() {
    let server = start(ServerConfig {
        max_pull_records: 2,
        ..ServerConfig::default()
    })
    .await;
    assert!(matches!(
        post_frame(server.addr, &push("w", 1..=5), "").await.frame(),
        SyncFrame::PushAck { .. }
    ));

    let mut ws = ws_connect(server.addr, &[]).await;
    send(&mut ws, &subscribe("w", 0)).await;
    let first = delta_rows(&recv(&mut ws).await);
    assert_eq!(first, (2, 5, vec!["w-r1".into(), "w-r2".into()], true));

    // A partial page waits for the replica, whatever is committed meanwhile. Other frames are
    // answered in between.
    post_frame(server.addr, &push("other", 1..=1), "").await;
    send(&mut ws, &SyncFrame::Ping { sent_at_ms: 3 }).await;
    assert_eq!(recv(&mut ws).await, SyncFrame::Pong { sent_at_ms: 3 });
    assert_silent(&mut ws, Duration::from_millis(100)).await;

    send(&mut ws, &subscribe("w", 2)).await;
    let second = delta_rows(&recv(&mut ws).await);
    assert_eq!(second, (4, 5, vec!["w-r3".into(), "w-r4".into()], true));
    send(&mut ws, &subscribe("w", 4)).await;
    let last = delta_rows(&recv(&mut ws).await);
    assert_eq!(last, (6, 5, vec!["w-r5".into(), "other-r1".into()], false));

    // Caught up: commits stream in without being asked for.
    post_frame(server.addr, &push("other", 2..=2), "").await;
    let live = delta_rows(&recv(&mut ws).await);
    assert_eq!(live, (7, 5, vec!["other-r2".into()], false));

    // A retry changes nothing and sends nothing beyond its ack.
    send(&mut ws, &push("w", 1..=5)).await;
    let SyncFrame::PushAck { receipt } = recv(&mut ws).await else {
        panic!("expected pushAck");
    };
    assert_eq!((receipt.applied_count, receipt.deduplicated_count), (0, 5));
    assert_silent(&mut ws, Duration::from_millis(100)).await;
}

#[tokio::test]
async fn large_replies_are_compressed_for_callers_that_accept_it() {
    let server = start(ServerConfig::default()).await;
    let pushed = post_frame(server.addr, &push("w", 1..=100), "").await;
    assert_eq!(
        pushed.header("content-encoding"),
        None,
        "small replies are not"
    );

    let pull = subscribe("r", 0);
    let plain = post_frame(server.addr, &pull, "").await;
    assert_eq!(plain.header("content-encoding"), None);
    let zipped = post_frame(server.addr, &pull, "Accept-Encoding: gzip, br\r\n").await;
    assert_eq!(zipped.header("content-encoding"), Some("gzip"));
    assert_eq!(zipped.header("vary"), Some("Accept-Encoding"));
    assert!(zipped.body.len() * 4 < plain.body.len());
    let mut body = Vec::new();
    flate2::read::GzDecoder::new(&zipped.body[..])
        .read_to_end(&mut body)
        .expect("gzip");
    let unzipped = SyncFrame::decode(&body).expect("frame");
    assert_eq!(delta_rows(&unzipped), delta_rows(&plain.frame()));
}

/// One slow commit must not hold up every session that only reads.
#[tokio::test]
async fn pulls_do_not_wait_for_a_push() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("a.db");
    let engine = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("engine");
    let server = start_with(engine, ServerConfig::default()).await;
    let addr = server.addr;
    post_frame(addr, &push("w", 1..=1), "").await;

    // Another process holds the write lock, so the next push has to wait.
    let other = rusqlite::Connection::open(&path).expect("open");
    other.execute_batch("BEGIN IMMEDIATE").expect("lock");
    let waiting = tokio::spawn(async move { post_frame(addr, &push("w", 2..=2), "").await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let pulls = (0..32).map(|i| {
        tokio::spawn(async move { post_frame(addr, &subscribe(&format!("r{i}"), 0), "").await })
    });
    for pull in pulls.collect::<Vec<_>>() {
        let page = pull.await.expect("task").frame();
        assert_eq!(delta_rows(&page).2, ["w-r1"]);
    }
    assert!(!waiting.is_finished());

    other.execute_batch("COMMIT").expect("unlock");
    assert_eq!(waiting.await.expect("task").status, 200);
    let page = post_frame(addr, &subscribe("r", 0), "").await.frame();
    assert_eq!(delta_rows(&page).2, ["w-r1", "w-r2"]);
}

#[tokio::test]
async fn websocket_reports_client_errors_and_closes_on_protocol_violations() {
    let server = start(ServerConfig::default()).await;
    let mut ws = ws_connect(server.addr, &[]).await;
    send(&mut ws, &subscribe("e", 0)).await;
    recv(&mut ws).await;

    // A rejected push is reported and the session stays usable.
    send(&mut ws, &push("e", 3..=3)).await;
    assert!(matches!(recv(&mut ws).await, SyncFrame::Error { code, .. } if code == "mutation_gap"));
    send(
        &mut ws,
        &SyncFrame::PullRequest {
            since_version: 50,
            client_id: "e".into(),
            shape: None,
        },
    )
    .await;
    assert!(
        matches!(recv(&mut ws).await, SyncFrame::Error { code, .. } if code == "version_ahead")
    );
    send(&mut ws, &SyncFrame::Pong { sent_at_ms: 1 }).await;
    assert!(
        matches!(recv(&mut ws).await, SyncFrame::Error { code, .. } if code == "unexpected_frame")
    );
    send(&mut ws, &SyncFrame::Ping { sent_at_ms: 5 }).await;
    assert_eq!(recv(&mut ws).await, SyncFrame::Pong { sent_at_ms: 5 });

    // Speaking for another client is a policy violation.
    send(&mut ws, &push("someone-else", 1..=1)).await;
    assert!(
        matches!(recv(&mut ws).await, SyncFrame::Error { code, .. } if code == "session_bound")
    );
    assert_eq!(
        recv_close(&mut ws).await.map(|f| f.code),
        Some(CloseCode::Policy)
    );

    let mut text = ws_connect(server.addr, &[]).await;
    futures_util::SinkExt::send(&mut text, Message::text("hello"))
        .await
        .expect("send");
    assert!(
        matches!(recv(&mut text).await, SyncFrame::Error { code, .. } if code == "invalid_frame")
    );
    assert_eq!(
        recv_close(&mut text).await.map(|f| f.code),
        Some(CloseCode::Unsupported)
    );

    let mut garbage = ws_connect(server.addr, &[]).await;
    futures_util::SinkExt::send(
        &mut garbage,
        Message::binary(b"LS\x01\x01\x00\x00\x00\x02{}".to_vec()),
    )
    .await
    .expect("send");
    assert!(
        matches!(recv(&mut garbage).await, SyncFrame::Error { code, .. } if code == "invalid_json")
    );
    assert_eq!(
        recv_close(&mut garbage).await.map(|f| f.code),
        Some(CloseCode::Protocol)
    );
}

#[tokio::test]
async fn websocket_upgrade_checks_token_origin_and_subprotocol() {
    let server = start(ServerConfig {
        auth_token: Some(TOKEN.to_owned()),
        ..ServerConfig::default()
    })
    .await;
    let addr = server.addr;
    let protocols = format!("lumen-sync.v1, lumen-sync.bearer.{TOKEN}");

    let anonymous = try_ws_connect(addr, &[]).await.expect_err("token required");
    assert!(anonymous.to_string().contains("401"), "{anonymous}");
    let wrong = try_ws_connect(
        addr,
        &[(
            "sec-websocket-protocol",
            "lumen-sync.v1, lumen-sync.bearer.wrong-token-0000000",
        )],
    )
    .await
    .expect_err("wrong token");
    assert!(wrong.to_string().contains("401"), "{wrong}");
    let foreign = try_ws_connect(
        addr,
        &[
            ("sec-websocket-protocol", &protocols),
            ("origin", "https://evil.example"),
        ],
    )
    .await
    .expect_err("cross-site hijack");
    assert!(foreign.to_string().contains("403"), "{foreign}");

    // The echoed subprotocol is the protocol name, never the token.
    let mut request =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(format!(
            "ws://{addr}/v1/ws"
        ))
        .expect("request");
    request
        .headers_mut()
        .insert("sec-websocket-protocol", protocols.parse().expect("header"));
    let (mut ws, response) = tokio_tungstenite::connect_async(request)
        .await
        .expect("authorized");
    assert_eq!(
        response.headers()["sec-websocket-protocol"],
        "lumen-sync.v1"
    );
    send(&mut ws, &SyncFrame::Ping { sent_at_ms: 1 }).await;
    assert_eq!(recv(&mut ws).await, SyncFrame::Pong { sent_at_ms: 1 });

    let bearer = format!("Bearer {TOKEN}");
    let mut header_auth = ws_connect(addr, &[("authorization", &bearer)]).await;
    send(&mut header_auth, &SyncFrame::Ping { sent_at_ms: 2 }).await;
    assert_eq!(
        recv(&mut header_auth).await,
        SyncFrame::Pong { sent_at_ms: 2 }
    );
}

#[tokio::test]
async fn connection_limit_counts_websocket_sessions_until_they_end() {
    let server = start(ServerConfig {
        max_connections: 1,
        ..ServerConfig::default()
    })
    .await;
    let mut ws = ws_connect(server.addr, &[]).await;
    send(&mut ws, &SyncFrame::Ping { sent_at_ms: 1 }).await;
    recv(&mut ws).await;

    let mut excess = TcpStream::connect(server.addr).await.expect("tcp accept");
    excess
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .ok();
    assert!(
        read_reply(&mut excess).await.is_none(),
        "excess connection must be closed unanswered"
    );

    drop(ws);
    // The permit is released once the session task notices the closed socket.
    let mut answered = false;
    for _ in 0..50 {
        let mut probe = TcpStream::connect(server.addr).await.expect("connect");
        probe
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .ok();
        if read_reply(&mut probe)
            .await
            .is_some_and(|r| r.status == 200)
        {
            answered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(answered, "permit was not released after the session ended");
}

#[tokio::test]
async fn idle_sessions_time_out_and_shutdown_says_going_away() {
    let server = start(ServerConfig {
        ws_idle_timeout: Duration::from_millis(150),
        shutdown_grace: Duration::from_secs(2),
        ..ServerConfig::default()
    })
    .await;
    let mut idle = ws_connect(server.addr, &[]).await;
    let close = recv_close(&mut idle).await.expect("close frame");
    assert_eq!(
        (close.code, close.reason.as_str()),
        (CloseCode::Away, "idle timeout")
    );

    let mut busy = ws_connect(server.addr, &[]).await;
    send(&mut busy, &SyncFrame::Ping { sent_at_ms: 1 }).await;
    recv(&mut busy).await;
    server.stop.send(true).expect("stop");
    match recv_any(&mut busy).await {
        Received::Closed(Some(frame)) => {
            assert_eq!(
                (frame.code, frame.reason.as_str()),
                (CloseCode::Away, "server shutting down")
            );
        }
        other => panic!(
            "expected a close frame, got {}",
            matches!(other, Received::Frame(_))
        ),
    }
    tokio::time::timeout(Duration::from_secs(3), server.task)
        .await
        .expect("serve returns after draining")
        .expect("join")
        .expect("serve");
    assert!(
        TcpStream::connect(server.addr).await.is_err(),
        "listener is closed"
    );
}

/// `(authority_id, compacted_through, row ids)` of a page.
fn page_identity(frame: &SyncFrame) -> (String, u64, Vec<String>) {
    let SyncFrame::PullDelta {
        authority_id,
        compacted_through,
        records,
        ..
    } = frame
    else {
        panic!("expected pullDelta, got {frame:?}");
    };
    (
        authority_id.clone(),
        *compacted_through,
        records.iter().map(|r| r.row_id.clone()).collect(),
    )
}

fn delete(client: &str, id: u64, row: &str) -> MutationEnvelope {
    MutationEnvelope {
        patch: None,
        hlc: Hlc::new(common::now_ms(), 1, 2),
        ..mutation(client, id, row)
    }
}

#[tokio::test]
async fn replicas_learn_the_authority_identity_and_compaction_horizon() {
    let server = start(ServerConfig::default()).await;
    let id = server.app.authority().authority_id().to_owned();
    let health = raw_http(
        server.addr,
        b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    let body: serde_json::Value = serde_json::from_slice(&health.body).expect("json");
    assert_eq!(body["authorityId"], id.as_str());

    let mut ws = ws_connect(server.addr, &[]).await;
    send(&mut ws, &subscribe("r", 0)).await;
    assert_eq!(page_identity(&recv(&mut ws).await), (id.clone(), 0, vec![]));

    // A push addressed to another authority is refused before storage; the session survives.
    send(
        &mut ws,
        &SyncFrame::Push {
            client_id: "r".to_owned(),
            mutations: vec![mutation("r", 1, "a")],
            authority_id: Some("0123456789abcdef0123456789abcdef".to_owned()),
        },
    )
    .await;
    let SyncFrame::Error { code, .. } = recv(&mut ws).await else {
        panic!("expected error");
    };
    assert_eq!(code, "authority_mismatch");
    assert_eq!(server.app.authority().current_version().expect("v"), 0);

    send(
        &mut ws,
        &SyncFrame::Push {
            client_id: "r".to_owned(),
            mutations: vec![
                mutation("r", 1, "a"),
                mutation("r", 2, "b"),
                delete("r", 3, "a"),
            ],
            authority_id: Some(id.clone()),
        },
    )
    .await;
    assert!(matches!(recv(&mut ws).await, SyncFrame::PushAck { .. }));
    assert_eq!(
        page_identity(&recv(&mut ws).await),
        (id.clone(), 0, vec!["b".into()])
    );

    // Purge the tombstone of `a` (version 3); fresh replicas no longer see it.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let compaction = server
        .app
        .authority()
        .compact(Duration::ZERO)
        .await
        .expect("compact");
    assert_eq!((compaction.purged, compaction.compacted_through), (1, 3));
    let fresh = post_frame(server.addr, &subscribe("fresh", 0), "")
        .await
        .frame();
    assert_eq!(page_identity(&fresh), (id, 3, vec!["b".into()]));
}

#[tokio::test]
async fn tombstones_are_compacted_on_a_schedule_when_retention_is_set() {
    let server = start(ServerConfig {
        tombstone_retention: Some(Duration::ZERO),
        compaction_interval: Duration::from_millis(20),
        ..ServerConfig::default()
    })
    .await;
    let frame = SyncFrame::Push {
        client_id: "s".to_owned(),
        mutations: vec![mutation("s", 1, "x"), delete("s", 2, "x")],
        authority_id: None,
    };
    assert!(matches!(
        post_frame(server.addr, &frame, "").await.frame(),
        SyncFrame::PushAck { .. }
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let page = post_frame(server.addr, &subscribe("s", 0), "")
            .await
            .frame();
        let (_, horizon, rows) = page_identity(&page);
        if horizon == 2 {
            assert!(rows.is_empty(), "the purged tombstone is gone");
            break;
        }
        assert!(std::time::Instant::now() < deadline, "compaction never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
