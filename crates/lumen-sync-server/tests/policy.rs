//! Identities and per-session views over HTTP and WebSocket.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{assert_silent, mutation, now_ms, post_frame, recv, send, ws_connect};
use lumen_sync_core::{
    Audience, Condition, Decision, Op, Policy, Principal, Shape, SqliteAuthorityEngine, SyncFrame,
    TableShape, Write,
};
use lumen_sync_server::{App, ServerConfig, WS_PROTOCOL, serve};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Rows named after a subject belong to it.
struct ByRowName;

impl Policy for ByRowName {
    fn revision(&self) -> &'static str {
        "1"
    }

    fn authorize(&self, principal: &Principal, write: &Write<'_>) -> Decision {
        if principal.subject.as_deref() == Some(write.row_id) {
            Decision::Accept
        } else {
            Decision::Reject("not yours".to_owned())
        }
    }

    fn audience(&self, _: &str, row_id: &str, _: &Map<String, Value>) -> Audience {
        Audience::scopes([row_id])
    }
}

async fn start() -> (std::net::SocketAddr, watch::Sender<bool>) {
    let engine = SqliteAuthorityEngine::open_in_memory(1, 60_000)
        .expect("engine")
        .with_policy(Arc::new(ByRowName));
    let authenticate = |token: Option<&str>| token.map(Principal::new);
    let app = App::with_authenticator(engine, ServerConfig::default(), authenticate).expect("app");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, stop_rx) = watch::channel(false);
    tokio::spawn(serve(listener, app, stop_rx));
    (addr, stop)
}

fn push(client: &str, id: u64, row: &str) -> SyncFrame {
    SyncFrame::Push {
        client_id: client.to_owned(),
        mutations: vec![mutation(client, id, row)],
        authority_id: None,
    }
}

fn pull(client: &str, shape: Option<Shape>) -> SyncFrame {
    SyncFrame::PullRequest {
        since_version: 0,
        client_id: client.to_owned(),
        shape,
    }
}

async fn post(addr: std::net::SocketAddr, subject: &str, frame: &SyncFrame) -> common::HttpReply {
    let header = format!("Authorization: Bearer {subject}\r\n");
    post_frame(addr, frame, &header).await
}

#[tokio::test]
async fn http_requests_act_as_their_token_and_nobody_else() {
    let (addr, _stop) = start().await;
    let anonymous = post_frame(addr, &pull("c", None), "").await;
    assert_eq!(
        (anonymous.status, anonymous.code()),
        (401, "unauthorized".to_owned())
    );

    let SyncFrame::PushAck { receipt } = post(addr, "alice", &push("a1", 1, "alice")).await.frame()
    else {
        panic!("expected an ack");
    };
    assert_eq!((receipt.applied_count, receipt.rejections.len()), (1, 0));
    let SyncFrame::PushAck { receipt } = post(addr, "bob", &push("b1", 1, "alice")).await.frame()
    else {
        panic!("expected an ack");
    };
    assert_eq!((receipt.applied_count, receipt.last_mutation_id), (0, 1));
    assert_eq!(receipt.rejections[0].reason, "not yours");

    let stolen = post(addr, "bob", &push("a1", 2, "bob")).await;
    assert_eq!(
        (stolen.status, stolen.code()),
        (403, "client_forbidden".to_owned())
    );

    for (subject, client, rows) in [("alice", "a1", 1), ("bob", "b1", 0)] {
        let SyncFrame::PullDelta { records, .. } =
            post(addr, subject, &pull(client, None)).await.frame()
        else {
            panic!("expected a page");
        };
        assert_eq!(records.len(), rows, "{subject}");
    }
}

#[tokio::test]
async fn sessions_stream_only_what_their_identity_and_shape_select() {
    let (addr, _stop) = start().await;
    let subscribe = async |subject: &str, shape| {
        let offer = format!("{WS_PROTOCOL}, lumen-sync.bearer.{subject}");
        let mut ws = ws_connect(addr, &[("sec-websocket-protocol", &offer)]).await;
        send(&mut ws, &pull(&format!("ws-{subject}"), shape)).await;
        assert!(matches!(recv(&mut ws).await, SyncFrame::PullDelta { .. }));
        ws
    };
    let not_named_x = Shape {
        tables: vec![TableShape {
            table: "notes".to_owned(),
            r#where: vec![Condition {
                field: "body".to_owned(),
                op: Op::Ne,
                value: json!("x"),
            }],
        }],
    };
    let mut alice = subscribe("alice", Some(not_named_x)).await;
    let mut bob = subscribe("bob", None).await;

    post(addr, "alice", &push("http-a", 1, "alice")).await;
    let SyncFrame::PullDelta { records, .. } = recv(&mut alice).await else {
        panic!("expected a page");
    };
    assert_eq!((records.len(), records[0].deleted), (1, false));

    // The row leaves Alice's shape, and is never mentioned to Bob.
    let mut renamed = mutation("http-a", 2, "alice");
    renamed.hlc.wall_ms = now_ms() + 1;
    renamed.patch = Some(json!({"body": "x"}));
    let frame = SyncFrame::Push {
        client_id: "http-a".to_owned(),
        mutations: vec![renamed],
        authority_id: None,
    };
    post(addr, "alice", &frame).await;
    let SyncFrame::PullDelta { records, .. } = recv(&mut alice).await else {
        panic!("expected a page");
    };
    assert_eq!((records.len(), records[0].deleted), (1, true));
    assert_silent(&mut bob, Duration::from_millis(150)).await;

    // A refused write still answers with a page, which retires it.
    send(&mut bob, &push("ws-bob", 1, "alice")).await;
    assert!(matches!(
        recv(&mut bob).await,
        SyncFrame::PushAck { receipt } if receipt.rejections.len() == 1
    ));
    assert!(matches!(
        recv(&mut bob).await,
        SyncFrame::PullDelta { last_mutation_id: 1, records, .. } if records.is_empty()
    ));
}

#[test]
fn a_shared_token_and_an_authenticator_exclude_each_other() {
    let engine = SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("engine");
    let config = ServerConfig {
        auth_token: Some("integration-token-0123456789".to_owned()),
        ..ServerConfig::default()
    };
    let everyone = |_: Option<&str>| Some(Principal::anonymous());
    assert!(App::with_authenticator(engine, config, everyone).is_err());
}
