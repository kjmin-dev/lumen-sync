//! Process-level behavior of the `lumen-sync-server` binary.
#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::{mutation, post_frame, recv, recv_close, send, ws_connect};
use lumen_sync_core::{SqliteAuthorityEngine, SyncFrame};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

/// Starts the binary on a free port and returns it with the address it printed.
fn spawn_server(db: &Path, extra: &[&str]) -> (Child, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_lumen-sync-server"))
        .args(["--listen", "127.0.0.1:0", "--db"])
        .arg(db)
        .args(extra)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn server");
    let mut line = String::new();
    BufReader::new(child.stdout.take().expect("stdout"))
        .read_line(&mut line)
        .expect("listening line");
    let addr: SocketAddr = line
        .trim()
        .rsplit("http://")
        .next()
        .and_then(|a| a.parse().ok())
        .unwrap_or_else(|| panic!("unexpected startup line {line:?}"));
    (child, addr)
}

async fn healthz(addr: SocketAddr) -> serde_json::Value {
    let health = common::raw_http(
        addr,
        b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    serde_json::from_slice(&health.body).expect("health json")
}

#[tokio::test]
async fn sigterm_closes_sessions_checkpoints_the_wal_and_exits_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("authority.db");
    let (mut child, addr) = spawn_server(&db, &[]);

    let push = SyncFrame::Push {
        client_id: "bin".to_owned(),
        mutations: vec![mutation("bin", 1, "r1")],
        authority_id: None,
    };
    assert!(matches!(
        post_frame(addr, &push, "").await.frame(),
        SyncFrame::PushAck { .. }
    ));
    let mut ws = ws_connect(addr, &[]).await;
    send(&mut ws, &SyncFrame::Ping { sent_at_ms: 1 }).await;
    recv(&mut ws).await;

    let body = healthz(addr).await;
    let authority_id = body["authorityId"]
        .as_str()
        .expect("authorityId")
        .to_owned();

    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("kill");
    assert!(status.success());
    assert_eq!(
        recv_close(&mut ws).await.map(|frame| frame.code),
        Some(CloseCode::Away)
    );

    let deadline = Instant::now() + Duration::from_secs(10);
    let exit = loop {
        if let Some(exit) = child.try_wait().expect("wait") {
            break exit;
        }
        assert!(
            Instant::now() < deadline,
            "server did not exit after SIGTERM"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(exit.success(), "exit status {exit}");

    let wal = dir.path().join("authority.db-wal");
    let wal_len = std::fs::metadata(&wal).map_or(0, |m| m.len());
    assert_eq!(wal_len, 0, "WAL should be checkpointed on shutdown");
    let reopened = SqliteAuthorityEngine::open(&db, 1, 60_000).expect("reopen");
    assert_eq!(reopened.current_version().expect("version"), 1);
    assert_eq!(
        reopened.authority_id(),
        authority_id,
        "the identity survives restarts"
    );
}

#[tokio::test]
async fn rotate_authority_id_gives_a_restored_database_a_new_identity() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("authority.db");
    let original = {
        let mut engine = SqliteAuthorityEngine::open(&db, 1, 60_000).expect("open");
        engine
            .apply_push("c1", &[mutation("c1", 1, "r1")], common::now_ms())
            .expect("push");
        engine.authority_id().to_owned()
    };

    let (mut child, addr) = spawn_server(&db, &["--rotate-authority-id"]);
    let body = healthz(addr).await;
    child.kill().expect("kill");
    child.wait().expect("wait");

    let rotated = body["authorityId"].as_str().expect("authorityId");
    assert_ne!(rotated, original);
    assert_eq!(body["serverVersion"], 1, "rows and versions are kept");
    let reopened = SqliteAuthorityEngine::open(&db, 1, 60_000).expect("reopen");
    assert_eq!(reopened.authority_id(), rotated);
}
