//! Process-level behavior of the `lumen-sync-server` binary.
#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{mutation, post_frame, recv, recv_close, send, ws_connect};
use lumen_sync_core::{SqliteAuthorityEngine, SyncFrame};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

#[tokio::test]
async fn sigterm_closes_sessions_checkpoints_the_wal_and_exits_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("authority.db");
    let mut child = Command::new(env!("CARGO_BIN_EXE_lumen-sync-server"))
        .args(["--listen", "127.0.0.1:0", "--db"])
        .arg(&db)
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

    let push = SyncFrame::Push {
        client_id: "bin".to_owned(),
        mutations: vec![mutation("bin", 1, "r1")],
    };
    assert!(matches!(
        post_frame(addr, &push, "").await.frame(),
        SyncFrame::PushAck { .. }
    ));
    let mut ws = ws_connect(addr, &[]).await;
    send(&mut ws, &SyncFrame::Ping { sent_at_ms: 1 }).await;
    recv(&mut ws).await;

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
}
