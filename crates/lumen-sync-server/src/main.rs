use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use clap::Parser;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use lumen_sync_core::{SqliteAuthorityEngine, SyncError, SyncFrame};
use serde_json::json;
use tokio::net::TcpListener;

#[derive(Debug, Parser)]
#[command(
    name = "lumen-sync-server",
    version,
    about = "SQLite WAL authoritative delta-sync server for Lumen Sync."
)]
struct Args {
    /// Path to the SQLite authority database (`:memory:` for ephemeral mode).
    #[arg(long, default_value = "lumen-sync.db")]
    db: PathBuf,
    /// Socket address to bind HTTP sync endpoints (port 0 picks a free port).
    #[arg(long, default_value = "127.0.0.1:4480")]
    listen: SocketAddr,
    /// Maximum tolerated remote HLC drift in milliseconds.
    #[arg(long, default_value_t = 60_000)]
    max_drift_ms: u64,
}

type SharedEngine = Arc<Mutex<SqliteAuthorityEngine>>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let engine = if args.db.as_os_str() == ":memory:" {
        SqliteAuthorityEngine::open_in_memory(1, args.max_drift_ms)?
    } else {
        SqliteAuthorityEngine::open(&args.db, 1, args.max_drift_ms)?
    };
    let listener = TcpListener::bind(args.listen).await?;
    // The bound address (not the requested one) is printed so `--listen 127.0.0.1:0` is usable
    // by test harnesses.
    println!(
        "lumen-sync-server listening on http://{}",
        listener.local_addr()?
    );
    serve(listener, Arc::new(Mutex::new(engine))).await
}

async fn serve(
    listener: TcpListener,
    state: SharedEngine,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let (stream, _) = listener.accept().await?;
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req| {
                let state = Arc::clone(&state);
                async move { handle_request(req, state).await }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });
    }
}

async fn handle_request(
    req: Request<Incoming>,
    state: SharedEngine,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let response = match (req.method(), req.uri().path()) {
        (&Method::GET, "/healthz") => {
            let version = state
                .lock()
                .ok()
                .and_then(|g| g.current_version().ok())
                .unwrap_or(0);
            json_response(
                StatusCode::OK,
                &json!({"ok": true, "serverVersion": version}),
            )
        }
        (&Method::POST, "/v1/sync") => match req.into_body().collect().await {
            Ok(body) => handle_sync_bytes(&body.to_bytes(), &state),
            Err(_) => error_response(StatusCode::BAD_REQUEST, "bad_body", "unreadable body"),
        },
        _ => error_response(StatusCode::NOT_FOUND, "not_found", "no such route"),
    };
    Ok(response)
}

fn handle_sync_bytes(bytes: &[u8], state: &SharedEngine) -> Response<Full<Bytes>> {
    match SyncFrame::decode(bytes) {
        Ok(frame) => process_sync_frame(frame, state),
        Err(err) => sync_error_response(&err),
    }
}

fn process_sync_frame(frame: SyncFrame, state: &SharedEngine) -> Response<Full<Bytes>> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let Ok(mut engine) = state.lock() else {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "poisoned",
            "authority lock poisoned",
        );
    };

    let reply = match frame {
        SyncFrame::Push {
            client_id,
            mutations,
        } => match engine.apply_push(&client_id, &mutations, now_ms) {
            Ok(receipt) => SyncFrame::PushAck { receipt },
            Err(err) => return sync_error_response(&err),
        },
        SyncFrame::PullRequest {
            since_version,
            client_id,
        } => {
            // Version, watermark, and records are read under one lock so the bundle is a
            // consistent snapshot: every mutation acknowledged by `last_mutation_id` is reflected
            // in `records` or in versions the client already holds.
            let snapshot = engine.current_version().and_then(|server_version| {
                Ok(SyncFrame::PullDelta {
                    server_version,
                    last_mutation_id: engine.client_watermark(&client_id)?,
                    records: engine.pull_since(since_version)?,
                })
            });
            match snapshot {
                Ok(delta) => delta,
                Err(err) => return sync_error_response(&err),
            }
        }
        SyncFrame::Ping { sent_at_ms } => SyncFrame::Pong { sent_at_ms },
        // Presence fan-out arrives with the WebSocket transport (ROADMAP milestone 2).
        presence @ SyncFrame::Presence { .. } => presence,
        SyncFrame::PushAck { .. } | SyncFrame::PullDelta { .. } | SyncFrame::Pong { .. } => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "unexpected_frame",
                "server-to-client frame sent to the server",
            );
        }
    };

    match reply.encode() {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/octet-stream")
            .body(Full::new(Bytes::from(bytes)))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))),
        Err(err) => sync_error_response(&err),
    }
}

const fn status_for(err: &SyncError) -> StatusCode {
    match err {
        SyncError::InvalidFrame(_) | SyncError::Json(_) => StatusCode::BAD_REQUEST,
        SyncError::ClockDriftExceeded { .. }
        | SyncError::LogicalOverflow
        | SyncError::InvalidPush(_)
        | SyncError::MutationGap { .. } => StatusCode::UNPROCESSABLE_ENTITY,
        SyncError::CorruptRow(_) | SyncError::UnsupportedSchema { .. } | SyncError::Sqlite(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

fn sync_error_response(err: &SyncError) -> Response<Full<Bytes>> {
    error_response(status_for(err), err.code(), &err.to_string())
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response<Full<Bytes>> {
    json_response(status, &json!({"code": code, "message": message}))
}

fn json_response(status: StatusCode, body: &serde_json::Value) -> Response<Full<Bytes>> {
    let bytes = serde_json::to_vec(body).unwrap_or_default();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(bytes)))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

#[cfg(test)]
mod tests {
    use lumen_sync_core::{Hlc, MutationEnvelope};

    use super::*;

    fn shared() -> SharedEngine {
        Arc::new(Mutex::new(
            SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("engine"),
        ))
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis() as u64
    }

    fn mutation(client: &str, id: u64, body: &str) -> MutationEnvelope {
        MutationEnvelope {
            client_id: client.to_owned(),
            mutation_id: id,
            table: "notes".to_owned(),
            row_id: format!("n{id}"),
            hlc: Hlc::new(now_ms(), 0, 2),
            patch: Some(json!({ "body": body })),
        }
    }

    async fn body_bytes(resp: Response<Full<Bytes>>) -> Bytes {
        resp.into_body().collect().await.expect("body").to_bytes()
    }

    async fn decode(resp: Response<Full<Bytes>>) -> SyncFrame {
        assert_eq!(resp.status(), StatusCode::OK);
        SyncFrame::decode(&body_bytes(resp).await).expect("frame")
    }

    async fn error_code(resp: Response<Full<Bytes>>) -> (StatusCode, String) {
        let status = resp.status();
        let body: serde_json::Value =
            serde_json::from_slice(&body_bytes(resp).await).expect("json");
        (status, body["code"].as_str().expect("code").to_owned())
    }

    #[tokio::test]
    async fn push_then_pull_returns_acked_watermark_and_records() {
        let state = shared();
        let ack = decode(process_sync_frame(
            SyncFrame::Push {
                client_id: "c1".to_owned(),
                mutations: vec![mutation("c1", 1, "hello edge")],
            },
            &state,
        ))
        .await;
        let SyncFrame::PushAck { receipt } = ack else {
            panic!("expected PushAck, got {ack:?}");
        };
        assert_eq!(receipt.applied_count, 1);
        assert_eq!(receipt.last_mutation_id, 1);

        let delta = decode(process_sync_frame(
            SyncFrame::PullRequest {
                since_version: 0,
                client_id: "c1".to_owned(),
            },
            &state,
        ))
        .await;
        let SyncFrame::PullDelta {
            server_version,
            last_mutation_id,
            records,
        } = delta
        else {
            panic!("expected PullDelta, got {delta:?}");
        };
        assert_eq!(server_version, 1);
        assert_eq!(last_mutation_id, 1);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].data, json!({"body": "hello edge"}));
    }

    #[tokio::test]
    async fn push_errors_map_to_stable_codes() {
        let state = shared();
        let foreign = process_sync_frame(
            SyncFrame::Push {
                client_id: "c1".to_owned(),
                mutations: vec![mutation("intruder", 1, "x")],
            },
            &state,
        );
        assert_eq!(
            error_code(foreign).await,
            (StatusCode::UNPROCESSABLE_ENTITY, "invalid_push".to_owned())
        );

        let empty_client = process_sync_frame(
            SyncFrame::Push {
                client_id: String::new(),
                mutations: vec![],
            },
            &state,
        );
        assert_eq!(
            error_code(empty_client).await,
            (StatusCode::UNPROCESSABLE_ENTITY, "invalid_push".to_owned())
        );

        let gap = process_sync_frame(
            SyncFrame::Push {
                client_id: "c1".to_owned(),
                mutations: vec![mutation("c1", 2, "skipped one")],
            },
            &state,
        );
        assert_eq!(
            error_code(gap).await,
            (StatusCode::UNPROCESSABLE_ENTITY, "mutation_gap".to_owned())
        );

        let mut rogue = mutation("c1", 1, "future");
        rogue.hlc = Hlc::new(now_ms() + 3_600_000, 0, 2);
        let drift = process_sync_frame(
            SyncFrame::Push {
                client_id: "c1".to_owned(),
                mutations: vec![rogue],
            },
            &state,
        );
        assert_eq!(
            error_code(drift).await,
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "clock_drift_exceeded".to_owned()
            )
        );

        let corrupt = handle_sync_bytes(b"LS\x01\x01\x00\x00\x00\x02{}", &state);
        assert_eq!(
            error_code(corrupt).await,
            (StatusCode::BAD_REQUEST, "invalid_json".to_owned())
        );

        let backwards = process_sync_frame(SyncFrame::Pong { sent_at_ms: 1 }, &state);
        assert_eq!(
            error_code(backwards).await,
            (StatusCode::BAD_REQUEST, "unexpected_frame".to_owned())
        );

        let watermark = state.lock().expect("lock").client_watermark("c1");
        assert_eq!(watermark.expect("mark"), 0);
    }

    #[tokio::test]
    async fn ping_is_answered_with_pong() {
        let state = shared();
        let pong = decode(process_sync_frame(
            SyncFrame::Ping { sent_at_ms: 42 },
            &state,
        ))
        .await;
        assert_eq!(pong, SyncFrame::Pong { sent_at_ms: 42 });
    }
}
