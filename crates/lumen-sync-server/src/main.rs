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
use lumen_sync_core::{SqliteAuthorityEngine, SyncFrame};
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
    /// Socket address to bind HTTP sync endpoints.
    #[arg(long, default_value = "127.0.0.1:4480")]
    listen: SocketAddr,
    /// Maximum tolerated remote HLC drift in milliseconds.
    #[arg(long, default_value_t = 60_000)]
    max_drift_ms: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let engine = if args.db.as_os_str() == ":memory:" {
        SqliteAuthorityEngine::open_in_memory(1, args.max_drift_ms)?
    } else {
        SqliteAuthorityEngine::open(&args.db, 1, args.max_drift_ms)?
    };
    let shared = Arc::new(Mutex::new(engine));
    let listener = TcpListener::bind(args.listen).await?;
    println!("lumen-sync-server listening on http://{}", args.listen);

    loop {
        let (stream, _) = listener.accept().await?;
        let state = Arc::clone(&shared);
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
    state: Arc<Mutex<SqliteAuthorityEngine>>,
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
        (&Method::POST, "/v1/sync") => {
            let collected = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(_) => {
                    return Ok(json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({"error": "bad_body"}),
                    ));
                }
            };
            let frame = match SyncFrame::decode(&collected) {
                Ok(f) => f,
                Err(err) => {
                    return Ok(json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({"error": err.to_string()}),
                    ));
                }
            };
            process_sync_frame(frame, &state)
        }
        _ => json_response(StatusCode::NOT_FOUND, &json!({"error": "not_found"})),
    };
    Ok(response)
}

fn process_sync_frame(
    frame: SyncFrame,
    state: &Arc<Mutex<SqliteAuthorityEngine>>,
) -> Response<Full<Bytes>> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let Ok(mut engine) = state.lock() else {
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "poisoned"}),
        );
    };

    let reply = match frame {
        SyncFrame::Push { mutations } => {
            let client_id = mutations
                .first()
                .map_or_else(|| "anonymous".to_owned(), |m| m.client_id.clone());
            match engine.apply_push(&client_id, &mutations, now_ms) {
                Ok(receipt) => SyncFrame::PushAck { receipt },
                Err(err) => {
                    return json_response(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        &json!({"error": err.to_string()}),
                    );
                }
            }
        }
        SyncFrame::PullRequest {
            since_version,
            client_id,
        } => {
            let server_version = engine.current_version().unwrap_or(0);
            let last_mutation_id = engine.client_watermark(&client_id).unwrap_or(0);
            match engine.pull_since(since_version) {
                Ok(records) => SyncFrame::PullDelta {
                    server_version,
                    last_mutation_id,
                    records,
                },
                Err(err) => {
                    return json_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &json!({"error": err.to_string()}),
                    );
                }
            }
        }
        SyncFrame::Ping { sent_at_ms } => SyncFrame::Pong { sent_at_ms },
        other => other,
    };

    match reply.encode() {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/octet-stream")
            .body(Full::new(Bytes::from(bytes)))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))),
        Err(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": err.to_string()}),
        ),
    }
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

    #[test]
    fn frame_push_and_pull_handler_round_trips_against_authority() {
        let state = Arc::new(Mutex::new(
            SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("engine"),
        ));
        let push = SyncFrame::Push {
            mutations: vec![MutationEnvelope {
                client_id: "c1".to_owned(),
                mutation_id: 1,
                table: "notes".to_owned(),
                row_id: "n1".to_owned(),
                hlc: Hlc::new(1_764_590_000_000, 0, 2),
                patch: Some(json!({"body": "hello edge"})),
            }],
        };
        let push_resp = process_sync_frame(push, &state);
        assert_eq!(push_resp.status(), StatusCode::OK);

        let pull_resp = process_sync_frame(
            SyncFrame::PullRequest {
                since_version: 0,
                client_id: "c1".to_owned(),
            },
            &state,
        );
        assert_eq!(pull_resp.status(), StatusCode::OK);
    }
}
