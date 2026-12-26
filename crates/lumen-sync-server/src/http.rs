use std::convert::Infallible;
use std::io::Write as _;
use std::sync::Arc;
use std::time::Instant;

use flate2::Compression;
use flate2::write::GzEncoder;
use http::header::{self, HeaderValue};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use lumen_sync_core::{Principal, SyncFrame};
use serde_json::json;
use tokio::net::TcpStream;
use tracing::{debug, error, info};

use crate::error::ApiError;
use crate::{App, ConnContext, frame_kind, ws};

pub(crate) type Body = Full<Bytes>;

pub(crate) async fn serve_connection(stream: TcpStream, app: Arc<App>, ctx: ConnContext) {
    let mut shutdown = ctx.shutdown.clone();
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(app.config.header_timeout);
    let svc_ctx = ctx.clone();
    let svc = service_fn(move |req| {
        let app = Arc::clone(&app);
        let ctx = svc_ctx.clone();
        async move { Ok::<_, Infallible>(handle(req, app, ctx).await) }
    });
    let conn = builder
        .serve_connection(TokioIo::new(stream), svc)
        .with_upgrades();
    tokio::pin!(conn);
    let result = tokio::select! {
        result = conn.as_mut() => result,
        () = crate::stopped(&mut shutdown) => {
            // Finish the in-flight request, then close instead of keeping the connection alive.
            conn.as_mut().graceful_shutdown();
            conn.await
        }
    };
    if let Err(err) = result {
        debug!(peer = %ctx.peer, %err, "connection ended with an error");
    }
}

async fn handle(req: Request<Incoming>, app: Arc<App>, ctx: ConnContext) -> Response<Body> {
    let started = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let cors = app.config.cors_allow_origin(req.headers());

    let mut response = route(req, &app, &ctx)
        .await
        .unwrap_or_else(|err| error_response(&err));
    if let Some(origin) = cors {
        let headers = response.headers_mut();
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        headers.append(header::VARY, HeaderValue::from_static("Origin"));
    }

    let status = response.status().as_u16();
    let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
    let peer = ctx.peer;
    if response.status().is_server_error() {
        error!(%method, path, status, elapsed_ms, %peer, "request failed");
    } else if response.status().is_client_error() {
        info!(%method, path, status, elapsed_ms, %peer, "request rejected");
    } else {
        debug!(%method, path, status, elapsed_ms, %peer, "request served");
    }
    response
}

async fn route(
    req: Request<Incoming>,
    app: &Arc<App>,
    ctx: &ConnContext,
) -> Result<Response<Body>, ApiError> {
    let path = req.uri().path();
    match (req.method(), path) {
        (&Method::GET, "/healthz") => {
            let version = app.authority.current_version()?;
            Ok(json_response(
                StatusCode::OK,
                &json!({
                    "ok": true,
                    "serverVersion": version,
                    "authorityId": app.authority.authority_id(),
                }),
            ))
        }
        (&Method::OPTIONS, "/v1/sync" | "/v1/ws") => preflight(req.headers(), app),
        (_, "/v1/sync" | "/v1/ws") => {
            let principal = Arc::new(guard(req.headers(), app)?);
            match (req.method(), path) {
                (&Method::POST, "/v1/sync") => sync_over_http(req, app, principal).await,
                (&Method::GET, "/v1/ws") => ws::upgrade(req, app, ctx, principal),
                _ => Err(ApiError::new(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "method_not_allowed",
                    "use POST /v1/sync or GET /v1/ws",
                )),
            }
        }
        _ => Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "not_found",
            "no such route",
        )),
    }
}

/// Origin and identity checks shared by `/v1/sync` and `/v1/ws`.
fn guard(headers: &HeaderMap, app: &App) -> Result<Principal, ApiError> {
    if !app.config.origin_allowed(headers) {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "origin_not_allowed",
            "origin is not allowed; pass it to --cors-origin",
        ));
    }
    app.authenticate(headers).ok_or_else(|| {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
        )
    })
}

fn preflight(headers: &HeaderMap, app: &App) -> Result<Response<Body>, ApiError> {
    if app.config.cors_allow_origin(headers).is_none() {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "origin_not_allowed",
            "origin is not allowed; pass it to --cors-origin",
        ));
    }
    let mut response = Response::new(Body::default());
    *response.status_mut() = StatusCode::NO_CONTENT;
    let out = response.headers_mut();
    out.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, OPTIONS"),
    );
    out.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("authorization, content-type"),
    );
    out.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        HeaderValue::from_static("600"),
    );
    Ok(response)
}

async fn sync_over_http(
    req: Request<Incoming>,
    app: &App,
    principal: Arc<Principal>,
) -> Result<Response<Body>, ApiError> {
    let headers = req.headers();
    let gzip = accepts_gzip(headers);
    // Requiring the binary content type forces a CORS preflight for browser callers, so a
    // cross-site `no-cors` POST cannot reach the authority.
    let binary = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/octet-stream"));
    if !binary {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
            "send LS frames as application/octet-stream",
        ));
    }
    let max = app.config.max_body_bytes;
    let too_large = || {
        ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            format!("request body exceeds {max} bytes"),
        )
    };
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|len| len > max as u64) {
        return Err(too_large());
    }

    let body = Limited::new(req.into_body(), max);
    let bytes = match tokio::time::timeout(app.config.body_timeout, body.collect()).await {
        Err(_) => {
            return Err(ApiError::new(
                StatusCode::REQUEST_TIMEOUT,
                "body_timeout",
                "request body was not received in time",
            ));
        }
        Ok(Err(err)) if err.downcast_ref::<LengthLimitError>().is_some() => {
            return Err(too_large());
        }
        Ok(Err(_)) => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_body",
                "unreadable body",
            ));
        }
        Ok(Ok(collected)) => collected.to_bytes(),
    };

    let frame = SyncFrame::decode(&bytes)?;
    let reply = exchange(frame, app, principal).await?;
    binary_response(reply.encode()?, gzip).await
}

/// Replies below this are sent as they are: they fit one packet either way.
const MIN_COMPRESSED_BYTES: usize = 1_024;

fn accepts_gzip(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|coding| {
            let mut parts = coding.split(';').map(str::trim);
            let named = parts.next().is_some_and(|n| n.eq_ignore_ascii_case("gzip"));
            let refused = parts.any(|p| {
                p.strip_prefix("q=")
                    .and_then(|q| q.parse::<f32>().ok())
                    .is_some_and(|q| q <= 0.0)
            });
            named && !refused
        })
}

/// Pages repeat table, field, and key names in every record, so even the fastest level shrinks
/// them several times over.
fn compress(bytes: &[u8]) -> std::io::Result<Vec<u8>> {
    let sink = Vec::with_capacity(bytes.len() / 4);
    let mut encoder = GzEncoder::new(sink, Compression::fast());
    encoder.write_all(bytes)?;
    encoder.finish()
}

/// One request frame in, one reply frame out (the HTTP binding of `docs/design.md` §4).
pub(crate) async fn exchange(
    frame: SyncFrame,
    app: &App,
    principal: Arc<Principal>,
) -> Result<SyncFrame, ApiError> {
    match frame {
        SyncFrame::Push {
            client_id,
            mutations,
            authority_id,
        } => Ok(SyncFrame::PushAck {
            receipt: app
                .authority
                .push(principal, client_id, mutations, authority_id)
                .await?,
        }),
        SyncFrame::PullRequest {
            since_version,
            client_id,
            shape,
        } => Ok(app
            .authority
            .pull(principal, client_id, since_version, shape.map(Arc::new))
            .await?
            .into()),
        SyncFrame::Ping { sent_at_ms } => Ok(SyncFrame::Pong { sent_at_ms }),
        SyncFrame::Presence { state } => {
            // Fanned out to WebSocket sessions in the room and echoed to the HTTP caller.
            app.validate_presence(&state)?;
            app.presence.publish(None, state.clone())?;
            Ok(SyncFrame::Presence { state })
        }
        other @ (SyncFrame::PushAck { .. }
        | SyncFrame::PullDelta { .. }
        | SyncFrame::Pong { .. }
        | SyncFrame::Error { .. }) => Err(ApiError::unexpected_frame(frame_kind(&other))),
    }
}

pub(crate) fn error_response(err: &ApiError) -> Response<Body> {
    let mut response = json_response(
        err.status,
        &json!({"code": err.code, "message": err.message}),
    );
    if err.status == StatusCode::UNAUTHORIZED {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    response
}

async fn binary_response(bytes: Vec<u8>, gzip: bool) -> Result<Response<Body>, ApiError> {
    let gzip = gzip && bytes.len() >= MIN_COMPRESSED_BYTES;
    let bytes = if gzip {
        let failed = |err: String| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                format!("compression failed: {err}"),
            )
        };
        tokio::task::spawn_blocking(move || compress(&bytes))
            .await
            .map_err(|err| failed(err.to_string()))?
            .map_err(|err| failed(err.to_string()))?
    } else {
        bytes
    };
    let mut response = Response::new(Body::new(Bytes::from(bytes)));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.append(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    if gzip {
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    Ok(response)
}

fn json_response(status: StatusCode, body: &serde_json::Value) -> Response<Body> {
    let bytes = serde_json::to_vec(body).unwrap_or_default();
    let mut response = Response::new(Body::new(Bytes::from(bytes)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use lumen_sync_core::{Hlc, MutationEnvelope, SqliteAuthorityEngine};

    use super::*;
    use crate::ServerConfig;

    async fn exchange(frame: SyncFrame, app: &App) -> Result<SyncFrame, ApiError> {
        super::exchange(frame, app, Arc::new(Principal::anonymous())).await
    }

    fn app() -> Arc<App> {
        let engine = SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("engine");
        App::new(
            engine,
            ServerConfig {
                max_pull_records: 2,
                ..ServerConfig::default()
            },
        )
        .expect("app")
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

    fn push(client: &str, mutations: Vec<MutationEnvelope>) -> SyncFrame {
        SyncFrame::Push {
            client_id: client.to_owned(),
            mutations,
            authority_id: None,
        }
    }

    fn pull(client: &str, since_version: u64) -> SyncFrame {
        SyncFrame::PullRequest {
            since_version,
            client_id: client.to_owned(),
            shape: None,
        }
    }

    #[test]
    fn gzip_is_used_only_when_the_caller_takes_it() {
        let accepts = |value: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(value));
            accepts_gzip(&headers)
        };
        assert!(accepts("gzip") && accepts("br, GZIP;q=0.5, zstd"));
        assert!(!accepts("br") && !accepts("gzip;q=0") && !accepts("x-gzip"));
        assert!(!accepts_gzip(&HeaderMap::new()));
    }

    #[tokio::test]
    async fn push_then_paged_pull_retires_only_on_the_last_page() {
        let app = app();
        let ack = exchange(
            push(
                "c1",
                (1..=3).map(|id| mutation("c1", id, "hello")).collect(),
            ),
            &app,
        )
        .await
        .expect("push");
        let SyncFrame::PushAck { receipt } = ack else {
            panic!("expected PushAck, got {ack:?}");
        };
        assert_eq!((receipt.applied_count, receipt.server_version), (3, 3));

        let first = exchange(pull("c1", 0), &app).await.expect("page 1");
        let SyncFrame::PullDelta {
            server_version,
            records,
            has_more,
            ..
        } = first
        else {
            panic!("expected PullDelta, got {first:?}");
        };
        assert_eq!((server_version, records.len(), has_more), (2, 2, true));

        let last = exchange(pull("c1", 2), &app).await.expect("page 2");
        assert!(matches!(
            last,
            SyncFrame::PullDelta {
                server_version: 3,
                last_mutation_id: 3,
                has_more: false,
                ref records,
                ref authority_id,
                compacted_through: 0,
                ..
            } if records.len() == 1 && authority_id == app.authority.authority_id()
        ));
    }

    #[tokio::test]
    async fn rejections_carry_stable_codes_and_change_nothing() {
        let app = app();
        let cases = [
            (
                push("c1", vec![mutation("intruder", 1, "x")]),
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_push",
            ),
            (
                push("c1", vec![mutation("c1", 2, "skipped one")]),
                StatusCode::UNPROCESSABLE_ENTITY,
                "mutation_gap",
            ),
            (pull("c1", 5), StatusCode::CONFLICT, "version_ahead"),
            (
                SyncFrame::Push {
                    client_id: "c1".to_owned(),
                    mutations: vec![mutation("c1", 1, "elsewhere")],
                    authority_id: Some("another-authority".to_owned()),
                },
                StatusCode::CONFLICT,
                "authority_mismatch",
            ),
            (
                SyncFrame::Pong { sent_at_ms: 1 },
                StatusCode::BAD_REQUEST,
                "unexpected_frame",
            ),
            (
                SyncFrame::Error {
                    code: "x".to_owned(),
                    message: "y".to_owned(),
                },
                StatusCode::BAD_REQUEST,
                "unexpected_frame",
            ),
        ];
        for (frame, status, code) in cases {
            let err = exchange(frame, &app).await.expect_err(code);
            assert_eq!((err.status, err.code), (status, code), "{}", err.message);
        }
        let mut rogue = mutation("c1", 1, "future");
        rogue.hlc = Hlc::new(now_ms() + 3_600_000, 0, 2);
        let err = exchange(push("c1", vec![rogue]), &app)
            .await
            .expect_err("drift");
        assert_eq!(err.code, "clock_drift_exceeded");
        assert_eq!(app.authority.current_version().expect("version"), 0);
    }

    #[tokio::test]
    async fn ping_is_answered_with_pong_and_pushes_notify_subscribers() {
        let app = app();
        let pong = exchange(SyncFrame::Ping { sent_at_ms: 42 }, &app)
            .await
            .expect("pong");
        assert_eq!(pong, SyncFrame::Pong { sent_at_ms: 42 });

        let mut versions = app.authority.subscribe();
        exchange(push("c1", vec![mutation("c1", 1, "x")]), &app)
            .await
            .expect("push");
        assert!(versions.has_changed().expect("open"));
        assert_eq!(*versions.borrow_and_update(), 1);
        // A pure retry changes nothing and wakes nobody.
        exchange(push("c1", vec![mutation("c1", 1, "x")]), &app)
            .await
            .expect("retry");
        assert!(!versions.has_changed().expect("open"));
    }
}
