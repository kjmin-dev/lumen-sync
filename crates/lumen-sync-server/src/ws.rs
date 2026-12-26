//! `GET /v1/ws`: one multiplexed WebSocket session per replica (`docs/design.md` §4).
//!
//! The replica subscribes with a `pullRequest`; from then on the session streams `pullDelta`
//! pages whenever a commit (from any transport) raises `server_version`, answers `push` with
//! `pushAck` followed by the deltas it produced, fans `presence` frames out to the other sessions
//! in the same room, and answers `ping` with `pong`. Rejections arrive as `error` frames.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;

use futures_util::stream::SplitSink;
use futures_util::{SinkExt, StreamExt};
use http::header::{self, HeaderValue};
use http::{HeaderMap, Request, Response, StatusCode};
use hyper::body::Incoming;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use lumen_sync_core::{PresenceState, Principal, Shape, SyncFrame};
use tokio::sync::broadcast::error::RecvError;
use tokio::time::{Instant, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};
use tracing::{debug, error, info};

use crate::config::{WS_PROTOCOL, offered_protocols};
use crate::error::ApiError;
use crate::http::Body;
use crate::{App, ConnContext, PresenceEvent, frame_kind};

type Socket = WebSocketStream<TokioIo<Upgraded>>;
type Sink = SplitSink<Socket, Message>;

fn header_has_token(headers: &HeaderMap, name: header::HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case(token))
}

pub(crate) fn upgrade(
    req: Request<Incoming>,
    app: &Arc<App>,
    ctx: &ConnContext,
    principal: Arc<Principal>,
) -> Result<Response<Body>, ApiError> {
    let headers = req.headers();
    if !header_has_token(headers, header::CONNECTION, "upgrade")
        || !header_has_token(headers, header::UPGRADE, "websocket")
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "not_websocket",
            "expected a WebSocket upgrade",
        ));
    }
    if headers
        .get(header::SEC_WEBSOCKET_VERSION)
        .is_none_or(|v| v != "13")
    {
        return Err(ApiError::new(
            StatusCode::UPGRADE_REQUIRED,
            "unsupported_websocket_version",
            "only WebSocket version 13 is supported",
        ));
    }
    let Some(key) = headers.get(header::SEC_WEBSOCKET_KEY) else {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "not_websocket",
            "missing Sec-WebSocket-Key",
        ));
    };
    let accept = derive_accept_key(key.as_bytes());
    let protocols = offered_protocols(headers);
    // Browsers fail the handshake unless one offered subprotocol is echoed back.
    let echo_protocol = !protocols.is_empty();
    if echo_protocol && !protocols.contains(&WS_PROTOCOL) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "unsupported_subprotocol",
            format!("offer the `{WS_PROTOCOL}` subprotocol"),
        ));
    }

    let on_upgrade = hyper::upgrade::on(req);
    let app = Arc::clone(app);
    let ctx = ctx.clone();
    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => {
                let limit = app.config.max_body_bytes;
                let config = WebSocketConfig::default()
                    .max_message_size(Some(limit))
                    .max_frame_size(Some(limit));
                let socket = WebSocketStream::from_raw_socket(
                    TokioIo::new(upgraded),
                    Role::Server,
                    Some(config),
                )
                .await;
                Session::new(app, ctx.peer, principal)
                    .run(socket, &ctx)
                    .await;
            }
            Err(err) => debug!(peer = %ctx.peer, %err, "websocket upgrade failed"),
        }
        // Dropping `ctx` releases the connection permit and the shutdown drain handle.
        drop(ctx);
    });

    let mut response = Response::new(Body::default());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let out = response.headers_mut();
    out.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    out.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    out.insert(
        header::SEC_WEBSOCKET_ACCEPT,
        HeaderValue::from_str(&accept).map_err(|_| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "invalid accept key",
            )
        })?,
    );
    if echo_protocol {
        out.insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(WS_PROTOCOL),
        );
    }
    Ok(response)
}

/// What the session loop does after handling one event.
enum Flow {
    Continue,
    /// Send a close frame, then end.
    Close(CloseCode, &'static str),
    /// The socket is unusable; end without a close frame.
    End,
}

struct Session {
    app: Arc<App>,
    id: u64,
    peer: SocketAddr,
    /// Established at the upgrade, for the whole session.
    principal: Arc<Principal>,
    /// The replica this session speaks for, fixed by its first frame that names one.
    client_id: Option<String>,
    /// Version delivered to the replica; `Some` once it subscribed with `pullRequest`.
    cursor: Option<u64>,
    /// The rows the replica subscribed to.
    shape: Option<Arc<Shape>>,
    /// Watermark delivered on the last complete page, so a push that changed no rows (it lost
    /// every LWW comparison) still reaches the replica and retires its pending mutations.
    delivered_mark: Option<u64>,
    rooms: HashSet<String>,
}

impl Session {
    fn new(app: Arc<App>, peer: SocketAddr, principal: Arc<Principal>) -> Self {
        Self {
            id: app.session_id(),
            app,
            peer,
            principal,
            client_id: None,
            cursor: None,
            shape: None,
            delivered_mark: None,
            rooms: HashSet::new(),
        }
    }

    async fn run(mut self, socket: Socket, ctx: &ConnContext) {
        let (mut sink, mut stream) = socket.split();
        let mut shutdown = ctx.shutdown.clone();
        let mut versions = self.app.authority.subscribe();
        versions.mark_unchanged();
        let mut presence = self.app.presence.subscribe();
        let idle_timeout = self.app.config.ws_idle_timeout;
        let idle = tokio::time::sleep(idle_timeout);
        tokio::pin!(idle);
        info!(session = self.id, peer = %self.peer, "websocket session opened");

        let close = loop {
            let flow = tokio::select! {
                biased;
                () = crate::stopped(&mut shutdown) => Flow::Close(CloseCode::Away, "server shutting down"),
                message = stream.next() => {
                    idle.as_mut().reset(Instant::now() + idle_timeout);
                    match message {
                        None | Some(Ok(Message::Close(_))) => Flow::End,
                        Some(Ok(Message::Binary(bytes))) => self.on_frame(&bytes, &mut sink).await,
                        Some(Ok(Message::Text(_))) => {
                            let err = ApiError::new(
                                StatusCode::BAD_REQUEST,
                                "invalid_frame",
                                "send binary LS frames",
                            );
                            self.reject_and_close(&mut sink, err, CloseCode::Unsupported).await
                        }
                        // Protocol-level pings are answered by tungstenite itself.
                        Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => Flow::Continue,
                        Some(Err(WsError::Capacity(_))) => Flow::Close(CloseCode::Size, "message too large"),
                        Some(Err(err)) => {
                            debug!(session = self.id, %err, "websocket read failed");
                            Flow::End
                        }
                    }
                }
                changed = versions.changed(), if self.cursor.is_some() => match changed {
                    Ok(()) => self.stream_deltas(&mut sink, false).await,
                    Err(_) => Flow::Close(CloseCode::Away, "server shutting down"),
                },
                event = presence.recv() => match event {
                    Ok(event) => self.on_presence(event, &mut sink).await,
                    Err(RecvError::Lagged(skipped)) => {
                        debug!(session = self.id, skipped, "presence lagged; dropped stale frames");
                        Flow::Continue
                    }
                    Err(RecvError::Closed) => Flow::Close(CloseCode::Away, "server shutting down"),
                },
                () = &mut idle => Flow::Close(CloseCode::Away, "idle timeout"),
            };
            match flow {
                Flow::Continue => {}
                Flow::Close(code, reason) => break Some((code, reason)),
                Flow::End => break None,
            }
        };

        if let Some((code, reason)) = close {
            let frame = CloseFrame {
                code,
                reason: Utf8Bytes::from_static(reason),
            };
            let write_timeout = self.app.config.ws_write_timeout;
            let _ = timeout(write_timeout, sink.send(Message::Close(Some(frame)))).await;
            let _ = timeout(write_timeout, sink.close()).await;
        }
        info!(
            session = self.id,
            client_id = self.client_id.as_deref().unwrap_or(""),
            reason = close.map_or("peer closed", |(_, reason)| reason),
            "websocket session closed"
        );
    }

    async fn on_frame(&mut self, bytes: &[u8], sink: &mut Sink) -> Flow {
        let frame = match SyncFrame::decode(bytes) {
            Ok(frame) => frame,
            Err(err) => {
                return self
                    .reject_and_close(sink, err.into(), CloseCode::Protocol)
                    .await;
            }
        };
        match frame {
            SyncFrame::PullRequest {
                since_version,
                client_id,
                shape,
            } => {
                if let Err(err) = self.bind(&client_id) {
                    return self.reject_and_close(sink, err, CloseCode::Policy).await;
                }
                self.cursor = Some(since_version);
                self.shape = shape.map(Arc::new);
                self.stream_deltas(sink, true).await
            }
            SyncFrame::Push {
                client_id,
                mutations,
                authority_id,
            } => {
                if let Err(err) = self.bind(&client_id) {
                    return self.reject_and_close(sink, err, CloseCode::Policy).await;
                }
                match self
                    .app
                    .authority
                    .push(
                        Arc::clone(&self.principal),
                        client_id,
                        mutations,
                        authority_id,
                    )
                    .await
                {
                    Ok(receipt) => {
                        if self
                            .send(sink, SyncFrame::PushAck { receipt })
                            .await
                            .is_err()
                        {
                            return Flow::End;
                        }
                        // The pusher learns its watermark right away, even when its writes lost
                        // every comparison and the version did not move.
                        self.stream_deltas(sink, false).await
                    }
                    Err(err) => self.reject(sink, err).await,
                }
            }
            SyncFrame::Presence { state } => self.on_own_presence(state, sink).await,
            SyncFrame::Ping { sent_at_ms } => {
                if self
                    .send(sink, SyncFrame::Pong { sent_at_ms })
                    .await
                    .is_err()
                {
                    return Flow::End;
                }
                Flow::Continue
            }
            other @ (SyncFrame::PushAck { .. }
            | SyncFrame::PullDelta { .. }
            | SyncFrame::Pong { .. }
            | SyncFrame::Error { .. }) => {
                self.reject(sink, ApiError::unexpected_frame(frame_kind(&other)))
                    .await
            }
        }
    }

    fn bind(&mut self, client_id: &str) -> Result<(), ApiError> {
        match &self.client_id {
            Some(bound) if bound == client_id => Ok(()),
            Some(bound) => Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "session_bound",
                format!("this session speaks for client `{bound}`, not `{client_id}`"),
            )),
            None if client_id.is_empty() => Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_push",
                "client_id must not be empty",
            )),
            None => {
                self.client_id = Some(client_id.to_owned());
                Ok(())
            }
        }
    }

    /// Sends every page past the session cursor. With `force`, at least one page is sent even
    /// when nothing changed, because the replica is waiting for the answer to its `pullRequest`.
    async fn stream_deltas(&mut self, sink: &mut Sink, force: bool) -> Flow {
        let (Some(client_id), Some(mut since)) = (self.client_id.clone(), self.cursor) else {
            return Flow::Continue;
        };
        let mut first = true;
        loop {
            let page = self
                .app
                .authority
                .pull(
                    Arc::clone(&self.principal),
                    client_id.clone(),
                    since,
                    self.shape.clone(),
                )
                .await;
            let page = match page {
                Ok(page) => page,
                Err(err) => {
                    // Stop streaming to a replica the authority cannot serve (for example
                    // `version_ahead` after an authority reset) until it subscribes again.
                    self.cursor = None;
                    return self.reject(sink, err).await;
                }
            };
            let news = !page.records.is_empty()
                || page.has_more
                || self.delivered_mark != Some(page.last_mutation_id);
            if !(news || (force && first)) {
                // Nothing visible changed. The next commit need not scan these rows again; the
                // replica catches up on the version with its next page.
                self.cursor = Some(page.server_version);
                return Flow::Continue;
            }
            let (next, has_more, mark) =
                (page.server_version, page.has_more, page.last_mutation_id);
            if self.send(sink, page.into()).await.is_err() {
                return Flow::End;
            }
            self.cursor = Some(next);
            if !has_more {
                self.delivered_mark = Some(mark);
                return Flow::Continue;
            }
            since = next;
            first = false;
        }
    }

    async fn on_own_presence(&mut self, state: PresenceState, sink: &mut Sink) -> Flow {
        if let Err(err) = self.bind(&state.client_id) {
            return self.reject_and_close(sink, err, CloseCode::Policy).await;
        }
        if !self.rooms.contains(&state.room)
            && self.rooms.len() >= self.app.config.max_rooms_per_session
        {
            let err = ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "limit_exceeded",
                format!(
                    "a session may join at most {} presence rooms",
                    self.app.config.max_rooms_per_session
                ),
            );
            return self.reject(sink, err).await;
        }
        if let Err(err) = self.app.publish_presence(Some(self.id), &state) {
            return self.reject(sink, err).await;
        }
        // Sending presence to a room is what joins it.
        self.rooms.insert(state.room);
        Flow::Continue
    }

    async fn on_presence(&self, event: PresenceEvent, sink: &mut Sink) -> Flow {
        if event.from_session == Some(self.id) || !self.rooms.contains(&event.state.room) {
            return Flow::Continue;
        }
        if self
            .send(sink, SyncFrame::Presence { state: event.state })
            .await
            .is_err()
        {
            return Flow::End;
        }
        Flow::Continue
    }

    /// Reports a rejection. Client errors keep the session open, so a replica can recover by
    /// resending from its acknowledged watermark; authority failures close it.
    async fn reject(&self, sink: &mut Sink, err: ApiError) -> Flow {
        let client_error = err.is_client_error();
        if client_error {
            info!(session = self.id, code = err.code, message = %err.message, "frame rejected");
        } else {
            error!(session = self.id, code = err.code, message = %err.message, "authority error");
        }
        if self.send(sink, err.into_frame()).await.is_err() {
            return Flow::End;
        }
        if client_error {
            Flow::Continue
        } else {
            Flow::Close(CloseCode::Error, "authority error")
        }
    }

    async fn reject_and_close(&self, sink: &mut Sink, err: ApiError, code: CloseCode) -> Flow {
        info!(session = self.id, code = err.code, message = %err.message, "closing session");
        if self.send(sink, err.into_frame()).await.is_err() {
            return Flow::End;
        }
        Flow::Close(code, "protocol violation")
    }

    async fn send(&self, sink: &mut Sink, frame: SyncFrame) -> Result<(), ()> {
        let bytes = frame.encode().map_err(|err| {
            error!(session = self.id, %err, "failed to encode frame");
        })?;
        match timeout(
            self.app.config.ws_write_timeout,
            sink.send(Message::Binary(bytes.into())),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                debug!(session = self.id, %err, "websocket write failed");
                Err(())
            }
            Err(_) => {
                info!(
                    session = self.id,
                    "websocket write timed out; dropping slow session"
                );
                Err(())
            }
        }
    }
}
