use std::time::Duration;

use http::{HeaderMap, HeaderValue, header};
use lumen_sync_core::Principal;

/// Subprotocol every WebSocket client offers; the server echoes it on upgrade.
pub const WS_PROTOCOL: &str = "lumen-sync.v1";
/// Subprotocol prefix carrying the bearer token on WebSocket upgrades, because browsers cannot
/// set an `Authorization` header there. It is never echoed back.
pub const WS_BEARER_PREFIX: &str = "lumen-sync.bearer.";

const MIN_TOKEN_LEN: usize = 16;

/// Transport-level limits and access policy. Storage limits live in
/// [`lumen_sync_core::PushLimits`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Largest accepted `POST /v1/sync` body and WebSocket message.
    pub max_body_bytes: usize,
    /// Records per `pullDelta` page.
    pub max_pull_records: usize,
    /// Concurrent TCP connections, WebSocket sessions included. Further connections are closed
    /// on accept.
    pub max_connections: usize,
    /// Time allowed to receive request headers.
    pub header_timeout: Duration,
    /// Time allowed to receive a request body once headers arrived.
    pub body_timeout: Duration,
    /// A WebSocket session that sends nothing (clients ping) for this long is closed.
    pub ws_idle_timeout: Duration,
    /// A WebSocket write that cannot complete in this time ends the session.
    pub ws_write_timeout: Duration,
    /// Presence rooms one WebSocket session may join.
    pub max_rooms_per_session: usize,
    /// Time in-flight requests and sessions get to finish after a shutdown signal.
    pub shutdown_grace: Duration,
    /// Exact origins (`scheme://host[:port]`) allowed cross-origin. Same-origin requests and
    /// clients that send no `Origin` header are always allowed.
    pub cors_origins: Vec<String>,
    /// When set, `/v1/*` requires `Authorization: Bearer <token>` (or, on WebSocket upgrades, the
    /// `lumen-sync.bearer.<token>` subprotocol).
    pub auth_token: Option<String>,
    /// When set, tombstones committed longer ago than this are purged every
    /// `compaction_interval` (see `docs/design.md` §5). `None` keeps them forever.
    pub tombstone_retention: Option<Duration>,
    /// How often tombstone compaction runs; the first pass runs at startup.
    pub compaction_interval: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_body_bytes: 4 * 1024 * 1024,
            max_pull_records: 1_000,
            max_connections: 1_024,
            header_timeout: Duration::from_secs(10),
            body_timeout: Duration::from_secs(30),
            ws_idle_timeout: Duration::from_secs(60),
            ws_write_timeout: Duration::from_secs(10),
            max_rooms_per_session: 16,
            shutdown_grace: Duration::from_secs(10),
            cors_origins: Vec::new(),
            auth_token: None,
            tombstone_retention: None,
            compaction_interval: Duration::from_hours(1),
        }
    }
}

impl ServerConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.max_body_bytes < 1024 {
            return Err("max body bytes must be at least 1024".to_owned());
        }
        if self.max_pull_records == 0 || self.max_connections == 0 {
            return Err("max pull records and max connections must be positive".to_owned());
        }
        if self.compaction_interval.is_zero() {
            return Err("compaction interval must be positive".to_owned());
        }
        for origin in &self.cors_origins {
            let valid = origin.split_once("://").is_some_and(|(scheme, authority)| {
                matches!(scheme, "http" | "https")
                    && !authority.is_empty()
                    && !authority.contains('/')
            });
            if !valid {
                return Err(format!(
                    "CORS origin `{origin}` must look like `https://host[:port]` without a path"
                ));
            }
        }
        if let Some(token) = &self.auth_token {
            // Restricted to characters valid in a `Sec-WebSocket-Protocol` token.
            let charset_ok = token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'));
            if token.len() < MIN_TOKEN_LEN || !charset_ok {
                return Err(format!(
                    "auth token must be at least {MIN_TOKEN_LEN} characters of [A-Za-z0-9._~-]"
                ));
            }
        }
        Ok(())
    }

    /// Browser requests from other origins are refused unless allowlisted, which blocks
    /// cross-site pushes (including `no-cors` form posts) and cross-site WebSocket hijacking.
    pub(crate) fn origin_allowed(&self, headers: &HeaderMap) -> bool {
        let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
            return true;
        };
        if self.cors_origins.iter().any(|allowed| allowed == origin) {
            return true;
        }
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        match (origin.split_once("://"), host) {
            (Some((_, authority)), Some(host)) => authority.eq_ignore_ascii_case(host),
            _ => false,
        }
    }

    /// The `Access-Control-Allow-Origin` value for an allowlisted cross-origin request.
    pub(crate) fn cors_allow_origin(&self, headers: &HeaderMap) -> Option<HeaderValue> {
        let origin = headers.get(header::ORIGIN)?;
        let text = origin.to_str().ok()?;
        self.cors_origins
            .iter()
            .any(|allowed| allowed == text)
            .then(|| origin.clone())
    }

    pub(crate) fn authorized(&self, headers: &HeaderMap) -> bool {
        let Some(expected) = &self.auth_token else {
            return true;
        };
        bearer_tokens(headers).any(|token| constant_time_eq(token.as_bytes(), expected.as_bytes()))
    }
}

/// Establishes who a request speaks for, replacing [`ServerConfig::auth_token`]. Installed with
/// [`App::with_authenticator`](crate::App::with_authenticator); any
/// `Fn(Option<&str>) -> Option<Principal>` is one.
///
/// Called on the async workers for every HTTP request and WebSocket upgrade, so it must not
/// block: verify a signed token or look one up in memory. A WebSocket session keeps the identity
/// it was opened with until it closes.
pub trait Authenticator: Send + Sync {
    /// `token` is the bearer token, if one was sent. `None` answers 401; return
    /// [`Principal::anonymous`] to let a caller in without an identity.
    fn authenticate(&self, token: Option<&str>) -> Option<Principal>;
}

impl<F: Fn(Option<&str>) -> Option<Principal> + Send + Sync> Authenticator for F {
    fn authenticate(&self, token: Option<&str>) -> Option<Principal> {
        self(token)
    }
}

/// Bearer tokens sent as a header or, on WebSocket upgrades, as a subprotocol.
pub(crate) fn bearer_tokens(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let subprotocol = offered_protocols(headers)
        .into_iter()
        .find_map(|p| p.strip_prefix(WS_BEARER_PREFIX));
    bearer.into_iter().chain(subprotocol)
}

pub(crate) fn offered_protocols(headers: &HeaderMap) -> Vec<&str> {
    headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect()
}

/// Compares secrets without an early exit on the first differing byte.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0_u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(*name, HeaderValue::from_static(value));
        }
        map
    }

    fn with_cors() -> ServerConfig {
        ServerConfig {
            cors_origins: vec!["https://app.example".to_owned()],
            ..ServerConfig::default()
        }
    }

    #[test]
    fn origins_allow_same_origin_allowlisted_and_non_browser_clients_only() {
        let config = with_cors();
        assert!(config.origin_allowed(&headers(&[])));
        assert!(config.origin_allowed(&headers(&[("origin", "https://app.example")])));
        assert!(config.origin_allowed(&headers(&[
            ("origin", "http://localhost:5173"),
            ("host", "localhost:5173"),
        ])));
        assert!(!config.origin_allowed(&headers(&[
            ("origin", "https://evil.example"),
            ("host", "127.0.0.1:4480"),
        ])));
        assert!(!config.origin_allowed(&headers(&[("origin", "null"), ("host", "null")])));

        assert_eq!(
            config.cors_allow_origin(&headers(&[("origin", "https://app.example")])),
            Some(HeaderValue::from_static("https://app.example"))
        );
        assert_eq!(
            config.cors_allow_origin(&headers(&[
                ("origin", "http://localhost:5173"),
                ("host", "localhost:5173"),
            ])),
            None,
            "same-origin requests need no CORS headers"
        );
    }

    #[test]
    fn bearer_token_is_accepted_from_header_or_websocket_subprotocol() {
        let config = ServerConfig {
            auth_token: Some("s3cret-token-0123456789".to_owned()),
            ..ServerConfig::default()
        };
        assert!(config.validate().is_ok());
        assert!(!config.authorized(&headers(&[])));
        assert!(config.authorized(&headers(&[(
            "authorization",
            "Bearer s3cret-token-0123456789"
        )])));
        assert!(!config.authorized(&headers(&[(
            "authorization",
            "Bearer s3cret-token-012345678"
        )])));
        assert!(config.authorized(&headers(&[(
            "sec-websocket-protocol",
            "lumen-sync.v1, lumen-sync.bearer.s3cret-token-0123456789"
        )])));
        assert!(!config.authorized(&headers(&[("sec-websocket-protocol", "lumen-sync.v1")])));
        assert!(ServerConfig::default().authorized(&headers(&[])));
    }

    #[test]
    fn validation_rejects_unusable_settings() {
        let short = ServerConfig {
            auth_token: Some("short".to_owned()),
            ..ServerConfig::default()
        };
        assert!(short.validate().is_err());
        let spaced = ServerConfig {
            auth_token: Some("has spaces in the token".to_owned()),
            ..ServerConfig::default()
        };
        assert!(spaced.validate().is_err());
        let path = ServerConfig {
            cors_origins: vec!["https://app.example/".to_owned()],
            ..ServerConfig::default()
        };
        assert!(path.validate().is_err());
        assert!(with_cors().validate().is_ok());
    }
}
