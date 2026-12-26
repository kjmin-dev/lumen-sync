use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use lumen_sync_core::{DEFAULT_PAGE_BYTES, Durability, PushLimits, SqliteAuthorityEngine};
use lumen_sync_server::{App, ServerConfig, serve};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum DurabilityArg {
    /// Sync every commit to disk before acknowledging it.
    Full,
    /// Faster, but a power failure can lose acknowledged writes and leave replicas different.
    Normal,
}

#[derive(Debug, Parser)]
#[command(
    name = "lumen-sync-server",
    version,
    about = "SQLite WAL authoritative delta-sync server for Lumen Sync (HTTP + WebSocket)."
)]
struct Args {
    /// Path to the SQLite authority database (`:memory:` for ephemeral mode).
    #[arg(long, default_value = "lumen-sync.db")]
    db: PathBuf,
    /// Socket address to bind (port 0 picks a free port).
    #[arg(long, default_value = "127.0.0.1:4480")]
    listen: SocketAddr,
    /// Maximum tolerated remote HLC drift in milliseconds.
    #[arg(long, default_value_t = 60_000)]
    max_drift_ms: u64,
    /// What an acknowledged write survives.
    #[arg(long, value_enum, default_value = "full")]
    durability: DurabilityArg,
    /// Bearer token required on `/v1/*` (at least 16 characters of [A-Za-z0-9._~-]).
    #[arg(long, env = "LUMEN_SYNC_AUTH_TOKEN", hide_env_values = true)]
    auth_token: Option<String>,
    /// Cross-origin browser origin to allow, e.g. `https://app.example` (repeatable).
    /// Same-origin requests and non-browser clients are always allowed.
    #[arg(long = "cors-origin", value_name = "ORIGIN")]
    cors_origins: Vec<String>,
    /// Largest accepted request body or WebSocket message, in bytes.
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    max_body_bytes: usize,
    /// Mutations accepted in one push.
    #[arg(long, default_value_t = 1_000)]
    max_push_mutations: usize,
    /// Records per pullDelta page.
    #[arg(long, default_value_t = 1_000)]
    max_pull_records: usize,
    /// Bytes of row data after which a pullDelta page ends early. One row always fits.
    #[arg(long, default_value_t = DEFAULT_PAGE_BYTES)]
    max_pull_bytes: usize,
    /// Concurrent connections, WebSocket sessions included.
    #[arg(long, default_value_t = 1_024)]
    max_connections: usize,
    /// Time allowed to receive a request body, in milliseconds.
    #[arg(long, default_value_t = 30_000)]
    body_timeout_ms: u64,
    /// Close WebSocket sessions that send nothing for this long, in milliseconds.
    #[arg(long, default_value_t = 60_000)]
    ws_idle_timeout_ms: u64,
    /// Time in-flight work gets to finish after SIGINT/SIGTERM, in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    shutdown_grace_ms: u64,
    /// Purge delete tombstones committed longer ago than this, in milliseconds. Replicas
    /// offline for longer rebuild their base, and their writes older than the purged deletes
    /// to rows the authority no longer holds are discarded. Unset keeps tombstones forever.
    #[arg(long)]
    tombstone_retention_ms: Option<u64>,
    /// How often tombstone compaction runs, in milliseconds (first pass at startup).
    #[arg(long, default_value_t = 3_600_000)]
    compaction_interval_ms: u64,
    /// Give the database a new authority id before serving. Use it once after restoring a
    /// backup, so replicas that saw newer history rebuild instead of resuming past it.
    #[arg(long)]
    rotate_authority_id: bool,
}

impl Args {
    fn config(&self) -> ServerConfig {
        ServerConfig {
            max_body_bytes: self.max_body_bytes,
            max_pull_records: self.max_pull_records,
            max_connections: self.max_connections,
            body_timeout: Duration::from_millis(self.body_timeout_ms),
            ws_idle_timeout: Duration::from_millis(self.ws_idle_timeout_ms),
            shutdown_grace: Duration::from_millis(self.shutdown_grace_ms),
            cors_origins: self.cors_origins.clone(),
            auth_token: self.auth_token.clone(),
            tombstone_retention: self.tombstone_retention_ms.map(Duration::from_millis),
            compaction_interval: Duration::from_millis(self.compaction_interval_ms),
            ..ServerConfig::default()
        }
    }

    fn limits(&self) -> PushLimits {
        PushLimits {
            max_mutations: self.max_push_mutations,
            ..PushLimits::default()
        }
    }
}

/// Resolves on SIGINT (Ctrl-C) or, on Unix, SIGTERM.
async fn shutdown_signal() {
    let interrupt = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            error!(%err, "cannot listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(err) => {
                error!(%err, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Logs go to stderr; stdout carries only the machine-readable "listening on" line.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let mut engine = if args.db.as_os_str() == ":memory:" {
        SqliteAuthorityEngine::open_in_memory(1, args.max_drift_ms)?
    } else {
        SqliteAuthorityEngine::open(&args.db, 1, args.max_drift_ms)?
    }
    .with_limits(args.limits())
    .with_page_bytes(args.max_pull_bytes)
    .with_durability(match args.durability {
        DurabilityArg::Full => Durability::Full,
        DurabilityArg::Normal => Durability::Normal,
    })?;
    if args.rotate_authority_id {
        let previous = engine.authority_id().to_owned();
        let rotated = engine.rotate_authority_id()?;
        info!(previous, authority_id = rotated, "authority id rotated");
    }
    let app = App::new(engine, args.config())?;

    let listener = TcpListener::bind(args.listen).await?;
    let addr = listener.local_addr()?;
    // The bound address (not the requested one) is printed so `--listen 127.0.0.1:0` is usable
    // by test harnesses.
    println!("lumen-sync-server listening on http://{addr}");
    info!(
        %addr,
        db = %args.db.display(),
        authority_id = app.authority().authority_id(),
        "authority ready"
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = stop_tx.send(true);
    });
    serve(listener, std::sync::Arc::clone(&app), stop_rx).await?;

    app.authority()
        .checkpoint()
        .await
        .map_err(|err| err.message)?;
    info!("authority checkpointed; bye");
    Ok(())
}
