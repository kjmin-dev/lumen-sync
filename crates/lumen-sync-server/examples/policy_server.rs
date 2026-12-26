//! A sync server with identities and a row-level policy, to copy and adapt. The end-to-end suite
//! runs it too (`packages/core/e2e/policy.e2e.ts`).
//!
//! ```sh
//! cargo run -p lumen-sync-server --example policy_server -- 127.0.0.1:4480
//! ```
//!
//! Tokens are `<user>.<team>.demo-secret`. A real server verifies a signed token instead.
//!
//! - Everyone may write `tasks` of their own team, and read them.
//! - A task's team is stamped on creation and never changes.
//! - Only the author may delete a task.
//! - Tasks with `public: true` are readable by every team.

use std::collections::BTreeSet;
use std::sync::Arc;

use lumen_sync_core::{
    Audience, Decision, Policy, Principal, SqliteAuthorityEngine, SyncError, Write,
};
use lumen_sync_server::{App, ServerConfig, serve};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;

struct TeamTasks;

fn team(principal: &Principal) -> Option<&str> {
    principal.claims.get("team").and_then(Value::as_str)
}

impl Policy for TeamTasks {
    fn revision(&self) -> &'static str {
        "team-tasks-1"
    }

    fn authorize(&self, principal: &Principal, write: &Write<'_>) -> Decision {
        let (Some(user), Some(team)) = (principal.subject.as_deref(), team(principal)) else {
            return Decision::Reject("sign in to write".to_owned());
        };
        if write.table != "tasks" {
            return Decision::Reject(format!("table `{}` is read-only", write.table));
        }
        let Some(current) = write.current else {
            // Creating a task: the server decides whose it is, whatever the replica sent.
            return write.patch.map_or(Decision::Accept, |patch| {
                let mut patch = patch.clone();
                patch.insert("team".to_owned(), json!(team));
                patch.insert("author".to_owned(), json!(user));
                Decision::Rewrite(Some(patch))
            });
        };
        if current.get("team") != Some(&json!(team)) {
            return Decision::Reject("the task belongs to another team".to_owned());
        }
        match write.patch {
            None if current.get("author") != Some(&json!(user)) => {
                Decision::Reject("only the author may delete a task".to_owned())
            }
            Some(patch) if patch.contains_key("team") || patch.contains_key("author") => {
                Decision::Reject("team and author cannot be changed".to_owned())
            }
            _ => Decision::Accept,
        }
    }

    fn audience(&self, _table: &str, _row_id: &str, fields: &Map<String, Value>) -> Audience {
        if fields.get("public") == Some(&json!(true)) {
            return Audience::Everyone;
        }
        Audience::scopes(fields.get("team").and_then(Value::as_str))
    }

    fn scopes(&self, principal: &Principal) -> BTreeSet<String> {
        team(principal).into_iter().map(str::to_owned).collect()
    }
}

fn authenticate(token: Option<&str>) -> Option<Principal> {
    let mut parts = token?.splitn(3, '.');
    let (user, team, secret) = (parts.next()?, parts.next()?, parts.next()?);
    (secret == "demo-secret").then(|| Principal::new(user).with_claim("team", team))
}

fn engine() -> Result<SqliteAuthorityEngine, SyncError> {
    Ok(SqliteAuthorityEngine::open_in_memory(1, 60_000)?.with_policy(Arc::new(TeamTasks)))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listen = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:4480".to_owned());
    let config = ServerConfig {
        // Small pages, so the end-to-end suite exercises paging through hidden rows.
        max_pull_records: 5,
        ..ServerConfig::default()
    };
    let app = App::with_authenticator(engine()?, config, authenticate)?;
    let listener = TcpListener::bind(listen).await?;
    println!(
        "policy_server listening on http://{}",
        listener.local_addr()?
    );

    let (stop_tx, stop) = watch::channel(false);
    tokio::spawn(async move {
        // Without this, dropping `stop_tx` would shut the server down at once.
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
        let _ = stop_tx.send(true);
    });
    serve(listener, app, stop).await?;
    Ok(())
}
