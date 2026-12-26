//! Server-side mutator hooks and row-level authorization (`docs/design.md` §8).

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::shape::Shape;
use crate::{MutationEnvelope, SyncError};

/// Longest reason, table, and row id a rejection keeps, in bytes.
const MAX_REASON_BYTES: usize = 512;

/// Who a request speaks for, as established by the host. Never taken from a frame.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Principal {
    /// Stable identity; `None` for anonymous callers.
    pub subject: Option<String>,
    /// Whatever else the policy decides on (teams, roles).
    pub claims: Map<String, Value>,
}

impl Principal {
    pub fn anonymous() -> Self {
        Self::default()
    }

    pub fn new(subject: impl Into<String>) -> Self {
        Self {
            subject: Some(subject.into()),
            claims: Map::new(),
        }
    }

    pub fn with_claim(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.claims.insert(name.into(), value.into());
        self
    }
}

/// One mutation as a [`Policy`] sees it, inside the push transaction.
#[derive(Debug, Clone, Copy)]
pub struct Write<'a> {
    pub table: &'a str,
    pub row_id: &'a str,
    /// `None` deletes the row.
    pub patch: Option<&'a Map<String, Value>>,
    /// The row's visible fields before this mutation; `None` when it does not exist or is
    /// deleted. Earlier mutations of the same push are already applied.
    pub current: Option<&'a Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Accept,
    /// Applies this patch instead, with the mutation's clock (`None` deletes the row).
    Rewrite(Option<Map<String, Value>>),
    /// Consumes the mutation without applying it. The replica shows the reason and drops its
    /// optimistic copy on the next pull; later mutations are not affected.
    Reject(String),
}

/// Who may read a row: principals holding at least one of the scopes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Audience {
    Everyone,
    Scopes(BTreeSet<String>),
}

impl Audience {
    pub fn scopes<S: Into<String>>(scopes: impl IntoIterator<Item = S>) -> Self {
        Self::Scopes(scopes.into_iter().map(Into::into).collect())
    }

    fn admits(&self, scopes: &BTreeSet<String>) -> bool {
        match self {
            Self::Everyone => true,
            Self::Scopes(audience) => !audience.is_disjoint(scopes),
        }
    }
}

/// Decides what is written and who reads it. Hooks run synchronously inside the storage
/// transaction: they must be quick and must depend only on their arguments. A panic fails the
/// request with `policy_failed` and rolls it back.
pub trait Policy: Send + Sync {
    /// Change this whenever [`audience`](Self::audience) or [`scopes`](Self::scopes) would answer
    /// differently for data already stored. Replicas then rebuild their base; without it they
    /// would neither receive rows that became readable nor drop rows that stopped being so.
    fn revision(&self) -> &str;

    fn authorize(&self, principal: &Principal, write: &Write<'_>) -> Decision;

    /// Who may read a visible row with these fields.
    fn audience(&self, _table: &str, _row_id: &str, _fields: &Map<String, Value>) -> Audience {
        Audience::Everyone
    }

    /// The scopes `principal` holds. Defaults to its subject.
    fn scopes(&self, principal: &Principal) -> BTreeSet<String> {
        principal.subject.iter().cloned().collect()
    }
}

/// A mutation the policy refused or the authority could not store, reported on the push that carried it and on every retry of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rejection {
    pub mutation_id: u64,
    pub table: String,
    pub row_id: String,
    pub reason: String,
}

/// Runs a hook, turning a panic into an error, so faulty policy code fails one request instead of
/// poisoning the authority for all of them.
pub(crate) fn run_hook<T>(hook: impl FnOnce() -> T) -> Result<T, SyncError> {
    catch_unwind(AssertUnwindSafe(hook))
        .map_err(|_| SyncError::Policy("a hook panicked".to_owned()))
}

impl Rejection {
    pub(crate) fn new(m: &MutationEnvelope, reason: String) -> Self {
        let bounded = |mut text: String| {
            text.truncate(text.floor_char_boundary(MAX_REASON_BYTES));
            text
        };
        Self {
            mutation_id: m.mutation_id,
            table: bounded(m.table.clone()),
            row_id: bounded(m.row_id.clone()),
            reason: bounded(reason),
        }
    }
}

/// The scopes that could read a row and no longer can, with the version that ended it. Their
/// replicas are told to drop the row; nobody else learns that it exists.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Departures {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    everyone: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    scopes: BTreeMap<String, u64>,
}

impl Departures {
    pub(crate) fn is_empty(&self) -> bool {
        self.everyone.is_none() && self.scopes.is_empty()
    }

    /// Records the change from `before` to `after` (`None`: the row is not visible) at `version`.
    pub(crate) fn record(
        &mut self,
        before: Option<Audience>,
        after: Option<&Audience>,
        version: u64,
    ) {
        match before {
            None => {}
            Some(Audience::Everyone) => self.everyone = Some(version),
            Some(Audience::Scopes(scopes)) => {
                self.scopes
                    .extend(scopes.into_iter().map(|scope| (scope, version)));
            }
        }
        // Whoever can read the row now gets the row itself.
        match after {
            None => {}
            Some(Audience::Everyone) => *self = Self::default(),
            Some(Audience::Scopes(scopes)) => self.scopes.retain(|s, _| !scopes.contains(s)),
        }
    }

    /// When the row last left the sight of a principal holding `scopes`.
    fn left_at(&self, scopes: &BTreeSet<String>) -> Option<u64> {
        let scoped = self
            .scopes
            .iter()
            .filter(|(scope, _)| scopes.contains(*scope))
            .map(|(_, version)| *version);
        self.everyone.into_iter().chain(scoped).max()
    }
}

/// A stored row as a [`View`] judges it.
pub(crate) struct Candidate<'a> {
    pub table: &'a str,
    pub row_id: &'a str,
    pub deleted: bool,
    pub fields: &'a Map<String, Value>,
    /// Version that created the row; a replica behind it cannot hold the row.
    pub first_version: u64,
    pub left: &'a Departures,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Visibility {
    Row,
    /// The replica may hold the row and must drop it.
    Removed,
    Hidden,
}

/// What one replica may and wants to see: its principal's scopes and its shape.
pub(crate) struct View<'a> {
    policy: Option<(&'a dyn Policy, BTreeSet<String>)>,
    shape: Option<&'a Shape>,
}

impl<'a> View<'a> {
    pub(crate) fn new(
        policy: Option<&'a dyn Policy>,
        principal: &Principal,
        shape: Option<&'a Shape>,
    ) -> Result<Self, SyncError> {
        let policy = policy
            .map(|policy| Ok::<_, SyncError>((policy, run_hook(|| policy.scopes(principal))?)))
            .transpose()?;
        Ok(Self { policy, shape })
    }

    /// Identifies the set of rows this view selects, so a replica notices when it changes. Empty
    /// for the unfiltered view.
    pub(crate) fn id(&self) -> Result<String, SyncError> {
        if self.policy.is_none() && self.shape.is_none() {
            return Ok(String::new());
        }
        let policy = self
            .policy
            .as_ref()
            .map(|(policy, scopes)| (policy.revision(), scopes));
        let key = serde_json::to_vec(&(policy, self.shape))?;
        // FNV-1a. Only equality with the replica's own previous view matters, so a collision
        // cannot be used against anyone else.
        let hash = key.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
        });
        Ok(format!("{hash:016x}"))
    }

    pub(crate) fn judge(&self, row: &Candidate<'_>, since: u64) -> Result<Visibility, SyncError> {
        if self
            .shape
            .is_some_and(|shape| !shape.includes_table(row.table))
        {
            return Ok(Visibility::Hidden);
        }
        if let Some((policy, scopes)) = &self.policy {
            let readable = !row.deleted
                && run_hook(|| policy.audience(row.table, row.row_id, row.fields))?.admits(scopes);
            if !readable {
                let left = row.left.left_at(scopes).is_some_and(|at| at > since);
                return Ok(if left && row.first_version <= since {
                    Visibility::Removed
                } else {
                    Visibility::Hidden
                });
            }
        }
        let selected = !row.deleted
            && self
                .shape
                .is_none_or(|shape| shape.matches(row.table, row.row_id, row.fields));
        Ok(if selected {
            Visibility::Row
        } else if self.shape.is_none() || row.first_version <= since {
            Visibility::Removed
        } else {
            Visibility::Hidden
        })
    }
}
