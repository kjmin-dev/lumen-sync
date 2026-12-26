//! Partial subscriptions: which rows a replica asks for (`docs/design.md` §8).

use std::cmp::Ordering;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{PushLimits, SyncError};

/// Largest shape, as encoded JSON. Durable Objects keep it in a WebSocket attachment, which holds
/// 16 KiB together with the session's rooms and identity.
pub const MAX_SHAPE_BYTES: usize = 8 * 1024;

/// The rows a replica subscribes to: those matching any of `tables`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shape {
    pub tables: Vec<TableShape>,
}

/// Rows of `table` that meet every condition. An empty `where` takes the whole table; list a table
/// twice to combine alternatives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableShape {
    pub table: String,
    pub r#where: Vec<Condition>,
}

/// Compares one field with a constant. The field `id` is the row id, and a field the row lacks
/// counts as `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Condition {
    pub field: String,
    pub op: Op,
    /// A JSON scalar, or an array of scalars for [`Op::In`].
    pub value: Value,
}

/// `Lt` to `Gte` order numbers with numbers and strings with strings (by UTF-16 code unit, as
/// JavaScript does); any other pair does not match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
    In,
}

impl Shape {
    pub fn includes_table(&self, table: &str) -> bool {
        self.tables.iter().any(|t| t.table == table)
    }

    /// The tables it reads, each once.
    pub(crate) fn tables(&self) -> Vec<&str> {
        let mut names: Vec<_> = self.tables.iter().map(|t| t.table.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    pub fn matches(&self, table: &str, row_id: &str, fields: &Map<String, Value>) -> bool {
        self.tables.iter().any(|t| {
            t.table == table
                && t.r#where.iter().all(|condition| {
                    if condition.field == "id" {
                        condition.holds(&Value::from(row_id))
                    } else {
                        condition.holds(fields.get(&condition.field).unwrap_or(&Value::Null))
                    }
                })
        })
    }

    pub(crate) fn validate(&self, limits: &PushLimits) -> Result<(), SyncError> {
        let size = serde_json::to_vec(self)?.len();
        if size > MAX_SHAPE_BYTES {
            return Err(SyncError::LimitExceeded(format!(
                "shape is {size} bytes (max {MAX_SHAPE_BYTES})"
            )));
        }
        let names = self.tables.iter().flat_map(|t| {
            std::iter::once(&t.table).chain(t.r#where.iter().map(|condition| &condition.field))
        });
        for name in names {
            if name.is_empty() {
                return Err(SyncError::InvalidShape(
                    "table and field names must not be empty".to_owned(),
                ));
            }
            if name.len() > limits.max_identifier_bytes {
                return Err(SyncError::LimitExceeded(format!(
                    "shape names must be at most {} bytes",
                    limits.max_identifier_bytes
                )));
            }
        }
        for condition in self.tables.iter().flat_map(|t| &t.r#where) {
            let valid = match (&condition.op, &condition.value) {
                (Op::In, Value::Array(values)) => values.iter().all(is_scalar),
                (Op::In, _) => false,
                (_, value) => is_scalar(value),
            };
            if !valid {
                return Err(SyncError::InvalidShape(format!(
                    "condition on `{}` needs {}",
                    condition.field,
                    if condition.op == Op::In {
                        "an array of scalars"
                    } else {
                        "a scalar value"
                    }
                )));
            }
        }
        Ok(())
    }
}

impl Condition {
    fn holds(&self, actual: &Value) -> bool {
        let ordered =
            |accept: fn(Ordering) -> bool| compare(actual, &self.value).is_some_and(accept);
        match self.op {
            Op::Eq => same(actual, &self.value),
            Op::Ne => !same(actual, &self.value),
            Op::Lt => ordered(Ordering::is_lt),
            Op::Lte => ordered(Ordering::is_le),
            Op::Gt => ordered(Ordering::is_gt),
            Op::Gte => ordered(Ordering::is_ge),
            Op::In => match &self.value {
                Value::Array(values) => values.iter().any(|value| same(actual, value)),
                _ => false,
            },
        }
    }
}

pub(crate) const fn is_scalar(value: &Value) -> bool {
    !matches!(value, Value::Array(_) | Value::Object(_))
}

/// Equality of JSON scalars as both languages see it: `1` and `1.0` are one number.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(_), Value::Number(_)) => compare(a, b) == Some(Ordering::Equal),
        _ => a == b,
    }
}

fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_f64()?.partial_cmp(&b.as_f64()?),
        (Value::String(a), Value::String(b)) => Some(a.encode_utf16().cmp(b.encode_utf16())),
        _ => None,
    }
}
