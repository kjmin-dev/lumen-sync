//! Shapes, mutator hooks, and row-level authorization (`docs/design.md` §8).

use std::collections::BTreeSet;
use std::sync::Arc;

use lumen_sync_core::{
    Audience, Condition, Decision, DeltaRecord, Hlc, MutationEnvelope, Op, Policy, Principal,
    PullPage, PushReceipt, SCHEMA_VERSION, Shape, SqliteAuthorityEngine, SyncError, TableShape,
    Write,
};
use serde_json::{Map, Value, json};

const NOW: u64 = 1_000_000;

/// Tasks belong to the subject in `owner`. Owners write them, and `shared` ones are public.
struct Owners;

impl Policy for Owners {
    fn revision(&self) -> &'static str {
        "owners-1"
    }

    fn authorize(&self, principal: &Principal, write: &Write<'_>) -> Decision {
        let me = principal.subject.as_deref();
        let owner = |row: &Map<String, Value>| row.get("owner").and_then(Value::as_str) == me;
        match (write.current, write.patch) {
            (Some(current), _) if !owner(current) => Decision::Reject("not your task".to_owned()),
            (None, Some(patch)) => {
                assert_ne!(write.row_id, "panic", "a faulty hook");
                let mut stamped = patch.clone();
                stamped.insert("owner".to_owned(), json!(me));
                Decision::Rewrite(Some(stamped))
            }
            _ => Decision::Accept,
        }
    }

    fn audience(&self, _: &str, _: &str, fields: &Map<String, Value>) -> Audience {
        if fields.get("shared") == Some(&json!(true)) {
            return Audience::Everyone;
        }
        Audience::scopes(fields.get("owner").and_then(Value::as_str))
    }
}

/// An authority plus a clock, so tests write only what matters to them.
struct Fixture {
    engine: SqliteAuthorityEngine,
    tick: u64,
}

impl Fixture {
    fn new(engine: SqliteAuthorityEngine) -> Self {
        Self { engine, tick: 0 }
    }

    fn with_owners() -> Self {
        Self::new(memory().with_policy(Arc::new(Owners)))
    }

    fn mutation(&mut self, client: &str, id: u64, row: &str, patch: Value) -> MutationEnvelope {
        self.tick += 1;
        MutationEnvelope {
            client_id: client.to_owned(),
            mutation_id: id,
            table: "tasks".to_owned(),
            row_id: row.to_owned(),
            hlc: Hlc::new(NOW + self.tick, 0, 7),
            patch: (!patch.is_null()).then_some(patch),
        }
    }

    /// Pushes writes for the client named after `subject`, numbered after its watermark.
    fn push(&mut self, subject: &str, writes: &[(&str, Value)]) -> PushReceipt {
        let mut id = self.engine.client_watermark(subject).expect("watermark");
        let batch: Vec<_> = writes
            .iter()
            .map(|(row, patch)| {
                id += 1;
                self.mutation(subject, id, row, patch.clone())
            })
            .collect();
        self.engine
            .apply_push_as(&Principal::new(subject), subject, &batch, NOW + 1_000)
            .expect("push")
    }

    fn pull(&self, subject: &str, since: u64, shape: Option<&Shape>) -> PullPage {
        self.engine
            .pull_as(&Principal::new(subject), subject, since, shape, 100, NOW)
            .expect("pull")
    }
}

fn memory() -> SqliteAuthorityEngine {
    SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("open")
}

fn shape(conditions: &[(&str, Op, Value)]) -> Shape {
    let r#where = conditions
        .iter()
        .map(|(field, op, value)| Condition {
            field: (*field).to_owned(),
            op: *op,
            value: value.clone(),
        })
        .collect();
    Shape {
        tables: vec![TableShape {
            table: "tasks".to_owned(),
            r#where,
        }],
    }
}

/// `+id` for rows, `-id` for removals.
fn summary(records: &[DeltaRecord]) -> Vec<String> {
    records
        .iter()
        .map(|r| format!("{}{}", if r.deleted { '-' } else { '+' }, r.row_id))
        .collect()
}

#[test]
fn a_rejected_mutation_is_consumed_and_the_ones_behind_it_apply() {
    let mut f = Fixture::with_owners();
    f.push("alice", &[("a1", json!({"title": "mine", "shared": true}))]);
    let receipt = f.push(
        "bob",
        &[
            ("b1", json!({"title": "first"})),
            ("a1", json!({"title": "stolen"})),
            ("a1", Value::Null),
            ("b1", json!({"title": "second"})),
        ],
    );
    assert_eq!((receipt.applied_count, receipt.last_mutation_id), (2, 4));
    let refused: Vec<_> = receipt
        .rejections
        .iter()
        .map(|r| (r.mutation_id, r.row_id.as_str(), r.reason.as_str()))
        .collect();
    assert_eq!(
        refused,
        [(2, "a1", "not your task"), (3, "a1", "not your task")]
    );

    let page = f.pull("bob", 0, None);
    assert_eq!(page.last_mutation_id, 4);
    let title = |row: &str| {
        let record = page.records.iter().find(|r| r.row_id == row).expect("row");
        record.data["title"].clone()
    };
    assert_eq!((title("a1"), title("b1")), (json!("mine"), json!("second")));
}

#[test]
fn retries_report_the_same_rejections_and_change_nothing() {
    let mut f = Fixture::with_owners();
    f.push("alice", &[("a1", json!({"title": "mine"}))]);
    let batch = vec![
        f.mutation("bob", 1, "a1", json!({"title": "stolen"})),
        f.mutation("bob", 2, "b1", json!({"title": "ok"})),
    ];
    let bob = Principal::new("bob");
    let first = f
        .engine
        .apply_push_as(&bob, "bob", &batch, NOW + 1_000)
        .expect("push");
    let retry = f
        .engine
        .apply_push_as(&bob, "bob", &batch, NOW + 1_000)
        .expect("retry");
    assert_eq!(retry.rejections, first.rejections);
    assert_eq!((retry.applied_count, retry.deduplicated_count), (0, 2));
    assert_eq!(retry.server_version, first.server_version);
}

#[test]
fn hooks_rewrite_patches_and_a_panic_fails_only_its_push() {
    let mut f = Fixture::with_owners();
    f.push("alice", &[("a1", json!({"owner": "bob", "title": "x"}))]);
    let row = &f.pull("alice", 0, None).records[0];
    assert_eq!(row.data, json!({"owner": "alice", "title": "x"}));

    let batch = [f.mutation("alice", 2, "panic", json!({"title": "y"}))];
    let alice = Principal::new("alice");
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let failed = f.engine.apply_push_as(&alice, "alice", &batch, NOW + 1_000);
    std::panic::set_hook(hook);
    assert!(matches!(failed, Err(SyncError::Policy(_))));
    assert_eq!(f.engine.client_watermark("alice").expect("watermark"), 1);
    f.push("alice", &[("a2", json!({"title": "still works"}))]);
}

#[test]
fn a_client_id_belongs_to_the_first_identity_that_pushes_for_it() {
    let mut f = Fixture::with_owners();
    f.push("alice", &[("a1", json!({"title": "x"}))]);
    let batch = [f.mutation("alice", 2, "b1", json!({"title": "y"}))];
    for intruder in [Principal::new("bob"), Principal::anonymous()] {
        let push = f
            .engine
            .apply_push_as(&intruder, "alice", &batch, NOW + 1_000);
        assert!(matches!(push, Err(SyncError::ClientForbidden { .. })));
        let pull = f.engine.pull_as(&intruder, "alice", 0, None, 10, NOW);
        assert!(matches!(pull, Err(SyncError::ClientForbidden { .. })));
    }

    // Clients from before the authority knew identities are claimed by their next push.
    let mut open = Fixture::new(memory());
    let first = [open.mutation("tab", 1, "t1", json!({"n": 1}))];
    open.engine
        .apply_push("tab", &first, NOW + 1_000)
        .expect("anonymous");
    open.engine
        .apply_push_as(&Principal::new("alice"), "tab", &first, NOW + 1_000)
        .expect("claim");
    let late = open.engine.apply_push("tab", &first, NOW + 1_000);
    assert!(matches!(late, Err(SyncError::ClientForbidden { .. })));
}

#[test]
fn readers_get_their_rows_and_only_former_readers_learn_of_a_removal() {
    let mut f = Fixture::with_owners();
    f.push(
        "alice",
        &[
            ("private", json!({"title": "p"})),
            ("shared", json!({"title": "s", "shared": true})),
        ],
    );
    assert_eq!(
        summary(&f.pull("alice", 0, None).records),
        ["+private", "+shared"]
    );
    let bob = f.pull("bob", 0, None);
    assert_eq!(summary(&bob.records), ["+shared"]);

    // One row leaves Bob's sight; the other changes and is deleted without him hearing of it.
    f.push(
        "alice",
        &[
            ("shared", json!({"shared": false})),
            ("private", Value::Null),
        ],
    );
    let next = f.pull("bob", bob.server_version, None);
    assert_eq!(summary(&next.records), ["-shared"]);
    assert_eq!(next.records[0].data, json!({}));
    assert_eq!(
        summary(&f.pull("alice", bob.server_version, None).records),
        ["+shared", "-private"]
    );
    // A replica that starts now never held it.
    assert_eq!(f.pull("bob", 0, None).records, []);

    f.push("alice", &[("shared", json!({"shared": true}))]);
    let back = f.pull("bob", next.server_version, None);
    assert_eq!(summary(&back.records), ["+shared"]);
}

#[test]
fn shapes_select_rows_and_report_the_ones_that_left() {
    let mut f = Fixture::new(memory());
    let open = shape(&[("done", Op::Eq, json!(false))]);
    f.push(
        "w",
        &[
            ("t1", json!({"done": false})),
            ("t2", json!({"done": true})),
            ("t3", json!({"done": false})),
        ],
    );
    let first = f.pull("r", 0, Some(&open));
    assert_eq!(summary(&first.records), ["+t1", "+t3"]);

    f.push(
        "w",
        &[
            ("t1", json!({"done": true})),
            ("t2", json!({"done": false})),
            ("t3", Value::Null),
            ("t4", json!({"done": true})),
        ],
    );
    let next = f.pull("r", first.server_version, Some(&open));
    // `t4` was created after the cursor, so the replica cannot hold it.
    assert_eq!(summary(&next.records), ["-t1", "+t2", "-t3"]);

    let elsewhere = Shape {
        tables: vec![TableShape {
            table: "labels".to_owned(),
            r#where: vec![],
        }],
    };
    let none = f.pull("r", 0, Some(&elsewhere));
    assert_eq!(none.records, []);
    assert_eq!(none.server_version, 7);
}

#[test]
fn a_page_with_only_hidden_rows_still_advances_the_cursor() {
    let mut f = Fixture::new(memory());
    let rows: Vec<String> = (0..60).map(|n| format!("t{n:02}")).collect();
    let writes: Vec<_> = rows
        .iter()
        .map(|row| (row.as_str(), json!({"last": row == "t59"})))
        .collect();
    f.push("w", &writes);
    let only_last = shape(&[("last", Op::Eq, json!(true))]);
    let (mut since, mut found, mut pages) = (0, Vec::new(), 0);
    loop {
        let page = f
            .engine
            .pull_as(
                &Principal::anonymous(),
                "r",
                since,
                Some(&only_last),
                2,
                NOW,
            )
            .expect("pull");
        assert!(page.server_version > since || !page.has_more);
        since = page.server_version;
        found.extend(summary(&page.records));
        pages += 1;
        if !page.has_more {
            break;
        }
    }
    // 30 scans of two rows, up to 16 per page.
    assert_eq!((found, pages), (vec!["+t59".to_owned()], 2));
}

#[test]
fn the_view_id_changes_with_whatever_changes_the_selection() {
    struct Teams(&'static str);
    impl Policy for Teams {
        fn revision(&self) -> &'static str {
            self.0
        }
        fn authorize(&self, _: &Principal, _: &Write<'_>) -> Decision {
            Decision::Accept
        }
        fn scopes(&self, principal: &Principal) -> BTreeSet<String> {
            let teams = principal.claims.get("teams").and_then(Value::as_array);
            let teams = teams.into_iter().flatten().filter_map(Value::as_str);
            teams.map(str::to_owned).collect()
        }
    }
    let view = |revision, teams: Value, shape: Option<&Shape>| {
        let engine = memory().with_policy(Arc::new(Teams(revision)));
        let member = Principal::new("alice").with_claim("teams", teams);
        engine
            .pull_as(&member, "alice", 0, shape, 10, NOW)
            .expect("pull")
            .view_id
    };
    let open = shape(&[("done", Op::Eq, json!(false))]);
    let base = view("1", json!(["a", "b"]), None);
    assert_eq!(
        base,
        view("1", json!(["b", "a"]), None),
        "order is irrelevant"
    );
    let ids = BTreeSet::from([
        String::new(),
        base,
        view("2", json!(["a", "b"]), None),
        view("1", json!(["a"]), None),
        view("1", json!(["a", "b"]), Some(&open)),
    ]);
    assert_eq!(ids.len(), 5);
    assert_eq!(memory().pull("c", 0, 10, NOW).expect("pull").view_id, "");
}

#[test]
fn invalid_shapes_are_refused() {
    let engine = memory();
    let code = |shape: &Shape| {
        engine
            .pull_as(&Principal::anonymous(), "c", 0, Some(shape), 10, NOW)
            .expect_err("invalid")
            .code()
    };
    for (op, value) in [
        (Op::Eq, json!([1])),
        (Op::In, json!(1)),
        (Op::In, json!([[1]])),
        (Op::Lt, json!({})),
    ] {
        assert_eq!(code(&shape(&[("f", op, value)])), "invalid_shape");
    }
    assert_eq!(code(&shape(&[("", Op::Eq, json!(1))])), "invalid_shape");
    let long = "x".repeat(300);
    assert_eq!(code(&shape(&[(&long, Op::Eq, json!(1))])), "limit_exceeded");
    let many: Vec<Value> = (0..2_000).map(|n| json!(n)).collect();
    let huge = shape(&[("f", Op::In, Value::Array(many))]);
    assert_eq!(code(&huge), "limit_exceeded");
}

#[test]
fn conditions_match_the_shared_fixture() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/shapes.json");
    let cases: Vec<Value> =
        serde_json::from_str(&std::fs::read_to_string(path).expect("fixture")).expect("json");
    let rows = [
        (
            "a",
            json!({"project": "p1", "rank": 1, "done": true, "note": "x", "id": "z"}),
        ),
        (
            "b",
            json!({"project": "p2", "rank": 2.5, "done": false, "note": null}),
        ),
        ("c", json!({"project": "\u{ff5e}", "rank": "7"})),
    ];
    assert_eq!(cases.len(), 18);
    for case in cases {
        let name = case["name"].as_str().expect("name");
        let tasks = match case["field"].as_str() {
            None => shape(&[]),
            Some(field) => {
                let op: Op = serde_json::from_value(case["op"].clone()).expect("op");
                shape(&[(field, op, case["value"].clone())])
            }
        };
        let matched: Vec<&str> = rows
            .iter()
            .filter(|(id, row)| tasks.matches("tasks", id, row.as_object().expect("object")))
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(json!(matched), case["matches"], "{name}");
    }
}

/// Rows of other tables cost a shape nothing, however many there are.
#[test]
fn a_shape_reads_only_its_own_tables_in_version_order() {
    let mut engine = memory();
    let write = |id: u64, table: &str| MutationEnvelope {
        client_id: "w".to_owned(),
        mutation_id: id,
        table: table.to_owned(),
        row_id: format!("r{id}"),
        hlc: Hlc::new(NOW, 0, 7),
        patch: Some(json!({ "n": id })),
    };
    let push: Vec<_> = (1..=500)
        .map(|id| match id % 100 {
            10 => write(id, "a"),
            20 | 30 => write(id, "b"),
            _ => write(id, "noise"),
        })
        .collect();
    engine.apply_push("w", &push, NOW).expect("push");
    let shape = Shape {
        tables: ["b", "a", "b", "empty"]
            .map(|table| TableShape {
                table: table.to_owned(),
                r#where: vec![],
            })
            .to_vec(),
    };
    let (mut since, mut pages) = (0, Vec::<Vec<u64>>::new());
    loop {
        let page = engine
            .pull_as(&Principal::anonymous(), "r", since, Some(&shape), 4, NOW)
            .expect("page");
        since = page.server_version;
        pages.push(page.records.iter().map(|r| r.server_version).collect());
        if !page.has_more {
            break;
        }
    }
    let expected: [Vec<u64>; 4] = [
        vec![10, 20, 30, 110],
        vec![120, 130, 210, 220],
        vec![230, 310, 320, 330],
        vec![410, 420, 430],
    ];
    assert_eq!(pages, expected);
    assert_eq!(since, 500, "caught up with the noise as well");
}

#[test]
fn schema_two_databases_migrate_and_keep_unowned_clients() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("v2.db");
    let v2 = rusqlite::Connection::open(&path).expect("open");
    v2.execute_batch(
        r#"CREATE TABLE sync_meta (id INTEGER PRIMARY KEY CHECK (id = 1),
             server_version INTEGER NOT NULL, authority_id TEXT NOT NULL,
             compacted_through INTEGER NOT NULL DEFAULT 0, purge_floor_json TEXT);
           INSERT INTO sync_meta (id, server_version, authority_id) VALUES (1, 5, 'kept');
           CREATE TABLE client_watermarks (client_id TEXT PRIMARY KEY,
             last_mutation_id INTEGER NOT NULL);
           INSERT INTO client_watermarks VALUES ('alice', 3);
           CREATE TABLE sync_rows (table_name TEXT NOT NULL, row_id TEXT NOT NULL,
             server_version INTEGER NOT NULL, deleted INTEGER NOT NULL, data_json TEXT NOT NULL,
             clocks_json TEXT NOT NULL, committed_ms INTEGER NOT NULL,
             PRIMARY KEY (table_name, row_id));
           CREATE INDEX idx_sync_rows_version ON sync_rows(server_version);
           CREATE INDEX idx_sync_rows_tombstones ON sync_rows(committed_ms) WHERE deleted = 1;
           INSERT INTO sync_rows VALUES ('tasks', 't1', 5, 0, '{"done":false}',
             '{"fields":{"done":{"wallMs":1,"logical":0,"nodeId":1}},"upserted":{"wallMs":1,"logical":0,"nodeId":1}}', 1);
           PRAGMA user_version = 2;"#,
    )
    .expect("v2 schema");
    drop(v2);

    let engine = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("migrate");
    let mut f = Fixture::new(engine);
    assert_eq!(f.engine.authority_id(), "kept");
    f.push("alice", &[("t1", json!({"done": true}))]);
    let open = shape(&[("done", Op::Eq, json!(false))]);
    assert_eq!(f.pull("alice", 5, Some(&open)).records.len(), 1);
    assert_eq!(f.engine.client_watermark("alice").expect("watermark"), 4);
    drop(f);
    let db = rusqlite::Connection::open(&path).expect("reopen");
    let version: i64 = db
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .expect("version");
    assert_eq!(version, SCHEMA_VERSION);
}
