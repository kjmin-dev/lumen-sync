//! Byte-exact `LS` frame fixtures shared with `packages/core/test/wire.test.ts`.
//!
//! Regenerate after an intentional wire change with
//! `LUMEN_SYNC_BLESS=1 cargo test -p lumen-sync-core --test wire_fixtures`.

use std::fmt::Write as _;
use std::path::PathBuf;

use lumen_sync_core::{
    AuthorityClock, Condition, DeltaRecord, Hlc, MutationEnvelope, Op, PresenceState, PushReceipt,
    Rejection, Shape, SyncFrame, TableShape,
};
use serde_json::json;

fn fixtures() -> Vec<(&'static str, SyncFrame)> {
    vec![
        (
            "push",
            SyncFrame::Push {
                client_id: "client-a".to_owned(),
                mutations: vec![
                    MutationEnvelope {
                        client_id: "client-a".to_owned(),
                        mutation_id: 1,
                        table: "issues".to_owned(),
                        row_id: "iss-1".to_owned(),
                        hlc: Hlc::new(1_764_590_000_000, 2, 101),
                        // Keys are sorted, so the bytes are the same whether or not another crate in
                        // the build (GPUI does) enables `serde_json/preserve_order`.
                        patch: Some(json!({"done": false, "rank": 1.5, "title": "Wire parity"})),
                    },
                    MutationEnvelope {
                        client_id: "client-a".to_owned(),
                        mutation_id: 2,
                        table: "issues".to_owned(),
                        row_id: "iss-0".to_owned(),
                        hlc: Hlc::new(1_764_590_000_001, 0, 101),
                        patch: None,
                    },
                ],
                authority_id: Some("5f0c2a9e41d84b7c9a1e3d6b8f2c4e10".to_owned()),
            },
        ),
        (
            "push_ack",
            SyncFrame::PushAck {
                receipt: PushReceipt {
                    server_version: 9,
                    last_mutation_id: 2,
                    applied_count: 1,
                    deduplicated_count: 1,
                    rejections: vec![Rejection {
                        mutation_id: 2,
                        table: "issues".to_owned(),
                        row_id: "iss-0".to_owned(),
                        reason: "only the owner may delete an issue".to_owned(),
                    }],
                },
            },
        ),
        (
            "pull_request",
            SyncFrame::PullRequest {
                since_version: 7,
                client_id: "client-b".to_owned(),
                shape: None,
            },
        ),
        (
            "pull_request_shape",
            SyncFrame::PullRequest {
                since_version: 0,
                client_id: "client-b".to_owned(),
                shape: Some(Shape {
                    tables: vec![
                        TableShape {
                            table: "issues".to_owned(),
                            r#where: vec![
                                Condition {
                                    field: "done".to_owned(),
                                    op: Op::Eq,
                                    value: json!(false),
                                },
                                Condition {
                                    field: "project".to_owned(),
                                    op: Op::In,
                                    value: json!(["p-1", "p-2"]),
                                },
                            ],
                        },
                        TableShape {
                            table: "labels".to_owned(),
                            r#where: vec![],
                        },
                    ],
                }),
            },
        ),
        (
            "pull_delta",
            SyncFrame::PullDelta {
                server_version: 9,
                last_mutation_id: 2,
                records: vec![
                    DeltaRecord {
                        server_version: 8,
                        table: "issues".to_owned(),
                        row_id: "iss-0".to_owned(),
                        hlc: Hlc::new(1_764_590_000_001, 0, 101),
                        deleted: true,
                        data: json!({}),
                    },
                    DeltaRecord {
                        server_version: 9,
                        table: "issues".to_owned(),
                        row_id: "iss-1".to_owned(),
                        hlc: Hlc::new(1_764_590_000_000, 2, 101),
                        deleted: false,
                        data: json!({"done": false, "note": null, "rank": 1.5, "title": "Wire parity"}),
                    },
                ],
                has_more: true,
                authority_id: "5f0c2a9e41d84b7c9a1e3d6b8f2c4e10".to_owned(),
                compacted_through: 4,
                view_id: "8c5d1f0e2b7a9634".to_owned(),
                clock: AuthorityClock {
                    now_ms: 1_764_590_000_200,
                    max_drift_ms: 60_000,
                },
            },
        ),
        (
            "presence",
            SyncFrame::Presence {
                state: PresenceState {
                    room: "board-1".to_owned(),
                    client_id: "client-a".to_owned(),
                    cursor_x: -12,
                    cursor_y: 480,
                    selection_id: None,
                    left: false,
                },
            },
        ),
        (
            "ping",
            SyncFrame::Ping {
                sent_at_ms: 1_764_590_000_123,
            },
        ),
        (
            "pong",
            SyncFrame::Pong {
                sent_at_ms: 1_764_590_000_123,
            },
        ),
        (
            "error",
            SyncFrame::Error {
                code: "mutation_gap".to_owned(),
                message: "expected mutation_id 3, received 5".to_owned(),
            },
        ),
    ]
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/wire")
        .join(format!("{name}.hex"))
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2 + 1);
    for b in bytes {
        write!(out, "{b:02x}").expect("write");
    }
    out.push('\n');
    out
}

fn from_hex(text: &str) -> Vec<u8> {
    let text = text.trim();
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("hex"))
        .collect()
}

#[test]
fn frames_match_shared_byte_fixtures() {
    let bless = std::env::var_os("LUMEN_SYNC_BLESS").is_some();
    for (name, frame) in fixtures() {
        let encoded = frame.encode().expect("encode");
        let path = fixture_path(name);
        if bless {
            std::fs::write(&path, to_hex(&encoded)).expect("write fixture");
            continue;
        }
        let stored = from_hex(&std::fs::read_to_string(&path).expect("read fixture"));
        assert_eq!(
            encoded, stored,
            "{name}: encoding drifted from fixtures/wire/{name}.hex"
        );
        assert_eq!(SyncFrame::decode(&stored).expect("decode"), frame, "{name}");
    }
}
