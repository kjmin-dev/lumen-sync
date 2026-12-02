//! `docs/design.md` §6 gate: 100 mutations committed in one SQLite WAL transaction, p95 <= 2.5 ms.
//!
//! Timing depends on the machine, so the gate is `#[ignore]`d in CI. Run it with
//! `mise run bench` (release build).

use std::time::{Duration, Instant};

use lumen_sync_core::{Hlc, MutationEnvelope, SqliteAuthorityEngine};
use serde_json::json;

const BATCH: u64 = 100;
const BATCHES: u64 = 300;
const WARMUP: u64 = 20;
const NOW: u64 = 1_764_590_000_000;
const P95_GATE: Duration = Duration::from_micros(2_500);

#[test]
#[ignore = "timing gate; run with `mise run bench`"]
fn batch_push_of_100_mutations_commits_within_p95_gate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut engine =
        SqliteAuthorityEngine::open(dir.path().join("gate.db"), 1, 60_000).expect("open");
    let mut samples = Vec::with_capacity(BATCHES as usize);

    for batch in 0..WARMUP + BATCHES {
        let mutations: Vec<_> = (0..BATCH)
            .map(|i| {
                let id = batch * BATCH + i + 1;
                MutationEnvelope {
                    client_id: "gate".to_owned(),
                    mutation_id: id,
                    table: "issues".to_owned(),
                    // 1,000 hot rows: most mutations merge into an existing row.
                    row_id: format!("iss-{}", id % 1_000),
                    hlc: Hlc::new(NOW + id, 0, 7),
                    patch: Some(
                        json!({"title": format!("edit {id}"), "done": id.is_multiple_of(2)}),
                    ),
                }
            })
            .collect();
        let started = Instant::now();
        let receipt = engine
            .apply_push("gate", &mutations, NOW + 1_000_000)
            .expect("push");
        let elapsed = started.elapsed();
        assert_eq!(receipt.applied_count, BATCH as u32);
        if batch >= WARMUP {
            samples.push(elapsed);
        }
    }

    samples.sort();
    let pick = |q: f64| samples[((samples.len() as f64 * q) as usize).min(samples.len() - 1)];
    let (p50, p95, p99) = (pick(0.50), pick(0.95), pick(0.99));
    println!(
        "authority batch push (100 mutations, WAL file): p50 {p50:?} · p95 {p95:?} · p99 {p99:?}"
    );
    assert!(p95 <= P95_GATE, "p95 {p95:?} exceeds {P95_GATE:?}");
}
