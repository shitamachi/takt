#![allow(clippy::unwrap_used)]
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use serde_json::json;
use takt_core::{BudgetConfig, JobId, MonitorId, ShardId, Uuid};
use takt_storage::{
    Config, LocalDisk, Storage, StorageError,
    import::{ImportTarget, RaftMember, SeedDocument, import_seed, state_digest, verify_snapshot},
};

fn sample_seed() -> SeedDocument {
    let monitor_id = Uuid::from_u128(101).to_string();
    let active_job_id = Uuid::from_u128(201).to_string();
    let failed_job_id = Uuid::from_u128(202).to_string();
    let reclaimed_job_id = Uuid::from_u128(203).to_string();
    let doc = json!({
        "schema_version": 1,
        "shard_id": 1,
        "now_ms": 1_700_000_000_000u64,
        "policies": [{
            "name": "adaptive",
            "default_cadence_ms": 5000,
            "rules": [{
                "outcome_tag": 1,
                "variant": 0,
                "next_schedule": { "kind": "fixed_delay", "delay_ms": 3000 },
                "counter_op": { "kind": "reset_all" },
                "set_class": { "kind": "to_healthy" },
                "set_condition": 0
            }]
        }],
        "quotas": [{
            "pool": "api",
            "window": 42,
            "total": 7,
            "lanes": { "primary": 5, "fallback": 2 }
        }],
        "monitors": [{
            "id": monitor_id,
            "shard_key": "group-a",
            "revision": 3,
            "status": "enabled",
            "kind": "poll",
            "initial_class": "risky",
            "current_class": "delivery",
            "execution": {
                "timeout_ms": 5000,
                "retry_delay_ms": 1000,
                "retry_backoff": { "kind": "fixed" },
                "max_failures": 3,
                "resources": [{ "resource": "slot", "units": 1, "tokens": 0, "release_early": true }]
            },
            "payload_version": 2,
            "payload_base64": BASE64.encode(b"payload-bytes"),
            "cadence": {
                "kind": "policy_driven",
                "policy_name": "adaptive",
                "phase_seed": 77,
                "healthy_class": "healthy"
            },
            "initial_due_ms": 1_700_000_000_000u64,
            "next_window": 9,
            "next_due_ms": 1_700_000_001_000u64,
            "condition": 1,
            "streak_counters": [2, 0],
            "failures": 1,
            "last_attempt": 14,
            "checkpoint": {
                "data_base64": BASE64.encode(b"buffered-sample"),
                "rebuildable": false
            }
        }],
        "jobs": [
            {
                "id": active_job_id,
                "namespace": "ns",
                "idempotency_key": "req-1",
                "kind": "fetch",
                "class": "",
                "execution": {
                    "timeout_ms": 3000,
                    "retry_delay_ms": 500,
                    "retry_backoff": { "kind": "exponential", "max_delay_ms": 5000 },
                    "max_failures": 3,
                    "resources": []
                },
                "payload_version": 1,
                "payload_base64": BASE64.encode(b"job-input"),
                "retention_hold": "until_terminal_ack",
                "exclusive_key": "key-live",
                "state": { "kind": "scheduled", "due_at_ms": 1_700_000_002_000u64 },
                "last_attempt": 1,
                "failures": 1,
                "accepted_at_index": 1,
                "accepted_term": 1,
                "checkpoint": {
                    "data_base64": BASE64.encode(b"job-cp"),
                    "rebuildable": false
                }
            },
            {
                "id": failed_job_id,
                "namespace": "ns",
                "idempotency_key": "req-2",
                "kind": "fetch",
                "class": "",
                "execution": {
                    "timeout_ms": 3000,
                    "retry_delay_ms": 500,
                    "retry_backoff": { "kind": "fixed" },
                    "max_failures": 2,
                    "resources": []
                },
                "payload_version": 1,
                "payload_base64": "",
                "retention_hold": "until_failure_ack",
                "exclusive_key": "key-failed",
                "state": {
                    "kind": "terminal",
                    "outcome": { "kind": "failed", "reason": "upstream error" },
                    "hold": "until_failure_ack"
                },
                "last_attempt": 2,
                "failures": 2,
                "accepted_at_index": 1,
                "accepted_term": 1
            }
        ],
        "receipts": [
            {
                "job_id": active_job_id,
                "namespace": "ns",
                "idempotency_key": "req-1",
                "fingerprint_hex": "1111111111111111111111111111111111111111111111111111111111111111",
                "subject": "sub-1",
                "actor": "operator",
                "parameters": "{}",
                "submitted_at_ms": 1_700_000_000_000u64,
                "accepted_at_index": 1,
                "accepted_term": 1
            },
            {
                "job_id": reclaimed_job_id,
                "namespace": "ns",
                "idempotency_key": "req-reclaimed",
                "fingerprint_hex": "2222222222222222222222222222222222222222222222222222222222222222",
                "subject": "sub-old",
                "actor": "operator",
                "parameters": "{}",
                "submitted_at_ms": 1_699_999_000_000u64,
                "accepted_at_index": 1,
                "accepted_term": 1,
                "terminal_summary": {
                    "outcome": { "kind": "succeeded" },
                    "failures": 0,
                    "last_attempt": 1
                }
            }
        ]
    });
    serde_json::from_value(doc).unwrap()
}

#[test]
fn standalone_seed_import_verify_and_open_preserves_all_state() {
    let dir = tempfile::tempdir().unwrap();
    let seed = sample_seed();
    let report = import_seed(
        seed.clone(),
        ImportTarget::Standalone {
            root: dir.path().to_path_buf(),
            node_id: [1; 16],
            budget: BudgetConfig::default(),
        },
    )
    .unwrap();
    assert_eq!(report.shard, 1);
    assert_eq!(report.term, 1);
    assert_eq!(report.index, 1);
    assert_eq!(report.policies, 1);
    assert_eq!(report.monitors, 1);
    assert_eq!(report.jobs, 2);
    assert_eq!(report.quotas, 1);
    assert_eq!(report.receipts, 2);

    // Refuses to overwrite an already-initialized shard directory.
    assert_eq!(
        import_seed(
            seed,
            ImportTarget::Standalone {
                root: dir.path().to_path_buf(),
                node_id: [1; 16],
                budget: BudgetConfig::default(),
            },
        )
        .unwrap_err(),
        StorageError::Busy
    );

    let verified = verify_snapshot(dir.path(), ShardId(1)).unwrap();
    assert_eq!(verified, report);

    let (store, state) = Storage::open(
        LocalDisk,
        dir.path(),
        [1; 16],
        ShardId(1),
        Config::default(),
    )
    .unwrap();
    assert_eq!(store.snapshot_index(), 1);
    assert_eq!(store.durable_index(), 1);
    let monitor = state.monitor(MonitorId(Uuid::from_u128(101))).unwrap();
    assert_eq!(monitor.next_window, 9);
    assert_eq!(monitor.condition, 1);
    assert_eq!(monitor.streak_counters, [2, 0]);
    assert!(monitor.has_protected_checkpoint());
    assert_eq!(
        monitor.checkpoint.as_ref().unwrap().data.as_ref(),
        b"buffered-sample"
    );
    assert_eq!(state.owner("key-failed"), Some(JobId(Uuid::from_u128(202))));
    assert_eq!(state.quota("api").unwrap().total, 7);
    assert!(state.receipt(JobId(Uuid::from_u128(203))).is_some());
    assert_eq!(
        state_digest(&state)
            .unwrap()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>(),
        report.sha256
    );
}

#[test]
fn raft_seed_import_produces_identical_digests_across_three_members() {
    let seed = sample_seed();
    let members = vec![
        RaftMember {
            id: 1,
            client_addr: "127.0.0.1:7201".into(),
            raft_addr: "127.0.0.1:7301".into(),
        },
        RaftMember {
            id: 2,
            client_addr: "127.0.0.1:7202".into(),
            raft_addr: "127.0.0.1:7302".into(),
        },
        RaftMember {
            id: 3,
            client_addr: "127.0.0.1:7203".into(),
            raft_addr: "127.0.0.1:7303".into(),
        },
    ];
    let mut reports = Vec::new();
    for node_id in 1..=3 {
        let dir = tempfile::tempdir().unwrap();
        let rep = import_seed(
            seed.clone(),
            ImportTarget::Raft {
                root: dir.path().to_path_buf(),
                total_shards: 1,
                cluster_id: "cutover-test".into(),
                node_id,
                bootstrap_node: 1,
                members: members.clone(),
                budget: BudgetConfig::default(),
            },
        )
        .unwrap();
        assert_eq!(verify_snapshot(dir.path(), ShardId(1)).unwrap(), rep);
        reports.push(rep);
    }
    assert!(reports.windows(2).all(|w| w.first() == w.last()));
    assert_eq!(reports.len(), 3);
}
