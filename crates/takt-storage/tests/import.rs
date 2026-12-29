#![allow(clippy::unwrap_used)]
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use serde_json::json;
use takt_core::{BudgetConfig, JobId, MonitorId, SeedBuilder, ShardId, Timestamp, Uuid};
use takt_storage::{
    Config, LocalDisk, Storage, StorageError,
    import::{
        ImportTarget, RaftMember, SeedCadence, SeedClassTransition, SeedDocument, SeedSummary,
        SeedTerminalOutcome, build_state, import_seed, state_digest, verify_snapshot,
    },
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

#[test]
fn permuting_seed_collections_preserves_every_intern_binding() {
    let mut seed = sample_seed();
    let mut policy = seed.policies.first().unwrap().clone();
    policy.name = "alternate".into();
    let mut rule = policy.rules.first().unwrap().clone();
    rule.set_class = SeedClassTransition::ToFixed {
        class: "cold".into(),
    };
    rule.variant = 2;
    policy.rules.push(rule.clone());
    rule.set_class = SeedClassTransition::ToFixed {
        class: "hot".into(),
    };
    rule.variant = 1;
    policy.rules.push(rule);
    seed.policies.push(policy);

    let mut monitor = seed.monitors.first().unwrap().clone();
    monitor.id = Uuid::from_u128(102).to_string();
    monitor.kind = "sample".into();
    monitor.initial_class = "normal".into();
    monitor.current_class = "busy".into();
    monitor.execution.timeout_ms += 1;
    let mut extra = monitor.execution.resources.first().unwrap().clone();
    extra.resource = "network".into();
    monitor.execution.resources.push(extra);
    monitor.cadence = SeedCadence::PolicyDriven {
        policy_name: "alternate".into(),
        phase_seed: 88,
        healthy_class: "recovered".into(),
    };
    seed.monitors.push(monitor);
    let job = seed.jobs.last_mut().unwrap();
    job.kind = "other".into();
    job.class = "low".into();
    seed.jobs.first_mut().unwrap().class = "high".into();
    let mut quota = seed.quotas.first().unwrap().clone();
    quota.pool = "other".into();
    seed.quotas.push(quota);

    let expected = build_state(seed.clone(), BudgetConfig::default()).unwrap();
    seed.policies.reverse();
    for policy in &mut seed.policies {
        policy.rules.reverse();
    }
    seed.monitors.reverse();
    for monitor in &mut seed.monitors {
        monitor.execution.resources.reverse();
    }
    seed.jobs.reverse();
    seed.quotas.reverse();
    seed.receipts.reverse();
    let actual = build_state(seed, BudgetConfig::default()).unwrap();

    assert!(expected.kind_names().eq(actual.kind_names()));
    assert!(expected.class_names().eq(actual.class_names()));
    assert!(expected.executions().eq(actual.executions()));
    for policy in expected.policies() {
        let id = expected.policy_id(&policy.name).unwrap();
        assert_eq!(actual.policy_id(&policy.name), Some(id));
        assert!(actual.policy(id) == Some(policy));
    }
    for m in expected.monitors() {
        assert!(actual.monitor(m.id) == Some(m));
    }
    for j in expected.jobs() {
        assert!(actual.job(j.id) == Some(j));
    }
    assert_eq!(
        state_digest(&expected).unwrap(),
        state_digest(&actual).unwrap()
    );
}

#[test]
fn verification_binds_even_unused_intern_ids_and_admission_limits() {
    // Model pre-canonicalization images. Their visible rows are identical,
    // but the same next delta would resolve ID 0 to different kinds.
    let digest = |names: [&str; 2], capacity| {
        let mut builder = SeedBuilder::new(
            ShardId(1),
            1,
            1,
            Timestamp(1000),
            BudgetConfig {
                capacity,
                ..BudgetConfig::default()
            },
        )
        .unwrap();
        for name in names {
            builder.intern_kind(name.into()).unwrap();
        }
        state_digest(&builder.finish()).unwrap()
    };
    let original = digest(["alpha", "beta"], 100);
    assert_ne!(original, digest(["beta", "alpha"], 100));
    assert_ne!(original, digest(["alpha", "beta"], 101));
}

fn rejects_before_writing(seed: SeedDocument) {
    let dir = tempfile::tempdir().unwrap();
    let target = ImportTarget::Standalone {
        root: dir.path().to_path_buf(),
        node_id: [1; 16],
        budget: BudgetConfig::default(),
    };
    assert_eq!(
        import_seed(seed, target).unwrap_err(),
        StorageError::Invalid
    );
    assert!(dir.path().read_dir().unwrap().next().is_none());
}

#[test]
fn retained_receipt_requires_a_resolvable_terminal_summary() {
    let mut seed = sample_seed();
    seed.jobs.clear();
    seed.receipts.remove(0);
    let state = build_state(seed.clone(), BudgetConfig::default()).unwrap();
    let id = JobId(Uuid::from_u128(203));
    assert!(state.job(id).is_none());
    assert!(state.receipt(id).unwrap().terminal_summary.is_some());

    seed.receipts.first_mut().unwrap().terminal_summary = None;
    rejects_before_writing(seed);
}

#[test]
fn attached_receipts_must_match_the_job_identity_position_and_phase() {
    let invalid = |change: fn(&mut takt_storage::import::SeedReceipt)| {
        let mut seed = sample_seed();
        change(seed.receipts.first_mut().unwrap());
        rejects_before_writing(seed);
    };
    invalid(|r| r.idempotency_key = "conflict".into());
    invalid(|r| r.accepted_term += 1);
    invalid(|r| r.accepted_at_index += 1);
    invalid(|r| r.fingerprint_hex = "+1".repeat(32));
    invalid(|r| {
        r.terminal_summary = Some(SeedSummary {
            outcome: SeedTerminalOutcome::Succeeded,
            failures: 0,
            last_attempt: 1,
        });
    });

    let mut seed = sample_seed();
    let job = seed.jobs.last().unwrap();
    let receipt = seed.receipts.last_mut().unwrap();
    receipt.job_id.clone_from(&job.id);
    receipt.idempotency_key.clone_from(&job.idempotency_key);
    receipt.terminal_summary = Some(SeedSummary {
        outcome: SeedTerminalOutcome::Failed {
            reason: "upstream error".into(),
        },
        failures: job.failures,
        last_attempt: job.last_attempt,
    });
    build_state(seed.clone(), BudgetConfig::default()).unwrap();

    let invalid_summary = |change: fn(&mut SeedSummary)| {
        let mut bad = seed.clone();
        let receipt = bad.receipts.last_mut().unwrap();
        change(receipt.terminal_summary.as_mut().unwrap());
        rejects_before_writing(bad);
    };
    invalid_summary(|summary| summary.failures += 1);
    invalid_summary(|summary| summary.last_attempt += 1);
    invalid_summary(|summary| summary.outcome = SeedTerminalOutcome::Succeeded);
    invalid_summary(|summary| {
        summary.outcome = SeedTerminalOutcome::Failed {
            reason: "other".into(),
        }
    });
    seed.receipts.last_mut().unwrap().terminal_summary = None;
    rejects_before_writing(seed);
}

#[test]
fn named_admission_reserves_its_ids_before_import_and_survives_reopen() {
    use takt_core::{
        ClassId, Command, CoreError, JobSpec, KindId, RequestKey, RetentionHold, StageResult,
        TxOverlay,
    };
    use takt_storage::{AdmissionPlan, import::import_seed_with_admission};

    let dir = tempfile::tempdir().unwrap();
    let plan = |kind: &str| -> AdmissionPlan {
        serde_json::from_value(json!({
            "limited": { "kinds": [kind], "classes": ["batch"], "max_unfinished": 1 }
        }))
        .unwrap()
    };
    let mut seed = sample_seed();
    seed.jobs.first_mut().unwrap().class = "batch".into();
    let target = ImportTarget::Standalone {
        root: dir.path().to_path_buf(),
        node_id: [2; 16],
        budget: BudgetConfig::default(),
    };
    let report = import_seed_with_admission(seed, target, &plan("fetch")).unwrap();
    assert_eq!(verify_snapshot(dir.path(), ShardId(1)).unwrap(), report);

    let open = |admission| {
        let mut cfg = Config::default();
        cfg.admission = admission;
        Storage::open(LocalDisk, dir.path(), [2; 16], ShardId(1), cfg)
    };
    // These selectors compile to identical numbers but bind different names.
    assert!(matches!(open(plan("poll")), Err(StorageError::Identity)));
    let (_store, state) = open(plan("fetch")).unwrap();
    let job = state.job(JobId(Uuid::from_u128(201))).unwrap();
    assert_eq!(job.work.kind, KindId(0));
    assert_eq!(job.work.class, ClassId(1));

    let submit = |class| {
        Command::SubmitJob(JobSpec {
            id: JobId(Uuid::from_u128(204)),
            key: RequestKey {
                namespace: "ns".into(),
                idempotency_key: "req-4".into(),
            },
            work: takt_core::Work {
                class,
                ..job.work.clone()
            },
            due_at: state.now(),
            hold: RetentionHold::Reclaimable,
            exclusive_key: None,
            quota: None,
            receipt: None,
        })
    };
    let mut tx = TxOverlay::new(&state, state.term(), state.now()).unwrap();
    assert_eq!(tx.stage(submit(job.work.class)), Err(CoreError::Capacity));
    assert_eq!(tx.stage(submit(ClassId(0))), Ok(StageResult::Applied));
}

#[test]
fn imported_reclaim_order_precedes_live_writes_across_snapshot_recovery() {
    use takt_core::{Command, Restore, ShardState, StageResult, TxOverlay};
    use takt_storage::import::{SeedJobState, SeedRetentionHold};

    fn apply(s: &mut ShardState, cmd: Command) -> StageResult {
        let mut tx = TxOverlay::new(s, s.term(), s.now()).unwrap();
        let result = tx.stage(cmd).unwrap();
        s.apply_batch(&tx.into_delta_batch());
        result
    }

    let mut seed = sample_seed();
    let active = seed.jobs.first_mut().unwrap();
    active.retention_hold = SeedRetentionHold::Reclaimable;
    let old = seed.jobs.last_mut().unwrap();
    old.retention_hold = SeedRetentionHold::Reclaimable;
    old.state = SeedJobState::Terminal {
        outcome: SeedTerminalOutcome::Succeeded,
        hold: SeedRetentionHold::Reclaimable,
    };
    old.reclaim_order = Some((99, 5));
    let mut earlier = old.clone();
    earlier.id = Uuid::from_u128(205).to_string();
    earlier.idempotency_key = "req-5".into();
    earlier.reclaim_order = Some((99, 3));
    let mut tied = earlier.clone();
    tied.id = Uuid::from_u128(204).to_string();
    tied.idempotency_key = "req-4".into();
    seed.jobs.extend([earlier, tied]);

    let mut live = build_state(seed, BudgetConfig::default()).unwrap();
    let id = |n| JobId(Uuid::from_u128(n));
    apply(&mut live, Command::CancelJob(id(201)));
    let mut restore = Restore::new(live.begin_cut().unwrap()).unwrap();
    while let Some(chunk) = live.capture(1) {
        restore.extend(chunk);
    }
    let mut recovered = restore.finish();
    for victim in [204, 205, 202, 201] {
        for state in [&mut live, &mut recovered] {
            assert_eq!(
                apply(state, Command::ReclaimJobs(1)),
                StageResult::Reclaimed(1)
            );
            assert!(
                state.job(id(victim)).is_none(),
                "expected reclaim of {victim}"
            );
        }
        assert_eq!(
            state_digest(&live).unwrap(),
            state_digest(&recovered).unwrap()
        );
    }
}

#[test]
fn portable_suspension_preserves_an_unfinished_round_without_progress() {
    use takt_core::MonitorRound;
    use takt_storage::import::SeedMonitorRound;
    let mut seed = sample_seed();
    let row = seed.monitors.first_mut().unwrap();
    assert!(matches!(row.round, SeedMonitorRound::Idle));
    row.round = SeedMonitorRound::Suspended;
    row.checkpoint = None;
    let expected = build_state(seed.clone(), BudgetConfig::default()).unwrap();
    let m = expected.monitors().next().unwrap();
    assert!(matches!(m.round, MonitorRound::Suspended));
    assert_eq!(m.leases(), 0);
    let mut idle = seed.clone();
    idle.monitors.first_mut().unwrap().round = SeedMonitorRound::Idle;
    let idle = build_state(idle, BudgetConfig::default()).unwrap();
    assert_ne!(
        state_digest(&expected).unwrap(),
        state_digest(&idle).unwrap()
    );
    let row = seed.monitors.first_mut().unwrap();
    row.next_due_ms = None;
    assert!(build_state(seed, BudgetConfig::default()).is_err());
}
