#![allow(clippy::unwrap_used)]
use serde_json::{Value, json};
use takt_core::{BudgetConfig, Command, ShardId, Timestamp, TxOverlay};
use takt_storage::{AdmissionPlan, Config, LocalDisk, Storage, StorageError};

fn plan(v: Value) -> AdmissionPlan {
    serde_json::from_value(v).unwrap()
}

#[test]
fn reject_invalid_selectors_and_double_reservations() {
    let rule = json!({"max_unfinished": 2, "kinds":["batch"],"reserved_slots":1});
    for input in [
        json!({"all":rule}),
        json!({"bad name":rule}),
        json!({"a":rule, "b":rule}),
        json!({"a":rule,"b":{"max_unfinished":1,"reserved_slots":1,"kinds":["batch"],"classes":["x"]}}),
        json!({"g":{"kinds":[],"max_unfinished":1}}),
        json!({"g":{"kinds":["a"],"classes":[],"max_unfinished":1}}),
        json!({"g":{"kinds":["a"],"classes":["!"],"max_unfinished":1}}),
        json!({"g":{"kinds":["a"],"max_unfinished":1,"reserved_slots":2}}),
        json!({"g":{"kinds":["a"],"max_unfinished":4,"reserved_slots":3}}),
    ] {
        let budget = BudgetConfig {
            capacity: 2,
            ..Default::default()
        };
        assert!(matches!(
            plan(input).compile(budget),
            Err(StorageError::Invalid)
        ));
    }
    let p = plan(
        json!({"left":{"kinds":["k"],"classes":[""],"reserved_slots":1,"max_unfinished":1},
                       "right":{"kinds":["k"],"classes":["fast"],"reserved_slots":1,"max_unfinished":1}}),
    );
    let budget = p.compile(BudgetConfig::default()).unwrap();
    assert!(matches!(p.compile(budget), Err(StorageError::Invalid)));
}

#[test]
fn dictionary_prefix_survives_wal_only_restart_and_cannot_be_rebound() {
    let dir = tempfile::tempdir().unwrap();
    let open = |names: Value, capacity| {
        let mut config = Config::default();
        config.budget.capacity = capacity;
        config.admission =
            plan(json!({"slow":{"kinds":names,"classes":["slow",""],"max_unfinished":4}}));
        Storage::open(LocalDisk, dir.path(), [1; 16], ShardId(1), config)
    };
    let (store, state) = open(json!(["b", "a"]), 6).unwrap();
    assert!(state.kind_names().eq(["a", "b"]));
    assert!(state.class_names().eq(["", "slow"]));
    let mut tx = TxOverlay::new(&state, 1, Timestamp(1)).unwrap();
    tx.stage(Command::InternKind("c".into())).unwrap();
    tx.stage(Command::InternClass("fast".into())).unwrap();
    let delta = tx.into_delta_batch();
    store.writer.submit(delta.into()).unwrap().wait().unwrap();
    drop(store);
    let (store, state) = open(json!(["a", "b"]), 6).unwrap();
    assert!(state.kind_names().eq(["a", "b", "c"]));
    assert!(state.class_names().eq(["", "slow", "fast"]));
    drop(store);
    assert!(matches!(
        open(json!(["a", "d"]), 6),
        Err(StorageError::Identity)
    ));
    assert!(matches!(
        open(json!(["a", "b"]), 7),
        Err(StorageError::Identity)
    ));
}
