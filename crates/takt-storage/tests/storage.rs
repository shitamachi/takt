#![allow(clippy::unwrap_used, clippy::panic)]
use proptest::prelude::*;
use std::{io::IoSlice, path::Path, sync::Arc, thread};
use takt_core::*;
use takt_storage::*;

const WAL: &str = "node/shards/shard-00000001/wal";
const SNAP: &str = "node/shards/shard-00000001/snapshots";
const FIRST: &str = "0000000000000001.seg";
fn open(d: &SimDisk, cfg: Config) -> Result<(Storage<SimDisk>, ShardState)> {
    Storage::open(d.clone(), Path::new("node"), [1; 16], ShardId(1), cfg)
}
fn plan(s: &ShardState, cmd: Command) -> Arc<CommittedDelta> {
    let mut tx = TxOverlay::new(s, 1, Timestamp(s.index())).unwrap();
    tx.stage(cmd).unwrap();
    Arc::new(tx.into_delta_batch())
}
fn append<D: WalIo>(store: &Storage<D>, s: &mut ShardState, cmd: Command) -> Result<()> {
    let b = plan(s, cmd);
    store.writer.submit(b.clone())?.wait()?;
    s.apply_batch(&b);
    Ok(())
}
fn add(store: &Storage<SimDisk>, s: &mut ShardState, n: usize) {
    for _ in 0..n {
        append(store, s, Command::InternKind(format!("k{}", s.index()))).unwrap();
    }
}
fn publish(store: &mut Storage<SimDisk>, s: &mut ShardState) -> Result<u64> {
    for _ in 0..1000000 {
        if let SnapshotProgress::Published(i) = store.pump(s)? {
            return Ok(i);
        }
        thread::yield_now();
    }
    Err(StorageError::Interrupted)
}
fn small() -> Config {
    Config {
        segment_bytes: 128,
        ..Default::default()
    }
}
#[test]
fn node_lock_and_identity() {
    let d = SimDisk::default();
    let (a, _) = open(&d, Config::default()).unwrap();
    assert!(matches!(
        open(&d, Config::default()),
        Err(StorageError::Locked)
    ));
    drop(a);
    assert!(matches!(
        Storage::open(d, Path::new("node"), [2; 16], ShardId(1), Config::default()),
        Err(StorageError::Identity)
    ));
}
#[test]
fn unsynced_file_and_rename_are_independent() {
    let d = SimDisk::default();
    let dir = Path::new("dir");
    let a = dir.join("a");
    let b = dir.join("b");
    let mut f = d.open_or_create(&a).unwrap();
    d.latencies(vec![10, 7], vec![30]);
    f.write_vectored_all(&[IoSlice::new(b"one")]).unwrap();
    f.sync_data().unwrap();
    d.sync_dir(dir).unwrap();
    f.write_vectored_all(&[IoSlice::new(b"two")]).unwrap();
    d.rename(&a, &b).unwrap();
    d.crash();
    assert_eq!(d.elapsed_micros(), 47);
    assert_eq!(d.open(&a).unwrap().len().unwrap(), 3);
    assert!(d.open(&b).is_err());
}
#[test]
fn io_error_fences_writer_and_preserves_durable_prefix() {
    for sync in [false, true] {
        let d = SimDisk::default();
        let (store, mut s) = open(&d, Config::default()).unwrap();
        add(&store, &mut s, 4);
        if sync {
            d.fail_next_sync()
        } else {
            d.enospc_after(11)
        }
        assert_eq!(
            append(&store, &mut s, Command::InternKind("no".into())),
            Err(StorageError::Fenced)
        );
        assert_eq!(
            append(&store, &mut s, Command::InternKind("again".into())),
            Err(StorageError::Fenced)
        );
        drop(store);
        d.crash();
        let (_, restored) = open(&d, Config::default()).unwrap();
        assert_eq!(restored.index(), 4);
        assert_eq!(restored.kind("no"), None);
    }
}
#[test]
fn every_partial_header_and_body_is_repaired_at_exact_offset() {
    for offset in 0..39 {
        let d = SimDisk::default();
        let (store, mut s) = open(&d, Config::default()).unwrap();
        add(&store, &mut s, 2);
        let len = store.used_wal_bytes();
        d.power_cut_after(offset);
        assert_eq!(
            append(&store, &mut s, Command::InternKind("partial".into())),
            Err(StorageError::Fenced)
        );
        drop(store);
        d.crash();
        let (store, mut restored) = open(&d, Config::default()).unwrap();
        assert_eq!(restored.index(), 2);
        assert_eq!(store.used_wal_bytes(), len);
        add(&store, &mut restored, 1);
    }
}
#[test]
fn middle_segment_or_later_frame_forbids_salvage() {
    for cfg in [small(), Config::default()] {
        for byte in [0, 4, 12, 16, 32, 36, 48, 52, 56] {
            let d = SimDisk::default();
            let (store, mut s) = open(&d, cfg.clone()).unwrap();
            add(&store, &mut s, 6);
            drop(store);
            d.flip(&Path::new(WAL).join(FIRST), byte).unwrap();
            assert!(matches!(
                open(&d, cfg.clone()),
                Err(StorageError::Corrupted)
            ));
        }
    }
}
#[test]
fn missing_segment_and_directory_barrier_failure() {
    let d = SimDisk::default();
    let (store, mut s) = open(&d, small()).unwrap();
    add(&store, &mut s, 8);
    drop(store);
    let mut names = d.list_dir(Path::new(WAL)).unwrap();
    names.sort();
    d.remove(&Path::new(WAL).join(names.get(1).unwrap()))
        .unwrap();
    assert!(matches!(open(&d, small()), Err(StorageError::Corrupted)));
    let d = SimDisk::default();
    let (store, mut s) = open(&d, small()).unwrap();
    add(&store, &mut s, 2);
    d.fail_next_dir_sync();
    assert_eq!(
        append(&store, &mut s, Command::InternKind("x".into())),
        Err(StorageError::Fenced)
    );
    drop(store);
    d.crash();
    assert_eq!(open(&d, small()).unwrap().1.index(), 2);
}
#[test]
fn async_cut_replays_tail_and_purges_only_sealed_prefix() {
    let d = SimDisk::default();
    let cfg = Config {
        snapshot_threshold_bytes: 1,
        ..small()
    };
    let (mut store, mut s) = open(&d, cfg.clone()).unwrap();
    add(&store, &mut s, 10);
    assert!(store.snapshot_due());
    assert_eq!(store.pump(&mut s).unwrap(), SnapshotProgress::Capturing);
    add(&store, &mut s, 3);
    assert_eq!(publish(&mut store, &mut s).unwrap(), 10);
    let bytes = store.used_wal_bytes();
    drop(store);
    d.crash();
    assert!(d.open(&Path::new(WAL).join(FIRST)).is_err());
    let (store, r) = open(&d, cfg).unwrap();
    assert_eq!(store.used_wal_bytes(), bytes);
    assert_eq!(r.index(), 13);
    for i in 0..13 {
        assert_eq!(r.kind(&format!("k{i}")), Some(KindId(i)));
    }
}
#[test]
fn incomplete_snapshot_never_displaces_published_cut() {
    for mode in 0..4 {
        let d = SimDisk::default();
        let (mut store, mut s) = open(&d, small()).unwrap();
        add(&store, &mut s, 6);
        store.start_snapshot(&mut s).unwrap();
        publish(&mut store, &mut s).unwrap();
        add(&store, &mut s, 6);
        match mode {
            0 => d.enospc_after(7),
            1 => d.fail_next_sync(),
            2 => d.fail_next_dir_sync(),
            _ => d.power_cut_after(15),
        }
        store.start_snapshot(&mut s).unwrap();
        assert!(publish(&mut store, &mut s).is_err());
        drop(store);
        d.crash();
        let (_, recovered) = open(&d, small()).unwrap();
        assert_eq!(recovered.index(), 12);
        assert_eq!(recovered.kind("k11"), Some(KindId(11)));
    }
}
#[test]
fn manifest_and_compressed_hash_are_verified() {
    for manifest in [false, true] {
        let d = SimDisk::default();
        let (mut store, mut s) = open(&d, small()).unwrap();
        add(&store, &mut s, 8);
        store.start_snapshot(&mut s).unwrap();
        publish(&mut store, &mut s).unwrap();
        drop(store);
        let dir = Path::new(SNAP);
        let file = d
            .list_dir(dir)
            .unwrap()
            .into_iter()
            .find(|f| f.ends_with(if manifest { ".bin" } else { ".zst" }))
            .unwrap();
        d.flip(&dir.join(file), 9).unwrap();
        assert!(matches!(open(&d, small()), Err(StorageError::Corrupted)));
    }
}
#[test]
fn real_filesystem_lock_rollover_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Storage::open(LocalDisk, dir.path(), [8; 16], ShardId(1), small());
    let (store, mut s) = open().unwrap();
    assert!(matches!(open(), Err(StorageError::Locked)));
    for i in 0..5 {
        append(&store, &mut s, Command::InternClass(format!("c{i}"))).unwrap();
    }
    drop(store);
    assert_eq!(open().unwrap().1.class("c4"), Some(ClassId(5)));
}

proptest! {
    #[test]
    fn crashes_preserve_acknowledged_prefix(count in 1usize..20,cut in 0usize..44,seg in 90u64..360){
        let d=SimDisk::default();
        let cfg=Config{segment_bytes:seg,..Default::default()};
        let (store,mut s)=open(&d,cfg.clone()).unwrap();
        add(&store,&mut s,count);
        d.power_cut_after(cut);
        let ack=append(&store,&mut s,Command::InternKind("last".into())).is_ok();
        drop(store);d.crash();
        let (_,r)=open(&d,cfg).unwrap();
        prop_assert!(r.index()>=count as u64+u64::from(ack));
        prop_assert!(r.index()<=count as u64+1);
        for i in 0..count{prop_assert_eq!(r.kind(&format!("k{i}")),Some(KindId(i as u16)));}
    }
}
fn init(store: &Storage<SimDisk>, state: &mut ShardState) {
    add(store, state, 1);
    append(
        store,
        state,
        Command::InternExecution(ExecutionSpec {
            timeout_ms: 20,
            retry_delay_ms: 10,
            retry_backoff: RetryBackoff::Fixed,
            max_failures: 2,
            resources: Default::default(),
        }),
    )
    .unwrap();
}
fn submit(i: u128) -> Command {
    Command::SubmitJob(JobSpec {
        id: JobId(Uuid::from_u128(i)),
        key: RequestKey {
            namespace: "n".into(),
            idempotency_key: i.to_string(),
        },
        work: Work {
            kind: KindId(0),
            class: ClassId(0),
            exec_spec: ExecutionSpecId(0),
            payload_version: 1,
            payload: Bytes::from_static(b"example"),
        },
        due_at: Timestamp(0),
        hold: RetentionHold::Reclaimable,
        exclusive_key: Some(i.to_string()),
        quota: Some(QuotaCharge {
            pool: "pool".into(),
            window: 1,
            lane: "lane".into(),
            units: 1,
            pool_limit: 100,
            lane_limit: 100,
        }),
        receipt: Some(ReceiptSpec {
            fingerprint: [1; 32],
            subject: "test".into(),
            actor: String::new(),
            parameters: String::new(),
            submitted_at: Timestamp(0),
        }),
    })
}
#[test]
fn soft_admission_and_hard_limits_leave_completion_reserve() {
    let d = SimDisk::default();
    let cfg = Config {
        segment_bytes: 1024,
        max_wal_bytes: 4096,
        ..Default::default()
    };
    let (store, mut s) = open(&d, cfg).unwrap();
    init(&store, &mut s);
    append(&store, &mut s, submit(1)).unwrap();
    while store.used_wal_bytes() < 3072 {
        add(&store, &mut s, 1);
    }
    assert!(store.snapshot_due());
    assert_eq!(
        append(&store, &mut s, submit(2)),
        Err(StorageError::StoragePressure)
    );
    append(
        &store,
        &mut s,
        Command::CancelJob(JobId(Uuid::from_u128(1))),
    )
    .unwrap();
    for i in 0..100 {
        if append(&store, &mut s, Command::InternClass(format!("x{i}")))
            == Err(StorageError::StoragePressure)
        {
            assert!(store.used_wal_bytes() <= 4096);
            return;
        }
    }
    panic!("hard limit did not fire");
}
#[test]
fn cut_plus_tail_restores_fifo_guards_quota_and_receipts() {
    let d = SimDisk::default();
    let cfg = Config {
        segment_bytes: 512,
        ..Default::default()
    };
    let (mut store, mut s) = open(&d, cfg.clone()).unwrap();
    init(&store, &mut s);
    for i in 1..=4 {
        append(&store, &mut s, submit(i)).unwrap();
    }
    let id = |i| JobId(Uuid::from_u128(i));
    for i in [3, 1, 2] {
        append(&store, &mut s, Command::CancelJob(id(i))).unwrap();
    }
    let index = s.index();
    store.start_snapshot(&mut s).unwrap();
    append(&store, &mut s, Command::ReclaimJobs(1)).unwrap();
    append(&store, &mut s, submit(5)).unwrap();
    assert_eq!(publish(&mut store, &mut s).unwrap(), index);
    let expected = s.metrics().load();
    drop(store);
    d.crash();
    let (store, mut r) = open(&d, cfg).unwrap();
    assert_eq!(r.metrics().load(), expected);
    assert_eq!(r.quota("pool").unwrap().total, 5);
    assert_eq!(r.owner("4"), Some(id(4)));
    assert!(r.job(id(3)).is_none());
    assert!(r.receipt(id(3)).unwrap().terminal_summary.is_some());
    append(&store, &mut r, Command::ReclaimJobs(1)).unwrap();
    assert!(r.job(id(1)).is_none() && r.job(id(2)).is_some());
}

#[test]
fn checksum_invalid_final_frame_and_valid_header_gap() {
    for gap in [false, true] {
        let d = SimDisk::default();
        let (store, mut s) = open(&d, Config::default()).unwrap();
        add(&store, &mut s, 2);
        let prefix = store.used_wal_bytes();
        add(&store, &mut s, 1);
        drop(store);
        let path = Path::new(WAL).join(FIRST);
        if gap {
            let mut f = d.open(&path).unwrap();
            let mut bytes = vec![0; (f.len().unwrap() - prefix) as usize];
            f.read_at(prefix, &mut bytes).unwrap();
            bytes
                .get_mut(8..16)
                .unwrap()
                .copy_from_slice(&4u64.to_le_bytes());
            let crc = crc32c::crc32c(bytes.get(..16).unwrap());
            bytes
                .get_mut(16..20)
                .unwrap()
                .copy_from_slice(&crc.to_le_bytes());
            f.truncate(prefix).unwrap();
            f.write_vectored_all(&[IoSlice::new(&bytes)]).unwrap();
            f.sync_data().unwrap();
            assert!(matches!(
                open(&d, Config::default()),
                Err(StorageError::Corrupted)
            ));
        } else {
            d.flip(&path, prefix as usize + 24).unwrap();
            let (store, r) = open(&d, Config::default()).unwrap();
            assert_eq!(r.index(), 2);
            assert_eq!(store.used_wal_bytes(), prefix);
        }
    }
}

#[test]
fn interrupted_cursor_cannot_publish_a_prefix() {
    let d = SimDisk::default();
    let (mut store, mut s) = open(&d, Config::default()).unwrap();
    add(&store, &mut s, 140);
    store.start_snapshot(&mut s).unwrap();
    store.pump(&mut s).unwrap();
    s.abort_cut();
    assert_eq!(publish(&mut store, &mut s), Err(StorageError::Interrupted));
    assert!(d.open(&Path::new(SNAP).join("manifest.bin")).is_err());
    drop(store);
    d.crash();
    assert_eq!(open(&d, Config::default()).unwrap().1.index(), 140);
}

#[test]
fn invalid_tail_header_must_not_supply_the_truncation_length() {
    let d = SimDisk::default();
    let (store, mut s) = open(&d, Config::default()).unwrap();
    add(&store, &mut s, 2);
    let prefix = store.used_wal_bytes();
    add(&store, &mut s, 1);
    drop(store);
    let mut f = d.open(&Path::new(WAL).join(FIRST)).unwrap();
    let mut tail = vec![0; (f.len().unwrap() - prefix) as usize];
    f.read_at(prefix, &mut tail).unwrap();
    tail.get_mut(4..8).unwrap().fill(0);
    f.truncate(prefix).unwrap();
    f.write_vectored_all(&[IoSlice::new(&tail)]).unwrap();
    f.sync_data().unwrap();
    let (store, r) = open(&d, Config::default()).unwrap();
    assert_eq!(r.index(), 2);
    assert_eq!(store.used_wal_bytes(), prefix);
    drop(store);
    d.crash();
    assert_eq!(f.len().unwrap(), prefix);
}

#[test]
fn large_admission_cannot_spend_completion_reserve() {
    let d = SimDisk::default();
    let cfg = Config {
        segment_bytes: 4096,
        max_wal_bytes: 4096,
        ..Default::default()
    };
    let (store, mut s) = open(&d, cfg).unwrap();
    init(&store, &mut s);
    append(&store, &mut s, submit(1)).unwrap();
    let prefix = store.used_wal_bytes();
    let Command::SubmitJob(mut large) = submit(2) else {
        panic!()
    };
    large.work.payload = Bytes::from(vec![1; 3072]);
    assert!(prefix < 3072);
    assert_eq!(
        append(&store, &mut s, Command::SubmitJob(large.clone())),
        Err(StorageError::StoragePressure)
    );
    assert_eq!(store.used_wal_bytes(), prefix);
    assert_eq!(store.durable_index(), s.index());
    append(
        &store,
        &mut s,
        Command::CancelJob(JobId(Uuid::from_u128(1))),
    )
    .unwrap();

    // The same frame fits below the hard cap, including rollover costs.
    let (other, mut copy) = open(&SimDisk::default(), Config::default()).unwrap();
    init(&other, &mut copy);
    append(&other, &mut copy, submit(1)).unwrap();
    append(&other, &mut copy, Command::SubmitJob(large)).unwrap();
    assert!((3073..=4096).contains(&other.used_wal_bytes()));
}

#[test]
fn removing_pending_files_survives_the_next_crash() {
    let d = SimDisk::default();
    drop(open(&d, Config::default()).unwrap());
    for dir in [WAL, SNAP] {
        let path = Path::new(dir);
        let mut f = d.open_or_create(&path.join("leftover.pending")).unwrap();
        f.sync_data().unwrap();
        d.sync_dir(path).unwrap();
    }
    drop(open(&d, Config::default()).unwrap());
    d.crash();
    for dir in [WAL, SNAP] {
        assert!(d.open(&Path::new(dir).join("leftover.pending")).is_err());
    }
}

#[test]
fn recovery_reads_snapshot_once_and_checks_compressed_digest() {
    let d = SimDisk::default();
    let (mut store, mut s) = open(&d, Config::default()).unwrap();
    add(&store, &mut s, 260);
    store.start_snapshot(&mut s).unwrap();
    let cut = publish(&mut store, &mut s).unwrap();
    drop(store);
    let dir = Path::new(SNAP);
    let path = dir.join(format!("snap-{:016x}-{cut:016x}.zst", s.term()));
    let before = d.bytes_read(&path).unwrap();
    let len = d.open(&path).unwrap().len().unwrap();
    let (store, r) = open(&d, Config::default()).unwrap();
    assert_eq!(r.index(), cut);
    assert_eq!(d.bytes_read(&path).unwrap() - before, len);
    drop(store);

    // Leave the Zstd stream and plain hash valid. Only the compressed digest
    // disagrees, and a valid manifest CRC makes that check independently observable.
    let mut f = d.open(&dir.join("manifest.bin")).unwrap();
    let mut manifest = [0u8; 98];
    assert_eq!(f.read_at(0, &mut manifest).unwrap(), 98);
    *manifest.get_mut(30).unwrap() ^= 1;
    let crc = crc32c::crc32c(manifest.get(..94).unwrap());
    manifest
        .get_mut(94..)
        .unwrap()
        .copy_from_slice(&crc.to_le_bytes());
    f.truncate(0).unwrap();
    f.write_vectored_all(&[IoSlice::new(&manifest)]).unwrap();
    f.sync_data().unwrap();
    assert!(matches!(
        open(&d, Config::default()),
        Err(StorageError::Corrupted)
    ));
}
#[test]
fn small_wal_rotates_and_publishes_while_admitting_jobs() {
    let d = SimDisk::default();
    let mut cfg = Config::default();
    cfg.set_wal_max_bytes(511);
    assert!(matches!(open(&d, cfg), Err(StorageError::Invalid)));
    let mut cfg = Config::default();
    cfg.set_wal_max_bytes(4096);
    assert_eq!(
        (cfg.segment_bytes, cfg.snapshot_threshold_bytes),
        (512, 1024)
    );
    let (mut store, mut s) = open(&d, cfg.clone()).unwrap();
    init(&store, &mut s);
    let mut cuts = 0;
    for i in 1..=100 {
        append(&store, &mut s, submit(i)).unwrap();
        if store.snapshot_due() {
            let before = store.used_wal_bytes();
            assert!(before < cfg.max_wal_bytes * 3 / 4);
            assert!(d.list_dir(Path::new(WAL)).unwrap().len() > 1);
            assert_eq!(publish(&mut store, &mut s).unwrap(), s.index());
            assert!(store.used_wal_bytes() < before);
            cuts += 1;
        }
    }
    assert!(cuts > 5);
    drop(store);
    d.crash();
    let (_, s) = open(&d, cfg).unwrap();
    assert_eq!(s.jobs().len(), 100);
}
