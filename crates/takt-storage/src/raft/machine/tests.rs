#![allow(clippy::unwrap_used)]
use super::*;
use takt_core::{Command, Timestamp, TxOverlay};

struct Fixture {
    _dir: tempfile::TempDir,
    sm: TaktStateMachine,
    s: ShardState,
    events: mpsc::UnboundedReceiver<MachineEvent>,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (link, events) = mpsc::unbounded_channel();
        let (mut sm, mut s) = TaktStateMachine::open(dir.path(), Default::default(), link).unwrap();
        for i in 0..150 {
            let mut tx = TxOverlay::new(&s, 1, Timestamp(1)).unwrap();
            tx.stage(Command::InternKind(format!("k{i}"))).unwrap();
            s.apply_batch(&tx.into_delta_batch());
        }
        sm.applied.last_log_id = Some(Id::new(
            openraft::alias::CommittedLeaderIdOf::<Types>::new(1),
            s.index(),
        ));
        Self {
            _dir: dir,
            sm,
            s,
            events,
        }
    }
    async fn pump(&mut self) {
        self.events.recv().await.unwrap().apply(&mut self.s);
    }
    fn released(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            event.apply(&mut self.s);
        }
        assert!(self.s.begin_cut().is_ok());
        self.s.abort_cut();
    }
    async fn build(&mut self) -> Snap {
        let mut b = self.sm.get_snapshot_builder().await;
        let build = b.build_snapshot();
        tokio::pin!(build);
        loop {
            tokio::select! {
                _=self.pump()=>{},
                result=&mut build=>return result.unwrap(),
            }
        }
    }
}
#[tokio::test]
async fn drop_before_start_and_rebuild_at_same_index() {
    let mut f = Fixture::new();
    let b = f.sm.get_snapshot_builder().await;
    drop(b);
    f.released();
    let first = f.build().await;
    let second = f.build().await;
    assert!(!first.snapshot.meta.snapshot_id.is_empty());
    assert_ne!(
        first.snapshot.meta.snapshot_id,
        second.snapshot.meta.snapshot_id
    );
    let current = f.sm.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(
        current.snapshot.meta.snapshot_id,
        second.snapshot.meta.snapshot_id
    );
    assert_eq!(
        verify(ShardId(1), &current.meta, &current.snapshot)
            .unwrap()
            .index(),
        f.s.index()
    );
}
#[tokio::test]
async fn lost_chunk_and_cancelled_blocking_build_release_cut() {
    for cancel in [false, true] {
        let mut f = Fixture::new();
        let mut b = f.sm.get_snapshot_builder().await;
        f.pump().await;
        let job = tokio::spawn(async move { b.build_snapshot().await });
        f.pump().await; // the first 128 records reached the encoder
        let pending = f.events.recv().await.unwrap();
        if cancel {
            job.abort();
            assert!(job.await.is_err());
            f.released();
            // A detached blocking task must not capture or abort a later cut.
            let mut next = f.sm.get_snapshot_builder().await;
            f.pump().await;
            pending.apply(&mut f.s);
            let build = next.build_snapshot();
            tokio::pin!(build);
            loop {
                tokio::select! {_=f.pump()=>{},r=&mut build=>{assert!(r.is_ok());break}}
            }
        } else {
            drop(pending);
            assert!(job.await.unwrap().is_err());
            f.released();
            f.build().await;
        }
    }
}
#[tokio::test]
async fn failed_file_creation_and_busy_builder_cannot_strand_or_steal_cut() {
    let mut f = Fixture::new();
    let mut first = f.sm.get_snapshot_builder().await;
    let mut busy = f.sm.get_snapshot_builder().await;
    f.pump().await;
    f.pump().await;
    assert!(busy.build_snapshot().await.is_err());
    f.pump().await;
    assert!(f.s.begin_cut().is_err());
    first.files.dir = first.files.dir.join("absent");
    assert!(first.build_snapshot().await.is_err());
    f.released();
    f.build().await;
}
#[cfg(unix)]
#[tokio::test]
async fn relative_install_snapshot_renames_the_verified_pending_inode() {
    use std::os::unix::fs::MetadataExt;
    let source = Fixture::new().build().await;
    let mut target = Fixture::new();
    let relative = tempfile::Builder::new()
        .prefix("relative-")
        .tempdir_in(".")
        .unwrap();
    let root = Path::new(".").join(relative.path().file_name().unwrap());
    let (link, events) = mpsc::unbounded_channel();
    (target.sm, target.s) = TaktStateMachine::open(&root, Default::default(), link).unwrap();
    target.events = events;
    let mut tmp = Image::staging_file(&root).unwrap();
    assert_eq!(tmp.path().parent(), Some(target.sm.files.dir.as_path()));
    let path = tmp.path().to_owned();
    let mut file = source.snapshot.file;
    std::io::copy(&mut file, &mut tmp).unwrap();
    let inode = tmp.as_file().metadata().unwrap().ino();
    let image = Image::received(tmp, source.snapshot.meta);
    {
        let install = target.sm.install_snapshot(&source.meta, image);
        tokio::pin!(install);
        loop {
            tokio::select! {
                Some(event)=target.events.recv()=>event.apply(&mut target.s),
                r=&mut install=>{r.unwrap();break}
            }
        }
    }
    assert!(!path.exists());
    let current = target.sm.files.current().unwrap().unwrap();
    assert_eq!(current.snapshot.file.metadata().unwrap().ino(), inode);
}

#[test]
fn legacy_manifest_reopens_with_original_binding() {
    let mut f = Fixture::new();
    let meta = &f.sm.applied;
    let dir = &f.sm.files.dir;
    let id = position(meta).unwrap();
    let file = File::create(dir.join(format!("snap-{id}.zst"))).unwrap();
    let header = f.s.begin_cut().unwrap();
    let (sink, plain) = snapshot::compress(
        file,
        &header,
        || Ok(f.s.capture(128).map_or(Part::End, Part::Chunk)),
        &pack(meta).unwrap(),
    )
    .unwrap();
    let checks: Checks = (sink.len, sink.hash.finalize().into(), plain);
    std::fs::write(dir.join("manifest.bin"), encode(&(meta, checks)).unwrap()).unwrap();
    let (link, _) = mpsc::unbounded_channel();
    let (sm, restored) = TaktStateMachine::open(f._dir.path(), Default::default(), link).unwrap();
    assert_eq!(restored.index(), f.s.index());
    assert_eq!(
        sm.files
            .current()
            .unwrap()
            .unwrap()
            .snapshot
            .meta
            .snapshot_id,
        id
    );
}

#[tokio::test]
async fn snapshot_file_owner_holds_volume_until_publication_exits() {
    let root = tempfile::tempdir().unwrap();
    let open = || TaktLogStore::open(LocalDisk, root.path(), b"test", 1024);
    let mut log = open().unwrap();
    let writer = log.take_worker().unwrap();
    let (link, _events) = mpsc::unbounded_channel();
    let (mut machine, _) =
        TaktStateMachine::open_replica(&log, BudgetConfig::default(), link).unwrap();
    let builder = machine.get_snapshot_builder().await;
    let publishing = builder.files.clone();
    drop((builder, machine, log));
    let mut join = std::pin::pin!(writer.join());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), &mut join)
            .await
            .is_err()
    );
    assert!(open().is_err());
    drop(publishing);
    join.await.unwrap();
    let mut reopened = open().unwrap();
    let writer = reopened.take_worker().unwrap();
    drop(reopened);
    writer.join().await.unwrap();
}
