//! End-to-end standalone proof. Run with cargo run --release --locked --bin phase0.
use std::{
    env,
    error::Error,
    num::NonZeroU64,
    path::Path,
    process,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use takt_core::*;
use takt_storage::{Config, LocalDisk, SnapshotProgress, Storage};
type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Store = Storage<LocalDisk>;
const COUNT: usize = 333_673;
const TAIL: u64 = 10_000;
const START: u64 = 1_800_000_000_000;
const NODE: [u8; 16] = [17; 16];

fn open(path: &Path) -> Result<(Store, ShardState)> {
    Ok(Storage::open(
        LocalDisk,
        path,
        NODE,
        ShardId(1),
        Config {
            segment_bytes: 4 << 20,
            ..Config::default()
        },
    )?)
}
fn rss() -> Result<f64> {
    let out = process::Command::new("ps")
        .args(["-o", "rss=", "-p", &process::id().to_string()])
        .output()?;
    Ok(std::str::from_utf8(&out.stdout)?.trim().parse::<f64>()? / 1024.)
}
fn seed(store: &Store, state: &mut ShardState) -> Result<()> {
    state.reserve_monitors(COUNT);
    let period = NonZeroU64::new(3_600_000).ok_or("zero period")?;
    let mut tx = TxOverlay::new(state, 1, Timestamp(START))?;
    tx.stage(Command::InternKind("probe".into()))?;
    tx.stage(Command::InternExecution(ExecutionSpec {
        timeout_ms: 30000,
        retry_delay_ms: 5000,
        retry_backoff: RetryBackoff::Fixed,
        max_failures: 3,
        resources: Default::default(),
    }))?;
    tx.stage(Command::PutPolicy(SchedulePolicy {
        name: "regular".into(),
        default_cadence_ms: period,
        rules: vec![OutcomeRule {
            outcome_tag: 1,
            variant: 0,
            next_schedule: NextScheduleAction::PhaseAligned { period_ms: period },
            counter_op: CounterOp::ResetAll,
            set_class: ClassTransition::ToHealthy,
            set_condition: Some(0),
        }],
    }))?;
    let first = tx.into_delta_batch();
    commit(store, state, first)?;
    for first in (0..COUNT).step_by(64) {
        let mut tx = TxOverlay::new(state, 1, Timestamp(START))?;
        for i in first..COUNT.min(first + 64) {
            let id = MonitorId(Uuid::from_u128(
                (i as u128 + 1).wrapping_mul(0x9e3779b97f4a7c15d1b54a32d192ed03),
            ));
            let spec = MonitorSpec {
                id,
                work: Work {
                    kind: KindId(0),
                    class: ClassId(0),
                    exec_spec: ExecutionSpecId(0),
                    payload_version: 1,
                    payload: Bytes::copy_from_slice(&id.0.as_u128().to_le_bytes().repeat(2)),
                },
                enabled: true,
                cadence: Cadence::PolicyDriven {
                    policy: PolicyId(0),
                    phase_seed: (i as u32).wrapping_mul(2654435761),
                    healthy_class: ClassId(0),
                },
                initial_due: Timestamp(START - COUNT as u64 + i as u64),
                reset_first_window: None,
            };
            tx.stage(Command::UpsertMonitor {
                spec,
                expected: Revision(0),
                mode: UpdateMode::ApplyWhenIdle,
            })?;
        }
        let batch = tx.into_delta_batch();
        commit(store, state, batch)?;
    }
    Ok(())
}
fn commit(store: &Store, state: &mut ShardState, d: CommittedDelta) -> Result<()> {
    let b = Arc::new(d);
    store.writer.submit(b.clone())?.wait()?;
    state.apply_batch(&b);
    Ok(())
}
#[derive(Default)]
struct Samples {
    all: Vec<u64>,
    concurrent: Vec<u64>,
    max_turn: u64,
    stalled: usize,
    active: bool,
    snapshots: usize,
}
fn percentile(data: &mut [u64], p: usize) -> Result<f64> {
    data.sort_unstable();
    let i = (data.len() * p).div_ceil(100).saturating_sub(1);
    Ok(*data.get(i).ok_or("missing samples")? as f64 / 1000.)
}
impl Samples {
    fn turn(&mut self, start: Instant) {
        let t = start.elapsed().as_micros() as u64;
        self.max_turn = self.max_turn.max(t);
        self.stalled += usize::from(t >= 1000);
    }

    fn pump(&mut self, s: &mut Store, state: &mut ShardState) -> Result<()> {
        let start = Instant::now();
        let progress = s.pump(state)?;
        self.turn(start);
        if let SnapshotProgress::Published(_) = progress {
            self.active = false;
            self.snapshots += 1;
        }
        if matches!(
            progress,
            SnapshotProgress::Backpressure | SnapshotProgress::Publishing
        ) {
            thread::sleep(Duration::from_micros(20));
        }
        Ok(())
    }
    fn persist(
        &mut self,
        s: &mut Store,
        state: &mut ShardState,
        d: CommittedDelta,
        start: Instant,
    ) -> Result<()> {
        let during = self.active;
        let b = Arc::new(d);
        let ack = s.writer.submit(b.clone())?;
        while self.active && !ack.poll()? {
            self.pump(s, state)?;
        }
        if !self.active {
            ack.wait()?;
        }
        state.apply_batch(&b);
        let micros = start.elapsed().as_micros() as u64;
        self.all.push(micros);
        if during {
            self.concurrent.push(micros);
        }
        Ok(())
    }
    fn rounds(
        &mut self,
        s: &mut Store,
        state: &mut ShardState,
        n: usize,
        now: Timestamp,
    ) -> Result<()> {
        let start = Instant::now();
        let mut tx = TxOverlay::new(state, 1, now)?;
        let mut leases = Vec::with_capacity(n);
        for m in state.due_group(KindId(0), ClassId(0), now).take(n) {
            let e = Entity::Monitor(m.id);
            let StageResult::Dispatched(t) = tx.stage(Command::Dispatch(e))? else {
                return Err("no lease".into());
            };
            leases.push((e, t));
        }
        if leases.len() != n {
            return Err("dropped dispatch".into());
        }
        let batch = tx.into_delta_batch();
        self.persist(s, state, batch, start)?;
        let start = Instant::now();
        let mut tx = TxOverlay::new(state, 1, now)?;
        for (entity, token) in leases {
            tx.stage(Command::Complete {
                entity,
                token,
                outcome: Outcome::PolicyResult {
                    outcome_tag: 1,
                    variant: 0,
                },
            })?;
        }
        let batch = tx.into_delta_batch();
        self.persist(s, state, batch, start)
    }
}
fn load(s: &mut Store, state: &mut ShardState, rate: usize, width: usize) -> Result<(u64, bool)> {
    let mut data = Samples::default();
    let mut cut = 0;
    let mut done = 0;
    let mut late = 0;
    let bytes = s.used_wal_bytes();
    let epoch = state.now().0;
    let begin = Instant::now();
    while done < rate * 3 || data.active {
        let target = Duration::from_secs_f64(done as f64 / rate as f64);
        while let Some(wait) = target.checked_sub(begin.elapsed()) {
            if data.active {
                data.pump(s, state)?;
            } else {
                thread::sleep(wait);
            }
        }
        if !data.active && rate >= 2000 && done < rate * 2 {
            let start = Instant::now();
            cut = state.index();
            s.start_snapshot(state)?;
            data.turn(start);
            data.active = true;
        }
        if begin.elapsed().saturating_sub(target) > Duration::from_millis(15) {
            late += 1;
        }
        data.rounds(
            s,
            state,
            width,
            Timestamp(epoch + target.as_millis() as u64),
        )?;
        done += width;
    }
    let elapsed = begin.elapsed().as_secs_f64();
    let sustained = done as f64 / elapsed >= rate as f64 * 0.99;
    let p99 = percentile(&mut data.all, 99)?;
    println!(
        "target_qps={rate} batch={width} rounds={done} elapsed_s={elapsed:.3} achieved_qps={:.2} commit_p99_ms={p99:.3} rss_mib={:.2} late_starts_gt15ms={late}",
        done as f64 / elapsed,
        rss()?
    );
    if rate == 120 {
        let per = (s.used_wal_bytes() - bytes) as f64 / done as f64;
        let day = per * 120. * 86400. / 1073741824.;
        println!("wal_bytes_per_round={per:.2} logical_gib_day={day:.4}");
        return Ok((cut, day <= 3. && sustained && late == 0));
    }
    let concurrent = percentile(&mut data.concurrent, 99)?;
    let max = data.max_turn as f64 / 1000.;
    let stalled = data.stalled;
    let dropped = done.saturating_sub(data.all.len() / 2 * width);
    println!(
        "snapshots={} concurrent_commits={} snapshot_commit_p99_ms={concurrent:.3} max_capture_turn_ms={max:.3} stalled_turns_ge1ms={stalled} dropped={dropped}",
        data.snapshots,
        data.concurrent.len()
    );
    Ok((
        cut,
        concurrent < 15.
            && dropped == 0
            && stalled == 0
            && done >= rate * 3
            && late == 0
            && sustained,
    ))
}
// Compare all serialized monitor fields in stable arena order outside the timer.
fn digest(state: &ShardState) -> Result<String> {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    let mut b = Vec::new();
    for m in state.monitors() {
        b.clear();
        postcard::to_io(m, &mut b)?;
        h.update(&b);
    }
    Ok(format!("{:x}", h.finalize()))
}
fn main() -> Result<()> {
    if let Some(path) = env::args().nth(1) {
        let index = env::args().nth(2).ok_or("missing index")?.parse::<u64>()?;
        let start = Instant::now();
        let (_s, state) = open(Path::new(&path))?;
        let secs = start.elapsed().as_secs_f64();
        println!(
            "cold_process_recovery_s={secs:.4} monitors={} tail_frames={TAIL} index={} rss_mib={:.2}",
            state.monitors().len(),
            state.index(),
            rss()?
        );
        if state.index() != index
            || state.monitors().len() != COUNT
            || secs >= 1.
            || digest(&state)? != env::args().nth(3).ok_or("no expected digest")?
            || state.monitors().any(|m| m.in_flight.is_some())
        {
            return Err("recovery gate".into());
        }
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (mut s, mut state) = open(dir.path())?;
    let start = Instant::now();
    seed(&s, &mut state)?;
    // Touch every arena slot, payload, group entry and ID lookup before sampling.
    let mut touched = 0;
    for m in state.due_group(KindId(0), ClassId(0), state.now()) {
        let slot = state.monitor(m.id).ok_or("missing monitor")?;
        std::hint::black_box(crc32c::crc32c(&slot.payload));
        touched += 1;
    }
    if touched != COUNT {
        return Err("incomplete index".into());
    }
    let live = rss()?;
    println!(
        "monitors={COUNT} slot_bytes={} payload_bytes=32 seed_s={:.2} live_rss_mib={live:.2}",
        size_of::<Monitor>(),
        start.elapsed().as_secs_f64()
    );
    let mut pass = live <= 140.;
    let mut cut = 0;
    for (rate, width) in [(120, 2), (2000, 32), (5000, 64)] {
        let (index, ok) = load(&mut s, &mut state, rate, width)?;
        cut = index;
        pass &= ok;
    }
    let mut data = Samples::default();
    while state.index() < cut + TAIL {
        let now = state.now();
        data.rounds(&mut s, &mut state, 1, now)?;
    }
    if state.index() != cut + TAIL {
        return Err("tail length".into());
    }
    let index = state.index();
    let expected = digest(&state)?;
    drop(s);
    drop(state);
    let ok = process::Command::new(env::current_exe()?)
        .arg(dir.path())
        .arg(index.to_string())
        .arg(expected)
        .status()?
        .success();
    if !pass || !ok {
        return Err("Phase 0 gate failed".into());
    }
    Ok(())
}
