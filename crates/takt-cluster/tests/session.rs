#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
use takt_cluster::{Config, Engine};
use takt_proto::v1::{
    control_service_server::ControlService, engine_frame::Payload as E, worker_frame::Payload as W,
    *,
};
use tokio::{
    sync::mpsc,
    time::{Duration, timeout},
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Status};
const SHORT: Duration = Duration::from_millis(30);
const LONG: Duration = Duration::from_secs(3);
struct Stream {
    send: mpsc::Sender<WorkerFrame>,
    frames: ReceiverStream<Result<EngineFrame, Status>>,
}
impl Stream {
    async fn start(engine: &Engine, name: &str) -> Self {
        Self::credits(engine, name, 1).await
    }
    async fn credits(engine: &Engine, name: &str, max_credits: u32) -> Self {
        let (send, input) = mpsc::channel(16);
        let r = WorkerRegister {
            worker_id: name.into(),
            kinds: vec!["job".into()],
            max_credits,
            shard_id: 1,
            ..Default::default()
        };
        send.send(WorkerFrame {
            payload: Some(W::Register(r)),
        })
        .await
        .unwrap();
        let frames = engine
            .session_stream(ReceiverStream::new(input).map(Ok))
            .await
            .unwrap();
        let mut session = Self { send, frames };
        assert!(matches!(session.recv().await, E::Registered(_)));
        session
    }
    async fn recv(&mut self) -> E {
        timeout(LONG, self.frames.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .payload
            .unwrap()
    }
    async fn dispatch(&mut self) -> EngineDispatch {
        let E::Dispatch(d) = self.recv().await else {
            panic!("missing dispatch")
        };
        d
    }
    async fn send(&self, p: W) {
        self.send
            .send(WorkerFrame { payload: Some(p) })
            .await
            .unwrap();
    }
    async fn complete(&self, d: &EngineDispatch, credit: u32) {
        self.send(W::Complete(WorkerComplete {
            lease_id: d.lease_id,
            fencing_token: d.fencing_token,
            outcome: Some(Outcome {
                kind: Some(outcome::Kind::Completed(OutcomeCompleted {})),
            }),
            credit_replenish: credit,
        }))
        .await;
    }
    async fn quiet(&mut self) {
        assert!(timeout(SHORT, self.frames.next()).await.is_err());
    }
}
fn config(dir: &tempfile::TempDir) -> Config {
    Config {
        data_dir: dir.path().into(),
        pools: [(
            "cpu".into(),
            takt_governor::ResourcePoolPolicy {
                concurrency: 1,
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    }
}
async fn submit(e: &Engine, i: u128, timeout_ms: u64) -> LogPosition {
    let j = JobSpec {
        id: takt_core::Uuid::from_u128(i).to_string(),
        namespace: "test".into(),
        idempotency_key: i.to_string(),
        retention_hold: RetentionHold::Reclaimable as i32,
        work: Some(WorkPayload {
            kind: "job".into(),
            payload: b"sensitive".to_vec(),
            ..Default::default()
        }),
        execution: Some(ExecutionSpec {
            timeout_ms,
            max_failures: 1,
            backoff: Some(execution_spec::Backoff::Fixed(FixedBackoff {})),
            resources: vec![ResourceDemand {
                resource: "cpu".into(),
                units: 1,
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    e.submit_job(Request::new(SubmitJobRequest { spec: Some(j) }))
        .await
        .unwrap()
        .into_inner()
        .position
        .unwrap()
}
async fn summary(e: &Engine, id: &str) -> JobSummary {
    e.get_job(Request::new(GetJobRequest {
        id: id.into(),
        ..Default::default()
    }))
    .await
    .unwrap()
    .into_inner()
    .summary
    .unwrap()
}
#[tokio::test]
async fn credit_ceiling_drain_and_snapshot_restart() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    let mut s = Stream::start(&e, "first").await;
    let accepted = submit(&e, 1, 5000).await;
    let d = s.dispatch().await;
    submit(&e, 2, 5000).await;
    s.send(W::GrantCredits(WorkerGrantCredits {
        additional_credits: u32::MAX,
    }))
    .await;
    s.quiet().await;
    s.complete(&d, 0).await;
    assert!(matches!(s.recv().await, E::CompleteAck(_)));
    s.quiet().await;
    s.send(W::GrantCredits(WorkerGrantCredits {
        additional_credits: 1,
    }))
    .await;
    let d2 = s.dispatch().await;
    s.send(W::Drain(WorkerDrain::default())).await;
    s.complete(&d2, 1).await;
    assert!(matches!(s.recv().await, E::CompleteAck(_)));
    assert!(timeout(LONG, s.frames.next()).await.unwrap().is_none());
    assert_eq!(e.governor.usage()[0].used, 0);
    let pos = e.snapshot().await.unwrap();
    assert_eq!(e.snapshot().await.unwrap(), pos);
    let metrics = e.probes.render();
    assert!(
        metrics.contains("takt_snapshot_duration_seconds")
            && metrics.contains("takt_dispatch_outcomes_total")
    );
    assert!(!metrics.contains("sensitive") && !metrics.contains(&d.entity_id));
    e.shutdown().await.unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    submit(&e, 3, 5000).await;
    assert_eq!(summary(&e, &d.entity_id).await.accepted_at, Some(accepted));
    e.shutdown().await.unwrap();
}
#[tokio::test]
async fn reconnect_interrupts_without_charging_and_fences_foreign_completion() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    let mut first = Stream::start(&e, "same").await;
    submit(&e, 1, 5000).await;
    let stale = first.dispatch().await;
    let mut next = Stream::start(&e, "same").await;
    let current = next.dispatch().await;
    assert!(timeout(LONG, first.frames.next()).await.unwrap().is_none());
    assert_eq!(current.entity_id, stale.entity_id);
    assert_ne!(current.lease_id, stale.lease_id);
    assert_eq!(current.fencing_token.unwrap().attempt, 2);
    assert_eq!(summary(&e, &current.entity_id).await.failures, 0);
    let mut other = Stream::start(&e, "foreign").await;
    other.complete(&current, 1).await;
    assert_eq!(
        other.frames.next().await.unwrap().unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        summary(&e, &current.entity_id).await.phase(),
        JobPhase::Running
    );
    next.complete(&current, 1).await;
    assert!(matches!(next.recv().await, E::CompleteAck(_)));
    assert_eq!(
        summary(&e, &current.entity_id).await.phase(),
        JobPhase::Succeeded
    );
    e.shutdown().await.unwrap();
}
#[tokio::test]
async fn timeout_is_final_and_late_completion_only_returns_credit() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    let mut s = Stream::start(&e, "slow").await;
    submit(&e, 1, 100).await;
    let d = s.dispatch().await;
    let E::Cancel(c) = s.recv().await else {
        panic!("cancel missing")
    };
    assert_eq!(c.lease_id, d.lease_id);
    assert_eq!(e.governor.usage()[0].used, 0);
    submit(&e, 2, 5000).await;
    s.quiet().await;
    s.complete(&d, 1).await;
    let E::CompleteAck(ack) = s.recv().await else {
        panic!("ack missing")
    };
    assert!(ack.position.is_none());
    let d2 = s.dispatch().await;
    assert_ne!(d.entity_id, d2.entity_id);
    let old = summary(&e, &d.entity_id).await;
    assert_eq!(old.phase(), JobPhase::Failed);
    assert_eq!(old.failures, 1);
    drop(s);
    timeout(LONG, async {
        while e.governor.usage()[0].used != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        summary(&e, &d2.entity_id).await.phase(),
        JobPhase::Scheduled
    );
    e.shutdown().await.unwrap();
}
#[tokio::test]
async fn due_group_and_buffered_completions_share_durable_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    for i in 1..=4 {
        let m = MonitorSpec {
            id: takt_core::Uuid::from_u128(i).to_string(),
            enabled: true,
            work: Some(WorkPayload {
                kind: "job".into(),
                ..Default::default()
            }),
            execution: Some(ExecutionSpec {
                timeout_ms: 5000,
                max_failures: 1,
                backoff: Some(execution_spec::Backoff::Fixed(FixedBackoff {})),
                ..Default::default()
            }),
            cadence: Some(monitor_spec::Cadence::CompletionDriven(
                CompletionDrivenCadence {
                    min_spacing_ms: 60000,
                    ..Default::default()
                },
            )),
            cursor_mode: CursorUpdateMode::Continue as i32,
            ..Default::default()
        };
        e.upsert_monitor(Request::new(UpsertMonitorRequest {
            expected_revision: 0,
            spec: Some(m),
            update_mode: UpdateMode::ApplyWhenIdle as i32,
        }))
        .await
        .unwrap();
    }
    let mut s = Stream::credits(&e, "batch", 3).await;
    let ds = [s.dispatch().await, s.dispatch().await, s.dispatch().await];
    let index = ds[0].fencing_token.unwrap().log_index;
    assert!(
        ds.iter()
            .all(|d| d.fencing_token.unwrap().log_index == index)
    );
    s.quiet().await;
    for d in ds.iter().rev() {
        s.complete(d, 1).await;
    }
    for d in ds.iter().rev() {
        let E::CompleteAck(ack) = s.recv().await else {
            panic!("missing completion")
        };
        assert_eq!(ack.lease_id, d.lease_id);
        assert_eq!(ack.position.unwrap().log_index, index + 1);
    }
    let last = s.dispatch().await;
    assert_eq!(last.fencing_token.unwrap().log_index, index + 2);
    s.complete(&last, 1).await;
    assert!(matches!(s.recv().await, E::CompleteAck(_)));
    e.shutdown().await.unwrap();
}
