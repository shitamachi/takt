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
    let mut config = Config::new(dir.path());
    config
        .pools
        .insert("cpu".into(), takt_governor::ResourcePoolPolicy::new(1));
    config
}
async fn submit(e: &Engine, i: u128, timeout_ms: u64) -> LogPosition {
    let j = job(i, timeout_ms);
    e.submit_job(Request::new(SubmitJobRequest { spec: Some(j) }))
        .await
        .unwrap()
        .into_inner()
        .position
        .unwrap()
}
fn job(i: u128, timeout_ms: u64) -> JobSpec {
    JobSpec {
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
    }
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
    assert_eq!(
        timeout(LONG, first.frames.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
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
    monitors(&e, 4, 5000).await;
    verify_batch(&e).await;
    e.shutdown().await.unwrap();
}
#[tokio::test]
async fn local_reservations_commit_only_the_available_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.pools
        .insert("cpu".into(), takt_governor::ResourcePoolPolicy::new(2));
    let e = Engine::open(cfg).await.unwrap();
    monitors_with_resources(
        &e,
        3,
        5000,
        vec![ResourceDemand {
            resource: "cpu".into(),
            units: 1,
            ..Default::default()
        }],
    )
    .await;
    let mut stream = Stream::credits(&e, "limited", 3).await;
    let first = stream.dispatch().await;
    let second = stream.dispatch().await;
    let index = first.fencing_token.unwrap().log_index;
    assert_eq!(second.fencing_token.unwrap().log_index, index);
    stream.quiet().await;
    stream.complete(&first, 0).await;
    assert!(matches!(stream.recv().await, E::CompleteAck(_)));
    let last = stream.dispatch().await;
    assert_ne!(last.entity_id, first.entity_id);
    assert_ne!(last.entity_id, second.entity_id);
    assert_eq!(last.fencing_token.unwrap().log_index, index + 2);
    for frame in [second, last] {
        stream.complete(&frame, 0).await;
        assert!(matches!(stream.recv().await, E::CompleteAck(_)));
    }
    e.shutdown().await.unwrap();
}

async fn monitors(e: &Engine, count: u128, timeout_ms: u64) {
    monitors_with_resources(e, count, timeout_ms, vec![]).await;
}
async fn monitors_with_resources(
    e: &Engine,
    count: u128,
    timeout_ms: u64,
    resources: Vec<ResourceDemand>,
) {
    for i in 1..=count {
        let m = MonitorSpec {
            id: takt_core::Uuid::from_u128(i).to_string(),
            enabled: true,
            work: Some(WorkPayload {
                kind: "job".into(),
                ..Default::default()
            }),
            execution: Some(ExecutionSpec {
                resources: resources.clone(),
                timeout_ms,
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
}
async fn verify_batch(e: &Engine) {
    let mut s = Stream::credits(e, "batch", 3).await;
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
}

#[tokio::test]
async fn lost_ack_retires_the_entire_durable_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.pools.get_mut("cpu").unwrap().concurrency = 2;
    let e = Engine::open(cfg).await.unwrap();
    for i in 1..=2 {
        submit(&e, i, 5000).await;
    }
    let (send, input) = mpsc::channel::<WorkerFrame>(4);
    send.try_send(WorkerFrame {
        payload: Some(W::Register(WorkerRegister {
            worker_id: "lost".into(),
            kinds: vec!["job".into()],
            max_credits: 2,
            ..Default::default()
        })),
    })
    .unwrap();
    // Drop the output exactly when the hub polls the second buffered result,
    // so out.closed() cannot win the select before the batch is accepted.
    let (close, mut drop_on_second) = tokio::sync::oneshot::channel();
    let mut seen = 0;
    let frames = e
        .session_stream(ReceiverStream::new(input).map(move |frame| {
            if matches!(frame.payload, Some(W::Complete(_))) {
                seen += 1;
                if seen == 2 {
                    drop(drop_on_second.try_recv().unwrap());
                }
            }
            Ok(frame)
        }))
        .await
        .unwrap();
    let mut s = Stream { send, frames };
    assert!(matches!(s.recv().await, E::Registered(_)));
    let ds = [s.dispatch().await, s.dispatch().await];
    for d in &ds {
        s.complete(d, 1).await;
    }
    assert!(close.send(s.frames).is_ok());
    timeout(LONG, s.send.closed()).await.unwrap();
    assert!(e.probes.is_ready());
    assert_eq!(e.governor.usage()[0].used, 0);
    for d in &ds {
        assert_eq!(summary(&e, &d.entity_id).await.phase(), JobPhase::Succeeded);
    }
    let mut next = Stream::start(&e, "healthy").await;
    submit(&e, 3, 5000).await;
    let d = next.dispatch().await;
    next.complete(&d, 1).await;
    assert!(matches!(next.recv().await, E::CompleteAck(_)));
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_pool_isolated_until_control_plane_cancels_head() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    let e = Engine::open(cfg.clone()).await.unwrap();
    submit(&e, 1, 5000).await;
    let mut j = job(2, 5000);
    j.execution.as_mut().unwrap().resources.clear();
    e.submit_job(Request::new(SubmitJobRequest {
        spec: Some(j.clone()),
    }))
    .await
    .unwrap();
    e.shutdown().await.unwrap();
    cfg.pools.clear();
    let e = Engine::open(cfg).await.unwrap();
    let mut s = Stream::start(&e, "healthy").await;
    s.quiet().await;
    let before = e.governor.evaluations();
    assert!(e.probes.is_ready());
    let id = job(1, 5000).id;
    assert_eq!(summary(&e, &id).await.phase(), JobPhase::Scheduled);
    assert_eq!(before, e.governor.evaluations());
    e.cancel_job(Request::new(CancelJobRequest {
        id,
        ..Default::default()
    }))
    .await
    .unwrap();
    let d = s.dispatch().await;
    assert_eq!(d.entity_id, j.id);
    s.complete(&d, 1).await;
    assert!(matches!(s.recv().await, E::CompleteAck(_)));
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn short_deadlines_and_fenced_reservations_retry_without_losing_the_batch() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    monitors(&e, 4, 1).await;
    // Force the same Fenced branch as a deadline crossing, once on the
    // first reservation and once after staging the second item on retry.
    for id in [2, 4] {
        e.governor
            .reserve(
                takt_governor::LeaseKey {
                    id,
                    token: takt_core::FencingToken {
                        shard: takt_core::ShardId(1),
                        term: 1,
                        log_index: 1,
                        attempt: takt_core::AttemptId(1),
                    },
                },
                tokio::time::Instant::now() + LONG,
                &[],
            )
            .unwrap();
    }
    let mut s = Stream::credits(&e, "fast", 4).await;
    let mut dispatched = std::collections::HashSet::new();
    let mut cancelled = std::collections::HashSet::new();
    while cancelled.len() < 4 {
        match s.recv().await {
            E::Dispatch(d) => {
                assert!(dispatched.insert(d.lease_id));
            }
            E::Cancel(c) => {
                assert!(cancelled.insert(c.lease_id));
            }
            _ => panic!("unexpected frame"),
        }
    }
    assert_eq!(dispatched, cancelled);
    assert!(e.probes.is_ready());
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_acquire_mode_and_missing_fence_are_counted() {
    use governor_service_server::GovernorService;
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    for wait_mode in [0, AcquireWaitMode::Wait as i32] {
        assert_eq!(
            e.acquire_batch(Request::new(AcquireBatchRequest {
                wait_mode,
                ..Default::default()
            }))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
    }
    assert!(e.probes.render().contains("takt_rpc_requests_total{service=\"governor\",method=\"acquire_batch\",code=\"InvalidArgument\"} 2"));
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn node_drain_delivers_the_last_ack_and_ends_idle_streams() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(config(&dir)).await.unwrap();
    let mut active = Stream::start(&engine, "active").await;
    submit(&engine, 1, 5000).await;
    let dispatch = active.dispatch().await;
    let idle = Stream::start(&engine, "idle").await;
    let mut drain = std::pin::pin!(engine.drain());
    assert!(timeout(SHORT, &mut drain).await.is_err());
    active.complete(&dispatch, 1).await;
    timeout(LONG, drain).await.unwrap().unwrap();
    assert!(matches!(active.recv().await, E::CompleteAck(_)));
    for mut stream in [active, idle] {
        assert!(
            timeout(Duration::from_secs(1), stream.frames.next())
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(engine.governor.usage()[0].used, 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn classified_yields_share_a_commit_and_resume_the_same_round() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(config(&dir)).await.unwrap();
    monitors(&e, 3, 5000).await;
    let mut stream = Stream::credits(&e, "pages", 3).await;
    let first = [
        stream.dispatch().await,
        stream.dispatch().await,
        stream.dispatch().await,
    ];
    let mut saved = std::collections::HashMap::new();
    for dispatch in &first {
        let checkpoint = vec![dispatch.lease_id as u8; 4096];
        saved.insert(
            dispatch.entity_id.clone(),
            (dispatch.monitor_window, checkpoint.clone()),
        );
        stream
            .send(W::Complete(WorkerComplete {
                lease_id: dispatch.lease_id,
                fencing_token: dispatch.fencing_token,
                outcome: Some(Outcome {
                    kind: Some(outcome::Kind::Yield(OutcomeYield {
                        checkpoint,
                        admission_class: Some("publish".into()),
                        ..Default::default()
                    })),
                }),
                credit_replenish: 1,
            }))
            .await;
    }
    for dispatch in &first {
        let E::CompleteAck(ack) = stream.recv().await else {
            panic!("missing yield ack")
        };
        assert_eq!(ack.lease_id, dispatch.lease_id);
        assert_eq!(
            ack.position.unwrap().log_index,
            dispatch.fencing_token.unwrap().log_index + 1
        );
    }
    let resumed = [
        stream.dispatch().await,
        stream.dispatch().await,
        stream.dispatch().await,
    ];
    for dispatch in &resumed {
        let (window, checkpoint) = saved.remove(&dispatch.entity_id).unwrap();
        assert_eq!(dispatch.monitor_window, window);
        assert_eq!(dispatch.checkpoint.as_ref(), Some(&checkpoint));
        stream.complete(dispatch, 0).await;
    }
    for _ in resumed {
        assert!(matches!(stream.recv().await, E::CompleteAck(_)));
    }
    e.shutdown().await.unwrap();
}
