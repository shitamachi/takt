#![allow(clippy::unwrap_used)]

use super::*;
use std::collections::BTreeMap;
use takt_governor::{Governor, LeaseKey};
use tokio::time::{Instant, timeout};
use tokio_stream::{
    StreamExt,
    wrappers::{IntervalStream, ReceiverStream},
};
use wire::{engine_frame::Payload as E, worker_frame::Payload as W};

mod remote;

fn token() -> wire::FencingToken {
    wire::FencingToken {
        shard_id: 1,
        term: 1,
        log_index: 1,
        attempt: 1,
    }
}

fn frame(payload: E) -> wire::EngineFrame {
    wire::EngineFrame {
        payload: Some(payload),
    }
}

fn dispatch() -> wire::EngineFrame {
    frame(E::Dispatch(wire::EngineDispatch {
        lease_id: 1,
        fencing_token: Some(token()),
        kind: "work".into(),
        ..Default::default()
    }))
}

fn cancel() -> wire::EngineFrame {
    frame(E::Cancel(wire::EngineCancel {
        lease_id: 1,
        ..Default::default()
    }))
}

fn heartbeat() -> wire::EngineFrame {
    frame(E::HeartbeatAck(wire::EngineHeartbeatAck::default()))
}

#[test]
fn every_outcome_selects_a_variant() {
    assert!(matches!(
        Outcome::try_from(wire::Outcome::default()),
        Err(Error::Invalid)
    ));
    let wire = wire::Outcome::from(Outcome::completed());
    let completion = Outcome::try_from(wire).unwrap();
    assert!(matches!(completion.kind(), K::Completed(_)));
    assert!(matches!(completion.into_kind(), K::Completed(_)));
}

struct WaitCancel(CancellationToken);

impl Handler for WaitCancel {
    type Error = Error;

    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        ctx.cancellation().cancelled().await;
        self.0.cancel();
        Ok(Outcome::completed())
    }
}

fn worker(done: CancellationToken) -> Arc<Worker> {
    let mut config = WorkerConfig::default();
    config.insert_handler("work", WaitCancel(done));
    config.prepare().unwrap()
}

#[tokio::test]
async fn reject_invalid_registration_before_connecting() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let valid =
        || RemoteWorker::builder(&endpoint).handler("work", WaitCancel(CancellationToken::new()));
    for worker in [
        RemoteWorker::builder(&endpoint),
        valid().worker_id(""),
        valid().worker_id("é".repeat(65)),
        valid().credits(0),
        valid().credits(4097),
        valid().handler("x".repeat(65), WaitCancel(CancellationToken::new())),
    ] {
        let result = timeout(Duration::from_secs(1), worker.run(CancellationToken::new()))
            .await
            .unwrap();
        assert!(matches!(result, Err(Error::Invalid)));
    }
    assert!(
        valid()
            .worker_id("x".repeat(128))
            .credits(4096)
            .worker
            .prepare()
            .is_ok()
    );
    assert!(valid().credits(1).worker.prepare().is_ok());
}

#[tokio::test]
async fn stop_during_initial_discovery_does_not_wait_for_the_rpc_deadline() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let seed = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let worker = RemoteWorker::seeds([seed.clone(), seed])
        .handler("work", WaitCancel(CancellationToken::new()));
    let task = tokio::spawn(worker.run(stop.clone()));
    let _connection = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    timeout(Duration::from_millis(100), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

// Keep the real reservation semantics without starting a storage engine.
struct Local(Governor);

impl Local {
    fn new() -> Arc<Self> {
        let policies = BTreeMap::from([("p".to_owned(), ResourcePoolPolicy::scoped(1))]);
        Arc::new(Self(Governor::new(policies).unwrap()))
    }
}

impl LocalBackend for Local {
    fn open_session(
        &self,
        _: WorkerInput,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Frames, Status>> + Send + '_>> {
        Box::pin(async { Err(Status::unimplemented("direct stream test")) })
    }

    fn acquire_batch<'a>(
        &'a self,
        key: LeaseKey,
        demands: &'a [ResourceCallDemand],
        wait: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Grant>>> + Send + 'a>> {
        Box::pin(async move {
            self.0
                .acquire_batch(key, demands, wait)
                .await
                .map_err(|_| Error::Invalid)
        })
    }

    fn report(&self, key: LeaseKey, pool: &str, ticket: u64, outcome: CallOutcome) -> Result<()> {
        self.0
            .report(key, pool, ticket, outcome)
            .map_err(|_| Error::Invalid)
    }

    fn release(&self, key: LeaseKey, pool: &str) -> Result<()> {
        self.0.release(key, pool).map_err(|_| Error::Invalid)
    }
}

#[tokio::test]
async fn bad_report_does_not_strand_remaining_grants() {
    let backend = Local::new();
    let key = LeaseKey {
        id: 1,
        token: takt_proto::decode::token(Some(token())).unwrap(),
    };
    let limit = Duration::from_secs(5);
    backend.0.reserve(key, Instant::now() + limit, &[]).unwrap();
    let client = GovernorClient::new(
        Transport::Local(backend.clone()),
        key,
        CancellationToken::new(),
        limit,
    );
    let demands = [ResourceCallDemand::scoped("p", 1)];
    let mut grants = client.try_acquire(&demands).await.unwrap();
    grants.insert(
        0,
        Grant {
            pool: "unknown".into(),
            ticket: 0,
        },
    );
    assert!(
        client
            .report_all(&grants, CallOutcome::Healthy)
            .await
            .is_err()
    );
    assert!(client.try_acquire(&demands).await.is_ok());
    backend.0.close(key);
}

#[tokio::test(start_paused = true)]
async fn saturated_output_still_delivers_cancellation() {
    let cancelled = CancellationToken::new();
    let (output, _blocked) = mpsc::channel(1);
    output.try_send(wire::WorkerFrame::default()).unwrap();
    let (input, frames) = mpsc::channel(2);
    let task = tokio::spawn(worker(cancelled.clone()).drive(
        Transport::Local(Local::new()),
        CancellationToken::new(),
        output,
        Box::pin(ReceiverStream::new(frames)),
        100,
    ));
    input.send(Ok(dispatch())).await.unwrap();
    tokio::time::advance(Duration::from_millis(10)).await;
    input.send(Ok(cancel())).await.unwrap();
    timeout(Duration::from_millis(100), cancelled.cancelled())
        .await
        .unwrap();
    drop(input);
    assert!(matches!(task.await.unwrap(), Err(Error::Interrupted)));
}

#[tokio::test(start_paused = true)]
async fn both_running_and_draining_detect_each_stalled_direction() {
    for draining in [false, true] {
        for saturated in [false, true] {
            let stop = CancellationToken::new();
            let (tx, _rx) = mpsc::channel(16);
            let inbound: Frames = if saturated {
                while tx.try_send(wire::WorkerFrame::default()).is_ok() {}
                // Healthy inbound frames must not reset the write timeout.
                let beats = tokio::time::interval(Duration::from_millis(50));
                Box::pin(IntervalStream::new(beats).map(|_| Ok(heartbeat())))
            } else {
                Box::pin(tokio_stream::pending())
            };
            let session = worker(CancellationToken::new()).drive(
                Transport::Local(Local::new()),
                stop.clone(),
                tx,
                inbound,
                100,
            );
            tokio::pin!(session);
            assert!(futures_util::FutureExt::now_or_never(session.as_mut()).is_none());
            if draining {
                stop.cancel();
            }
            let start = Instant::now();
            let result = timeout(Duration::from_millis(500), session).await.unwrap();
            assert!(matches!(result, Err(Error::Interrupted)));
            assert!(start.elapsed() >= Duration::from_millis(300));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn long_handler_can_finish_during_drain_while_stream_is_responsive() {
    let stop = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(1);
    let (input, frames) = mpsc::channel(1);
    let session = tokio::spawn(worker(CancellationToken::new()).drive(
        Transport::Local(Local::new()),
        stop.clone(),
        tx,
        Box::pin(ReceiverStream::new(frames)),
        100,
    ));
    input.send(Ok(dispatch())).await.unwrap();
    let start = Instant::now();
    let mut drained = false;
    while let Some(event) = rx.recv().await {
        match event.payload.unwrap() {
            W::Heartbeat(_) => {
                input.send(Ok(heartbeat())).await.unwrap();
                stop.cancel();
                if start.elapsed() >= Duration::from_secs(1) {
                    input.send(Ok(cancel())).await.unwrap();
                }
            }
            W::Drain(_) => {
                assert!(!drained);
                drained = true;
            }
            W::Complete(done) => {
                assert!(drained);
                assert_eq!(done.lease_id, 1);
                input
                    .send(Ok(frame(E::CompleteAck(wire::EngineCompleteAck {
                        lease_id: done.lease_id,
                        position: None,
                    }))))
                    .await
                    .unwrap();
                break;
            }
            _ => unreachable!(),
        }
    }
    drop(input);
    session.await.unwrap().unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1));
}
