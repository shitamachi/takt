//! Drive the wire protocol across handler exit, queuing, ACK, and drain.
use super::*;
use tokio::sync::oneshot;

struct Invocation {
    id: u64,
    cancel: CancellationToken,
    result: oneshot::Sender<Outcome>,
}

struct Hold(mpsc::Sender<Invocation>);

impl Handler for Hold {
    type Error = Error;

    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        let (result, done) = oneshot::channel();
        let invocation = Invocation {
            id: ctx.dispatch.lease_id,
            cancel: ctx.cancellation().clone(),
            result,
        };
        self.0
            .send(invocation)
            .await
            .map_err(|_| Error::Interrupted)?;
        done.await.map_err(|_| Error::Interrupted)
    }
}

impl Peer {
    async fn invoke(&self, id: u64, calls: &mut mpsc::Receiver<Invocation>) -> Invocation {
        self.send(dispatch_for(id, self.register.shard_id)).await;
        let call = calls.recv().await.unwrap();
        assert_eq!(call.id, id);
        call
    }

    async fn completion(&mut self, lease: u64) -> K {
        loop {
            let event = self.input.message().await.unwrap().unwrap();
            match event.payload.unwrap() {
                W::Heartbeat(_) => self.send(heartbeat()).await,
                W::Complete(done) => {
                    assert_eq!(done.lease_id, lease);
                    assert_eq!(done.credit_replenish, 1);
                    assert_eq!(done.fencing_token.unwrap().log_index, lease);
                    return done.outcome.unwrap().kind.unwrap();
                }
                _ => unreachable!(),
            }
        }
    }
}

struct Panic;

impl Handler for Panic {
    type Error = Error;

    #[allow(clippy::panic)]
    async fn execute(&self, _: ExecutionContext, _: Bytes) -> Result<Outcome> {
        panic!("simulated handler failure")
    }
}

#[tokio::test]
async fn panic_consumes_one_attempt_and_ack_retires_only_its_lease() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let (tx, mut calls) = mpsc::channel(2);
        let worker = RemoteWorker::builder(&service.endpoint)
            .credits(2)
            .handler("work", Hold(tx))
            .handler("panic", Panic);
        let (mut peer, stop, task) = service.connect(worker).await;
        peer.register(500).await;
        let first = peer.invoke(1, &mut calls).await;
        let mut fault = dispatch_for(2, 1);
        let Some(E::Dispatch(d)) = &mut fault.payload else {
            unreachable!()
        };
        d.kind = "panic".into();
        peer.send(fault).await;
        assert!(matches!(peer.completion(2).await, K::Retryable(_)));
        peer.send(ack(2)).await;
        let next = peer.invoke(3, &mut calls).await;
        assert!(!first.cancel.is_cancelled());

        assert!(first.result.send(Outcome::completed()).is_ok());
        assert!(matches!(peer.completion(1).await, K::Completed(_)));
        assert!(!first.cancel.is_cancelled());
        peer.send(ack(1)).await;
        first.cancel.cancelled().await;
        assert!(!next.cancel.is_cancelled());

        assert!(next.result.send(Outcome::completed()).is_ok());
        assert!(matches!(peer.completion(3).await, K::Completed(_)));
        peer.send(ack(3)).await;
        next.cancel.cancelled().await;
        peer.finish(&stop, task, false).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn malformed_registration_and_foreign_dispatch_never_reach_handlers() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        for (shard_id, heartbeat_interval_ms) in [(2, 500), (1, 0), (1, u64::MAX), (1, 500)] {
            let (tx, mut calls) = mpsc::channel(1);
            let worker = RemoteWorker::builder(&service.endpoint).handler("work", Hold(tx));
            let (peer, _stop, task) = service.connect(worker).await;
            peer.send(frame(E::Registered(wire::EngineRegistered {
                shard_id,
                heartbeat_interval_ms,
                ..Default::default()
            })))
            .await;
            if (shard_id, heartbeat_interval_ms) == (1, 500) {
                peer.send(dispatch_for(1, 2)).await;
            }
            assert!(matches!(task.await.unwrap(), Err(Error::Protocol)));
            assert!(calls.try_recv().is_err());
            peer.output.closed().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_ack_cannot_free_credit_or_hide_unfinished_work() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        for duplicate in [false, true] {
            let (tx, mut calls) = mpsc::channel(1);
            let worker = RemoteWorker::builder(&service.endpoint)
                .credits(1)
                .handler("work", Hold(tx));
            let (mut peer, _stop, task) = service.connect(worker).await;
            peer.register(500).await;
            let call = peer.invoke(1, &mut calls).await;
            if duplicate {
                assert!(call.result.send(Outcome::completed()).is_ok());
                assert!(matches!(peer.completion(1).await, K::Completed(_)));
                peer.send(ack(1)).await;
                call.cancel.cancelled().await;
            }
            peer.send(ack(1)).await;
            assert!(matches!(task.await.unwrap(), Err(Error::Protocol)));
            assert!(call.cancel.is_cancelled());
            peer.output.closed().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn responsive_peer_withholding_ack_cannot_outlive_drain_budget() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let (tx, mut calls) = mpsc::channel(1);
        let stop = CancellationToken::new();
        let worker = RemoteWorker::builder(&service.endpoint).handler("work", Hold(tx));
        let budget = Duration::from_millis(450);
        let task = tokio::spawn(worker.run_with_drain_timeout(stop.clone(), budget));
        let mut peer = service.peers.recv().await.unwrap();
        peer.register(100).await;
        let call = peer.invoke(1, &mut calls).await;
        assert!(call.result.send(Outcome::completed()).is_ok());
        assert!(matches!(peer.completion(1).await, K::Completed(_)));
        let start = Instant::now();
        stop.cancel();
        let mut drained = false;
        let mut beats = 0;
        while let Ok(Some(msg)) = peer.input.message().await {
            match msg.payload.unwrap() {
                W::Drain(_) => {
                    assert!(!drained);
                    drained = true;
                }
                W::Heartbeat(_) => {
                    if peer.output.send(Ok(heartbeat())).await.is_err() {
                        break;
                    }
                    beats += 1;
                }
                _ => unreachable!("a completion may not be replayed during drain"),
            }
        }
        assert!(matches!(task.await.unwrap(), Err(Error::DrainTimeout)));
        assert!(start.elapsed() >= budget);
        assert!(drained && beats > 0);
        assert!(call.cancel.is_cancelled());
        peer.output.closed().await;
        assert!(service.peers.try_recv().is_err());
    })
    .await
    .unwrap();
}

// Account for protobuf's nested length prefixes by measuring a checkpoint
// whose varints have the same width as the ones at the frame limit.
fn checkpoint_outcome(lease_id: u64, target: usize) -> Outcome {
    use prost::Message;

    let make = |size| {
        Outcome::new(K::Yield(wire::OutcomeYield {
            until_ms: 42,
            checkpoint: vec![1; size],
            ..Default::default()
        }))
    };
    let length = |size| {
        wire::WorkerFrame {
            payload: Some(W::Complete(wire::WorkerComplete {
                lease_id,
                fencing_token: Some(wire::FencingToken {
                    log_index: lease_id,
                    ..token()
                }),
                outcome: Some(make(size).into()),
                credit_replenish: 1,
            })),
        }
        .encoded_len()
    };
    let size = target - (length(target) - target);
    assert_eq!(length(size), target);
    make(size)
}

#[tokio::test]
async fn frame_limit_includes_envelope_and_failures_stay_on_one_stream() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let (tx, mut calls) = mpsc::channel(2);
        let worker = RemoteWorker::builder(&service.endpoint)
            .credits(2)
            .handler("work", Hold(tx));
        let (mut peer, stop, task) = service.connect(worker).await;
        peer.register(500).await;
        let healthy = peer.invoke(1, &mut calls).await;
        for (lease, size) in [
            (2, takt_proto::INPUT - 1),
            (3, takt_proto::INPUT),
            (4, takt_proto::INPUT + 1),
        ] {
            let call = peer.invoke(lease, &mut calls).await;
            let outcome = checkpoint_outcome(lease, size);
            let expected = if size > takt_proto::INPUT {
                Outcome::failed("completion exceeds frame limit")
            } else {
                checkpoint_outcome(lease, size)
            };
            assert!(call.result.send(outcome).is_ok());
            assert!(peer.completion(lease).await == expected.into_kind());
            peer.send(ack(lease)).await;
        }
        assert!(!healthy.cancel.is_cancelled());
        assert!(healthy.result.send(Outcome::completed()).is_ok());
        assert!(matches!(peer.completion(1).await, K::Completed(_)));
        peer.send(ack(1)).await;
        healthy.cancel.cancelled().await;
        peer.finish(&stop, task, false).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_reasons_are_replaced_without_changing_retry_policy() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let (tx, mut calls) = mpsc::channel(1);
        let worker = RemoteWorker::builder(&service.endpoint)
            .credits(1)
            .handler("work", Hold(tx));
        let (mut peer, stop, task) = service.connect(worker).await;
        peer.register(500).await;
        let retry = |reason| {
            Outcome::new(K::Retryable(wire::OutcomeRetryable {
                reason,
                until_ms: Some(123),
            }))
        };
        for (id, outcome, expected) in [
            (
                1,
                Outcome::failed("é".repeat(128)),
                Outcome::failed("é".repeat(128)),
            ),
            (
                2,
                Outcome::failed("x".repeat(257)),
                Outcome::failed("failure reason exceeds limit"),
            ),
            (
                3,
                retry("é".repeat(129)),
                retry("failure reason exceeds limit".into()),
            ),
            (
                4,
                retry("x".repeat(takt_proto::INPUT)),
                Outcome::failed("completion exceeds frame limit"),
            ),
        ] {
            let call = peer.invoke(id, &mut calls).await;
            assert!(call.result.send(outcome).is_ok());
            assert!(peer.completion(id).await == expected.into_kind());
            peer.send(ack(id)).await;
        }
        peer.finish(&stop, task, false).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn disconnect_and_run_cancellation_release_inflight_handlers() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        for abort in [false, true] {
            let (tx, mut calls) = mpsc::channel(1);
            let worker = RemoteWorker::builder(&service.endpoint).handler("work", Hold(tx));
            let (peer, _stop, task) = service.connect(worker).await;
            peer.register(500).await;
            let mut call = peer.invoke(1, &mut calls).await;
            if abort {
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
                peer.output.closed().await;
            } else {
                drop(peer.output);
                assert!(matches!(task.await.unwrap(), Err(Error::Interrupted)));
            }
            call.cancel.cancelled().await;
            // Cancellation is cooperative, but this handler only waits on its
            // result. Seeing the receiver drop proves its task was also reaped.
            call.result.closed().await;
        }
    })
    .await
    .unwrap();
}
