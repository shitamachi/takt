#![allow(clippy::unwrap_used)]
use super::*;

fn token() -> wire::FencingToken {
    wire::FencingToken {
        shard_id: 1,
        term: 1,
        log_index: 1,
        attempt: 1,
    }
}

#[tokio::test]
async fn saturated_output_still_delivers_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let engine = EmbeddedEngine::builder()
        .data_dir(dir.path())
        .build()
        .await
        .unwrap();
    let mut worker = Worker::default();
    let cancelled = CancellationToken::new();
    let signal = cancelled.clone();
    worker.handlers.insert(
        "work".into(),
        Arc::new(move |ctx, _| {
            let signal = signal.clone();
            Box::pin(async move {
                ctx.cancellation().cancelled().await;
                signal.cancel();
                Outcome::completed()
            })
        }),
    );
    let (output, _blocked) = mpsc::channel(1);
    output.try_send(wire::WorkerFrame::default()).unwrap();
    let (input, frames) = mpsc::channel(2);
    let task = tokio::spawn(worker.drive(
        Transport::Local(engine.local.clone()),
        CancellationToken::new(),
        output,
        Box::pin(ReceiverStream::new(frames)),
        1,
    ));
    let dispatch = E::Dispatch(wire::EngineDispatch {
        lease_id: 1,
        kind: "work".into(),
        fencing_token: Some(token()),
        ..Default::default()
    });
    let cancel = E::Cancel(wire::EngineCancel {
        lease_id: 1,
        ..Default::default()
    });
    for payload in [dispatch, cancel] {
        tokio::time::sleep(Duration::from_millis(5)).await;
        input
            .send(Ok(wire::EngineFrame {
                payload: Some(payload),
            }))
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), cancelled.cancelled())
        .await
        .unwrap();
    drop(input);
    assert!(matches!(task.await.unwrap(), Err(Error::Interrupted)));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn bad_report_does_not_strand_remaining_grants() {
    let dir = tempfile::tempdir().unwrap();
    let mut pool = ResourcePoolPolicy::rate_limited(1, 0, 0);
    pool.acquire_on_charge = true;
    let engine = EmbeddedEngine::builder()
        .data_dir(dir.path())
        .resource_pool("p", pool)
        .build()
        .await
        .unwrap();
    let key = takt_governor::LeaseKey {
        id: 1,
        token: takt_proto::decode::token(Some(token())).unwrap(),
    };
    let governor = &engine.local.governor;
    governor
        .reserve(
            key,
            tokio::time::Instant::now() + Duration::from_secs(5),
            &[],
        )
        .unwrap();
    let client = GovernorClient {
        key,
        transport: Transport::Local(engine.local.clone()),
        cancel: CancellationToken::new(),
    };
    let demand = [ResourceCallDemand::scoped("p", 1)];
    let mut grants = client.try_acquire(&demand).await.unwrap();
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
    assert!(client.try_acquire(&demand).await.is_ok());
    governor.close(key);
    engine.shutdown().await.unwrap();
}
