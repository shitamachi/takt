#![allow(clippy::unwrap_used, clippy::panic)]
use super::*;
use tokio::sync::oneshot;

// Fill the real writer inside a single mailbox turn, so pump() cannot
// reclaim any segments before we exercise the hard limit.
async fn fill(a: &mut Actor) {
    for i in 0..200 {
        match a
            .port
            .command(Command::InternClass(format!(
                "c{}-{i}",
                a.port.state.index()
            )))
            .await
        {
            Ok(_) => (),
            Err(Error::Storage(StorageError::StoragePressure)) => return,
            Err(e) => panic!("{e}"),
        }
    }
    panic!("WAL did not reach its hard limit")
}

#[tokio::test]
async fn full_wal_defers_dispatch_and_disconnect_until_snapshot_publication() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        data_dir: dir.path().into(),
        ..Default::default()
    };
    cfg.storage.set_wal_max_bytes(4096);
    let e = Engine::open(cfg.clone()).await.unwrap();
    let (send, mut out) = mpsc::channel(8);
    let sid = e
        .mutate(move |a| {
            Box::pin(async move {
                a.port
                    .transact(|tx| {
                        tx.stage(Command::InternKind("task".into()))?;
                        tx.stage(Command::InternExecution(c::ExecutionSpec {
                            timeout_ms: 30000,
                            max_failures: 2,
                            retry_delay_ms: 0,
                            retry_backoff: c::RetryBackoff::Fixed,
                            resources: Default::default(),
                        }))?;
                        Ok(tx.stage(Command::UpsertMonitor {
                            spec: c::MonitorSpec {
                                id: c::MonitorId(c::Uuid::from_u128(1)),
                                enabled: true,
                                initial_due: Timestamp(0),
                                reset_first_window: None,
                                work: c::Work {
                                    kind: KindId(0),
                                    class: ClassId(0),
                                    exec_spec: c::ExecutionSpecId(0),
                                    payload_version: 1,
                                    payload: c::Bytes::new(),
                                },
                                cadence: c::Cadence::CompletionDriven {
                                    min_spacing_ms: std::num::NonZeroU64::MIN,
                                    carry_progress: false,
                                },
                            },
                            expected: c::Revision(0),
                            mode: c::UpdateMode::ApplyWhenIdle,
                        })?)
                    })
                    .await?;
                let sid = a
                    .register(
                        WorkerRegister {
                            worker_id: "w".into(),
                            kinds: vec!["task".into()],
                            max_credits: 1,
                            ..Default::default()
                        },
                        send,
                        oneshot::channel().0,
                    )
                    .await?;
                fill(a).await;
                assert!(matches!(
                    a.dispatch_batch(now()).await,
                    Err(Error::Storage(StorageError::StoragePressure))
                ));
                Ok(sid)
            })
        })
        .await
        .unwrap();
    let next = async |out: &mut mpsc::Receiver<Output>| {
        tokio::time::timeout(Duration::from_secs(5), out.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .payload
            .unwrap()
    };
    assert!(matches!(next(&mut out).await, E::Registered(_)));
    assert!(matches!(next(&mut out).await, E::Dispatch(_)));
    let (send, mut out) = mpsc::channel(8);
    e.mutate(move |a| {
        Box::pin(async move {
            // A reduced ceiling below the active count cannot mint credits.
            a.hub.sessions.get_mut(&sid).unwrap().max = 0;
            a.credit(sid, 1);
            assert_eq!(a.hub.sessions.get(&sid).unwrap().credit, 0);
            a.hub.sessions.get_mut(&sid).unwrap().max = 1;
            fill(a).await;
            assert!(matches!(
                a.disconnect(sid).await,
                Err(Error::Storage(StorageError::StoragePressure))
            ));
            assert_eq!(a.hub.interrupted.len(), 1);
            a.register(
                WorkerRegister {
                    worker_id: "other".into(),
                    kinds: vec!["task".into()],
                    max_credits: 1,
                    ..Default::default()
                },
                send,
                oneshot::channel().0,
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert!(matches!(next(&mut out).await, E::Registered(_)));
    let E::Dispatch(d) = next(&mut out).await else {
        panic!("lost deferred attempt")
    };
    assert_eq!(d.fencing_token.unwrap().attempt, 2);
    assert!(e.probes.is_ready());
    // Stop before the next pump. A full WAL and a durable in-flight
    // record now have to recover together on the next cold start.
    let (stop, done) = oneshot::channel();
    e.mutate(move |a| {
        Box::pin(async move {
            fill(a).await;
            a.stop(stop);
            Ok(())
        })
    })
    .await
    .unwrap();
    done.await.unwrap();
    let e = Engine::open(cfg).await.unwrap();
    e.call(|a| {
        let m = a
            .port
            .state
            .monitor(c::MonitorId(c::Uuid::from_u128(1)))
            .unwrap();
        assert_eq!(m.leases(), 0);
        assert!(m.next_due.is_some());
        Ok(())
    })
    .await
    .unwrap();
    e.shutdown().await.unwrap();
}
