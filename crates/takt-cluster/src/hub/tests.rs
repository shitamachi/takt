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
    let mut cfg = Config::new(dir.path());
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

#[tokio::test]
async fn cancelled_registration_retires_accepted_credits_without_a_heartbeat_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(Config::new(dir.path())).await.unwrap();
    let (input, stream) = mpsc::channel(1);
    input
        .try_send(Ok(WorkerFrame {
            payload: Some(W::Register(WorkerRegister {
                worker_id: "client".into(),
                kinds: vec!["task".into()],
                max_credits: 16,
                ..Default::default()
            })),
        }))
        .unwrap();

    // The actor accepts the registration while the RPC is not being polled.
    let mut registration = Box::pin(engine.session_stream(ReceiverStream::new(stream)));
    assert!(futures_util::FutureExt::now_or_never(registration.as_mut()).is_none());
    let wait_for = async |count| {
        tokio::time::timeout(Duration::from_secs(1), async {
            while engine.call(|actor| Ok(actor.hub.stats().2)).await.unwrap() != count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    };
    wait_for(16).await;
    drop(registration);
    wait_for(0).await;
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn stale_wait_result_cannot_resume_a_replacement_subscription() {
    let root = tempfile::tempdir().unwrap();
    let engine = Engine::open(Config::new(root.path())).await.unwrap();
    engine
        .call(|actor| {
            let entity = Entity::Job(c::JobId(c::Uuid::from_u128(1)));
            let stale = actor.waits.spawn(async move { entity });
            let current = actor.waits.spawn(std::future::pending());
            let id = current.id();
            actor
                .hub
                .pending
                .insert(entity, (Blocked::Jobs(KindId(0)), current));
            actor.resume_waiter(stale.id(), entity);
            assert_eq!(actor.hub.pending.get(&entity).unwrap().1.id(), id);
            Ok(())
        })
        .await
        .unwrap();
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn replacement_status_survives_a_full_outbound_queue() {
    let root = tempfile::tempdir().unwrap();
    let engine = Engine::open(Config::new(root.path())).await.unwrap();
    // One normal slot, filled by Registered, plus the terminal permit.
    let (out, mut first) = mpsc::channel(2);
    let (new, mut second) = mpsc::channel(2);
    engine
        .mutate(move |actor| {
            Box::pin(async move {
                let registration = WorkerRegister {
                    worker_id: "stable".into(),
                    kinds: vec!["task".into()],
                    max_credits: 1,
                    ..Default::default()
                };
                let id = actor
                    .register(registration.clone(), out, oneshot::channel().0)
                    .await?;
                actor
                    .register(registration, new, oneshot::channel().0)
                    .await?;
                // A delayed disconnect from the superseded pump is harmless.
                actor.disconnect(id).await?;
                assert_eq!(actor.hub.stats(), (1, 0, 1));
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(matches!(
        first.recv().await.unwrap().unwrap().payload,
        Some(E::Registered(_))
    ));
    assert_eq!(
        first.recv().await.unwrap().unwrap_err().code(),
        tonic::Code::AlreadyExists
    );
    assert!(first.recv().await.is_none());
    assert!(matches!(
        second.recv().await.unwrap().unwrap().payload,
        Some(E::Registered(_))
    ));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn moving_an_active_lease_wakes_the_previous_budget_group() {
    use control_service_server::ControlService;
    use tonic::Request;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.dispatch = false;
    cfg.storage.admission = toml::from_str("[single]\nkinds=['a']\nmax_unfinished=1").unwrap();
    let e = Engine::open(cfg).await.unwrap();
    let request = |id: u128, kind: &str, revision| {
        Request::new(UpsertMonitorRequest {
            spec: Some(MonitorSpec {
                id: c::Uuid::from_u128(id).to_string(),
                enabled: true,
                work: Some(WorkPayload {
                    kind: kind.into(),
                    payload_version: 1,
                    ..Default::default()
                }),
                execution: Some(ExecutionSpec {
                    timeout_ms: 30000,
                    max_failures: 2,
                    backoff: Some(execution_spec::Backoff::Fixed(FixedBackoff {})),
                    ..Default::default()
                }),
                cadence: Some(monitor_spec::Cadence::CompletionDriven(
                    CompletionDrivenCadence {
                        min_spacing_ms: 1,
                        ..Default::default()
                    },
                )),
                cursor_mode: CursorUpdateMode::Continue as i32,
                ..Default::default()
            }),
            expected_revision: revision,
            update_mode: UpdateMode::KeepInFlightContinue as i32,
        })
    };
    e.upsert_monitor(request(1, "a", 0)).await.unwrap();
    e.upsert_monitor(request(2, "a", 0)).await.unwrap();
    let (send, mut out) = mpsc::channel(8);
    let first = e
        .mutate(move |a| {
            Box::pin(async move {
                a.register(
                    WorkerRegister {
                        worker_id: "both".into(),
                        kinds: vec!["a".into()],
                        max_credits: 2,
                        ..Default::default()
                    },
                    send,
                    oneshot::channel().0,
                )
                .await?;
                let time = now();
                let id = a.port.state.next_monitor(time).unwrap().id;
                assert!(a.dispatch_batch(time).await?);
                assert!(a.dispatch_batch(time).await?);
                assert_eq!(a.hub.budget.len(), 1);
                assert!(a.port.state.next_monitor(time).is_none());
                Ok(id)
            })
        })
        .await
        .unwrap();
    e.upsert_monitor(request(first.0.as_u128(), "b", 1))
        .await
        .unwrap();
    e.mutate(move |a| {
        Box::pin(async move {
            assert!(a.hub.budget.is_empty());
            assert_eq!(a.port.state.monitor(first).unwrap().leases(), 1);
            assert!(a.dispatch_batch(now()).await?);
            assert_eq!(a.hub.owners.len(), 2);
            Ok(())
        })
    })
    .await
    .unwrap();
    assert!(matches!(
        out.try_recv().unwrap().unwrap().payload,
        Some(E::Registered(_))
    ));
    for _ in 0..2 {
        assert!(matches!(
            out.try_recv().unwrap().unwrap().payload,
            Some(E::Dispatch(_))
        ));
    }
    e.shutdown().await.unwrap();
}
