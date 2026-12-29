use super::*;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use wire::{engine_frame::Payload as E, worker_frame::Payload as W};

#[derive(PartialEq, Eq)]
enum Drain {
    Running,
    Requested,
    Sent,
}

impl Worker {
    pub(super) async fn start(
        self: Arc<Self>,
        t: Transport,
        stop: CancellationToken,
    ) -> Result<impl Future<Output = Result<()>> + Send> {
        let (tx, rx) = mpsc::channel(64);
        let register = wire::WorkerRegister {
            worker_id: self.id.0.clone(),
            shard_id: match &t {
                Transport::Local(_) => 1,
                Transport::Remote(_, r) => r.1,
            },
            kinds: self.handlers.keys().cloned().collect(),
            max_credits: self.credits.0,
            ..Default::default()
        };
        tx.send(wire::WorkerFrame {
            payload: Some(W::Register(register)),
        })
        .await
        .map_err(|_| Error::Interrupted)?;
        let rx = ReceiverStream::new(rx);
        let mut frames: Frames = match &t {
            Transport::Local(backend) => backend.open_session(Box::pin(rx.map(Ok))).await?,
            Transport::Remote(c, _) => Box::pin(
                wire::worker_service_client::WorkerServiceClient::new(c.clone())
                    .max_decoding_message_size(takt_proto::INPUT)
                    .max_encoding_message_size(takt_proto::INPUT)
                    .session(rx)
                    .await?
                    .into_inner(),
            ),
        };
        let Some(E::Registered(r)) = frames.next().await.transpose()?.and_then(|f| f.payload)
        else {
            return Err(Error::Interrupted);
        };
        Ok(self.drive(t, stop, tx, frames, r.heartbeat_interval_ms))
    }

    pub(super) async fn drive(
        self: Arc<Self>,
        transport: Transport,
        stop: CancellationToken,
        tx: mpsc::Sender<wire::WorkerFrame>,
        mut frames: Frames,
        heartbeat_ms: u64,
    ) -> Result<()> {
        let root = CancellationToken::new();
        let mut active = HashMap::<u64, CancellationToken>::new();
        let mut tasks = tokio::task::JoinSet::new();
        // Drop order matters: signal handlers before JoinSet aborts them.
        let _guard = root.clone().drop_guard();
        let heartbeat = Duration::from_millis(heartbeat_ms.max(1));
        let mut tick = tokio::time::interval(heartbeat);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Keep only one unsent frame. Backpressure stops polling new
        // completions, never incoming cancellation or acknowledgements.
        let mut pending = None;
        let mut drain = Drain::Running;
        let silence = heartbeat.saturating_mul(3);
        // Inbound traffic must not mask a stuck send. The write clock is
        // armed only while a frame is pending, independent of handler duration.
        let read_timeout = tokio::time::sleep(silence);
        let write_timeout = tokio::time::sleep(silence);
        tokio::pin!(read_timeout, write_timeout);
        loop {
            if drain == Drain::Requested && pending.is_none() {
                pending = Some(W::Drain(wire::WorkerDrain::default()));
                write_timeout.set(tokio::time::sleep(silence));
            }
            let send = tokio::select! {
                _ = stop.cancelled(), if drain == Drain::Running => {
                    drain = Drain::Requested;
                    continue;
                }
                _ = &mut read_timeout => return Err(Error::Interrupted),
                _ = &mut write_timeout, if pending.is_some() => return Err(Error::Interrupted),
                permit = tx.reserve(), if pending.is_some() => {
                    if matches!(pending, Some(W::Drain(_))) {
                        drain = Drain::Sent;
                    }
                    permit.map_err(|_| Error::Interrupted)?.send(wire::WorkerFrame {
                        payload: pending.take(),
                    });
                    continue;
                }
                _ = tick.tick(), if pending.is_none() => W::Heartbeat(wire::WorkerHeartbeat {
                    inflight_lease_ids: active.keys().copied().collect(),
                }),
                Some(result) = tasks.join_next(), if pending.is_none() && !tasks.is_empty() => {
                    W::Complete(result.map_err(|_| Error::Interrupted)?)
                }
                frame = frames.next() => {
                    let Some(p) = frame.transpose()?.and_then(|f| f.payload) else {
                        return if drain == Drain::Sent && active.is_empty() {
                            Ok(())
                        } else {
                            Err(Error::Interrupted)
                        };
                    };
                    read_timeout.set(tokio::time::sleep(silence));
                    match p {
                        E::Cancel(c) => {
                            if let Some(token) = active.get(&c.lease_id) {
                                token.cancel();
                            }
                        }
                        E::CompleteAck(a) => { active.remove(&a.lease_id); }
                        E::Dispatch(mut d) => {
                            let id = d.lease_id;
                            if active.contains_key(&id) || active.len() >= self.credits.0 as usize {
                                return Err(Error::Invalid);
                            }
                            let token = d.fencing_token;
                            let key = takt_governor::LeaseKey {
                                id,
                                token: takt_proto::decode::token(token).map_err(|_| Error::Invalid)?,
                            };
                            let handler = self.handlers.get(&d.kind).ok_or(Error::Invalid)?;
                            let payload = std::mem::take(&mut d.payload).into();
                            let cancel = root.child_token();
                            active.insert(id, cancel.clone());
                            let governor = GovernorClient::new(transport.clone(), key, cancel.clone(), silence);
                            let run = handler(ExecutionContext { dispatch: d, cancel, governor }, payload);
                            tasks.spawn(async move {
                                wire::WorkerComplete {
                                    lease_id: id,
                                    fencing_token: token,
                                    outcome: Some(run.await.into()),
                                    credit_replenish: 1,
                                }
                            });
                        }
                        E::HeartbeatAck(_) => {}
                        E::Registered(_) => return Err(Error::Invalid),
                    }
                    continue
                }
            };
            pending = Some(send);
            write_timeout.set(tokio::time::sleep(silence));
        }
    }
}
