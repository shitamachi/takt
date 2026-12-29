use super::*;
use prost::Message;
use std::collections::hash_map::Entry;
use takt_governor::LeaseKey;
use tokio::task::{Id, JoinError, JoinSet};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use wire::{engine_frame::Payload as E, worker_frame::Payload as W};

#[derive(PartialEq, Eq)]
enum Drain {
    Running,
    Requested,
    Sent,
}

#[derive(PartialEq, Eq)]
enum Phase {
    Running,
    PendingSend,
    AwaitingAck,
}

struct Attempt {
    cancel: CancellationToken,
    phase: Phase,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        // Both normal retirement and losing the session end the lease for
        // callers holding a clone of ExecutionContext::cancellation().
        self.cancel.cancel();
    }
}

struct Session {
    worker: Arc<Worker>,
    transport: Transport,
    silence: Duration,
    // Field drop order signals every lease before JoinSet aborts the tasks.
    active: HashMap<u64, Attempt>,
    // Retain fencing information even when a handler unwinds without a result.
    running: HashMap<Id, LeaseKey>,
    tasks: JoinSet<Outcome>,
}

impl Transport {
    fn shard_id(&self) -> u32 {
        match self {
            Self::Local(_) => 1,
            Self::Remote(_, routes) => routes.1,
        }
    }
}

fn frame(payload: W) -> wire::WorkerFrame {
    wire::WorkerFrame {
        payload: Some(payload),
    }
}

fn completion(key: LeaseKey, outcome: Outcome) -> wire::WorkerFrame {
    let encode = |outcome: Outcome| {
        frame(W::Complete(wire::WorkerComplete {
            lease_id: key.id,
            fencing_token: Some(takt_proto::view::token(key.token)),
            outcome: Some(outcome.into()),
            credit_replenish: 1,
        }))
    };
    let mut message = encode(outcome);
    // Measure the complete protobuf envelope, including the lease and token.
    // A deterministic encoding failure must never become a reconnect loop.
    if message.encoded_len() > takt_proto::INPUT {
        return encode(Outcome::failed("completion exceeds frame limit"));
    }
    // Even a frame under the transport limit must respect the core's reason
    // limit. Preserve retry semantics and never transmit a partial reason.
    if let Some(W::Complete(done)) = &mut message.payload
        && let Some(
            K::PermanentFailure(wire::OutcomePermanentFailure { reason })
            | K::Retryable(wire::OutcomeRetryable { reason, .. }),
        ) = done
            .outcome
            .as_mut()
            .and_then(|outcome| outcome.kind.as_mut())
        && reason.len() > 256
    {
        *reason = "failure reason exceeds limit".into();
    }
    message
}

impl Session {
    fn dispatch(&mut self, mut dispatch: wire::EngineDispatch) -> Result<()> {
        let id = dispatch.lease_id;
        if id == 0 || self.active.len() >= self.worker.credits.0 as usize {
            return Err(Error::Protocol);
        }
        let Entry::Vacant(slot) = self.active.entry(id) else {
            return Err(Error::Protocol);
        };
        let token =
            takt_proto::decode::token(dispatch.fencing_token).map_err(|_| Error::Protocol)?;
        if token.shard.0 != self.transport.shard_id() {
            return Err(Error::Protocol);
        }
        let handler = self
            .worker
            .handlers
            .get(&dispatch.kind)
            .ok_or(Error::Protocol)?;
        let key = LeaseKey { id, token };
        let cancel = CancellationToken::new();
        let governor =
            GovernorClient::new(self.transport.clone(), key, cancel.clone(), self.silence);
        let payload = std::mem::take(&mut dispatch.payload).into();
        slot.insert(Attempt {
            cancel: cancel.clone(),
            phase: Phase::Running,
        });
        let run = Arc::clone(handler).run(
            ExecutionContext {
                dispatch,
                cancel,
                governor,
            },
            payload,
        );
        let task = self.tasks.spawn(run);
        self.running.insert(task.id(), key);
        Ok(())
    }

    fn completed(
        &mut self,
        joined: std::result::Result<(Id, Outcome), JoinError>,
    ) -> Result<wire::WorkerFrame> {
        let (task, outcome) = match joined {
            Ok(done) => done,
            Err(error) if error.is_panic() => {
                tracing::warn!("handler panicked, requesting retry");
                (error.id(), Outcome::retryable())
            }
            Err(_) => return Err(Error::Interrupted),
        };
        let key = self.running.remove(&task).ok_or(Error::Protocol)?;
        let attempt = self.active.get_mut(&key.id).ok_or(Error::Protocol)?;
        attempt.phase = Phase::PendingSend;
        Ok(completion(key, outcome))
    }

    fn sent(&mut self, id: u64) -> Result<()> {
        let attempt = self.active.get_mut(&id).ok_or(Error::Protocol)?;
        if attempt.phase != Phase::PendingSend {
            return Err(Error::Protocol);
        }
        attempt.phase = Phase::AwaitingAck;
        Ok(())
    }

    fn receive(&mut self, payload: E) -> Result<()> {
        match payload {
            E::Dispatch(dispatch) => self.dispatch(dispatch)?,
            E::Cancel(cancel) => {
                if let Some(attempt) = self.active.get(&cancel.lease_id) {
                    attempt.cancel.cancel();
                }
            }
            E::CompleteAck(ack) => {
                let Entry::Occupied(slot) = self.active.entry(ack.lease_id) else {
                    return Err(Error::Protocol);
                };
                if slot.get().phase != Phase::AwaitingAck {
                    return Err(Error::Protocol);
                }
                slot.remove();
            }
            E::HeartbeatAck(_) => {}
            E::Registered(_) => return Err(Error::Protocol),
        }
        Ok(())
    }
}

impl Worker {
    pub(super) async fn start(
        self: Arc<Self>,
        transport: Transport,
        stop: CancellationToken,
    ) -> Result<(Duration, impl Future<Output = Result<()>> + Send)> {
        let (tx, rx) = mpsc::channel(64);
        let register = wire::WorkerRegister {
            worker_id: self.id.0.clone(),
            shard_id: transport.shard_id(),
            kinds: self.handlers.keys().cloned().collect(),
            max_credits: self.credits.0,
            ..Default::default()
        };
        tx.send(frame(W::Register(register)))
            .await
            .map_err(|_| Error::Interrupted)?;
        let rx = ReceiverStream::new(rx);
        let mut frames: Frames = match &transport {
            Transport::Local(backend) => backend
                .open_session(Box::pin(rx.map(Ok)))
                .await
                .map_err(Error::session_status)?,
            Transport::Remote(c, _) => Box::pin(
                wire::worker_service_client::WorkerServiceClient::new(c.clone())
                    .max_decoding_message_size(takt_proto::INPUT)
                    .max_encoding_message_size(takt_proto::INPUT)
                    .session(rx)
                    .await
                    .map_err(Error::session_status)?
                    .into_inner(),
            ),
        };
        let first = frames
            .next()
            .await
            .ok_or(Error::Interrupted)?
            .map_err(Error::session_status)?;
        let Some(E::Registered(r)) = first.payload else {
            return Err(Error::Protocol);
        };
        if r.shard_id != transport.shard_id() {
            return Err(Error::Protocol);
        }
        let heartbeat = Duration::from_millis(r.heartbeat_interval_ms);
        Ok((
            heartbeat,
            self.drive(transport, stop, tx, frames, r.heartbeat_interval_ms),
        ))
    }

    pub(super) async fn drive(
        self: Arc<Self>,
        transport: Transport,
        stop: CancellationToken,
        tx: mpsc::Sender<wire::WorkerFrame>,
        mut frames: Frames,
        heartbeat_ms: u64,
    ) -> Result<()> {
        let heartbeat = Duration::from_millis(heartbeat_ms);
        let silence = heartbeat * 3;
        // All SDKs must be able to represent the silence budget in signed nanoseconds.
        if heartbeat.is_zero() || silence.as_nanos() > i64::MAX as u128 {
            return Err(Error::Protocol);
        }
        let mut session = Session {
            worker: self,
            transport,
            silence,
            active: HashMap::new(),
            running: HashMap::new(),
            tasks: JoinSet::new(),
        };
        let mut tick = tokio::time::interval(heartbeat);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Keep only one unsent frame. Backpressure stops polling new
        // completions, never incoming cancellation or acknowledgements.
        let mut pending = None;
        let mut drain = Drain::Running;
        // Inbound traffic must not mask a stuck send. The write clock is
        // armed only while a frame is pending, independent of handler duration.
        let read_timeout = tokio::time::sleep(silence);
        let write_timeout = tokio::time::sleep(silence);
        tokio::pin!(read_timeout, write_timeout);
        loop {
            if drain == Drain::Requested && pending.is_none() {
                pending = Some(frame(W::Drain(wire::WorkerDrain::default())));
                write_timeout.set(tokio::time::sleep(silence));
            }
            let send = tokio::select! {
                _ = stop.cancelled(), if drain == Drain::Running => {
                    drain = Drain::Requested;
                    continue;
                }
                _ = &mut read_timeout => return Err(Error::Interrupted),
                _ = &mut write_timeout, if pending.is_some() => return Err(Error::Interrupted),
                permit = tx.reserve(), if pending.is_some() && !tx.is_closed() => {
                    // The request channel can close before the response trailers
                    // arrive. Preserve their status until the pending write expires.
                    let Ok(permit) = permit else { continue };
                    let message = pending.take().ok_or(Error::Protocol)?;
                    match &message.payload {
                        Some(W::Drain(_)) => drain = Drain::Sent,
                        Some(W::Complete(done)) => session.sent(done.lease_id)?,
                        _ => {}
                    }
                    permit.send(message);
                    continue;
                }
                _ = tick.tick(), if pending.is_none() => frame(W::Heartbeat(wire::WorkerHeartbeat {
                    inflight_lease_ids: session.active.keys().copied().collect(),
                })),
                Some(result) = session.tasks.join_next_with_id(), if pending.is_none() && !session.tasks.is_empty() => {
                    session.completed(result)?
                }
                message = frames.next() => {
                    let Some(message) = message.transpose().map_err(Error::session_status)? else {
                        return if drain == Drain::Sent && session.active.is_empty() {
                            Ok(())
                        } else {
                            Err(Error::Interrupted)
                        };
                    };
                    read_timeout.set(tokio::time::sleep(silence));
                    session.receive(message.payload.ok_or(Error::Protocol)?)?;
                    continue;
                }
            };
            pending = Some(send);
            write_timeout.set(tokio::time::sleep(silence));
        }
    }
}
