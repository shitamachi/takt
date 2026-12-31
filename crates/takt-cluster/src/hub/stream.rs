//! Validate inbound frames and batch immediately available completions.
use super::*;
use crate::runtime::ActorCmd;

impl Actor {
    async fn complete_batch(&mut self, session_id: u64, batch: Vec<WorkerComplete>) -> Result<()> {
        use outcome::Kind as K;
        let mut seen = HashSet::new();
        let mut commits = Vec::with_capacity(batch.len());
        let mut tx = TxOverlay::new(&self.port.state, self.port.term, now())?;
        for completion in batch {
            let id = completion.lease_id;
            let flight = *self.hub.owners.get(&id).ok_or(CoreError::StaleLease)?;
            if !seen.insert(id)
                || flight.session_id != session_id
                || decode::token(completion.fencing_token)? != flight.key.token
            {
                return Err(CoreError::StaleLease.into());
            }
            let label = if flight.retired {
                None
            } else {
                let outcome = completion.outcome.ok_or(CoreError::Invalid)?;
                let label = match outcome.kind.as_ref().ok_or(CoreError::Invalid)? {
                    K::Completed(_) => "completed",
                    K::Skipped(_) => "skipped",
                    K::Retryable(_) => "retryable",
                    K::PermanentFailure(_) => "failed",
                    K::Yield(_) => "yield",
                    K::Deferred(_) => "deferred",
                    K::CompletionNext(_) => "completion_next",
                    K::PolicyResult(_) => "policy_result",
                    K::EmitBatch(page) => {
                        if self
                            .port
                            .raft
                            .as_ref()
                            .is_some_and(|r| r.shared.total() > 1)
                        {
                            for id in &page.ack_failure_job_ids {
                                if self.port.state.job(c::JobId(decode::uuid(id)?)).is_none() {
                                    return Err(Error::CrossShard);
                                }
                            }
                        }
                        for j in &page.children {
                            if let Some(raft) = &self.port.raft
                                && takt_proto::route::shard(
                                    &j.shard_key,
                                    &j.id,
                                    raft.shared.total(),
                                ) != self.port.state.shard().0
                            {
                                return Err(Error::CrossShard);
                            }
                            self.validate(j.execution.as_ref())?;
                        }
                        "emit_batch"
                    }
                };
                let outcome = decode::outcome(&mut tx, outcome)?;
                tx.stage(Command::Complete {
                    entity: flight.entity,
                    token: flight.key.token,
                    outcome,
                })?;
                Some(label)
            };
            commits.push((flight, label, completion.credit_replenish));
        }
        let pos = self.port.commit(tx.into_delta_batch()).await?;
        // Nothing fallible between the durability barrier and retiring the
        // entire batch. A closed output must not strand a committed suffix.
        for &(flight, label, replenish) in &commits {
            self.close_lease(flight.key);
            self.hub.pop(flight.key.id);
            self.credit(session_id, replenish.into());
            if let Some(label) = label {
                self.port
                    .probes
                    .completed(self.port.state.metric_kind(flight.kind), label);
            }
        }
        self.budget_changed();
        let session = self.hub.sessions.get(&session_id).ok_or(Error::Closed)?;
        for (flight, label, _) in commits {
            if session
                .send(E::CompleteAck(EngineCompleteAck {
                    lease_id: flight.key.id,
                    position: label.map(|_| pos),
                }))
                .is_err()
            {
                self.disconnect(session_id).await?;
                return Err(Error::Closed);
            }
        }
        Ok(())
    }

    pub(crate) async fn receive(&mut self, session_id: u64, frames: Vec<W>) -> Result<bool> {
        let mut frames = frames.into_iter().peekable();
        while let Some(p) = frames.next() {
            self.expire().await?;
            let s = self
                .hub
                .sessions
                .get_mut(&session_id)
                .ok_or(CoreError::StaleLease)?;
            match p {
                W::Register(_) => return Err(CoreError::Invalid.into()),
                W::Heartbeat(_) => {
                    self.hub.heartbeat.remove(&(s.until, session_id));
                    s.until = expiry();
                    self.hub.heartbeat.insert((s.until, session_id));
                    s.send(E::HeartbeatAck(EngineHeartbeatAck {
                        server_time_ms: now().0,
                    }))?;
                }
                W::GrantCredits(g) => self.credit(session_id, g.additional_credits.into()),
                W::Drain(_) => {
                    s.draining = true;
                    self.credit(session_id, 0);
                }
                W::Complete(completion) => {
                    let mut remaining = batch_cost(&completion)
                        .and_then(|cost| self.port.completion_bytes.checked_sub(cost))
                        .unwrap_or_default();
                    let mut batch = vec![completion];
                    while batch.len() < self.port.batch_limit
                        && let Some(W::Complete(next)) = frames.peek()
                        && let Some(cost) = batch_cost(next)
                        && cost <= remaining
                        && let Some(W::Complete(next)) = frames.next()
                    {
                        remaining -= cost;
                        batch.push(next);
                    }
                    self.complete_batch(session_id, batch).await?;
                }
            }
        }
        Ok(self
            .hub
            .sessions
            .get(&session_id)
            .is_some_and(|s| !s.draining || !s.active.is_empty()))
    }
}

impl Engine {
    pub async fn session_stream(
        &self,
        mut input: impl Stream<Item = std::result::Result<WorkerFrame, Status>> + Send + Unpin + 'static,
    ) -> std::result::Result<ReceiverStream<Output>, Status> {
        let first = tokio::select! {
            biased;
            _ = self.scope.draining.cancelled() => return Err(Error::Closed.into()),
            _ = self.scope.cancel.cancelled() => return Err(Error::Closed.into()),
            frame = input.next() => frame.transpose()?,
        };
        let Some(W::Register(r)) = first.and_then(|frame| frame.payload) else {
            return Err(Status::invalid_argument("registration required"));
        };
        let capacity = (r.max_credits.min(4096) as usize) * 3 + 8;
        let (out, rx) = mpsc::channel(capacity + 1); // One reserved terminal status.
        let engine = match &self.fleet {
            Some(groups) => groups
                .get(&r.shard_id.max(1))
                .ok_or_else(crate::cross_shard)?,
            None => self,
        }
        .background_handle();
        if let Some(c) = &engine.cluster
            && !c.serving()
        {
            return Err(c.redirect());
        }
        // The pump owns registration and cleanup as a single task. The RPC
        // can disappear after acceptance but before receiving the session ID.
        let (registered, ready) = tokio::sync::oneshot::channel();
        self.scope.background(async move {
            let (stop, mut closed) = tokio::sync::oneshot::channel();
            let result = engine
                .request(|reply| ActorCmd::Register {
                    registration: r,
                    output: out.clone(),
                    stop,
                    reply,
                })
                .await;
            let session_id = match result {
                Ok(id) => id,
                Err(error) => {
                    let _ = registered.send(Err(error));
                    return;
                }
            };
            let _ = registered.send(Ok(()));
            while !out.is_closed() {
                let frame = tokio::select! {
                    _ = &mut closed => break,
                    _ = out.closed() => break,
                    v = input.next() => v,
                };
                let Some(Ok(WorkerFrame { payload: Some(p) })) = frame else {
                    break;
                };
                let mut frames = vec![p];
                // Drain only immediately ready frames. Never delay a single ACK
                // waiting for another worker message.
                let eof = std::future::poll_fn(|cx| {
                    use std::task::Poll;
                    while frames.len() < 64
                        && matches!(frames.last(), Some(W::Complete(completion)) if batch_cost(completion).is_some())
                    {
                        match std::pin::Pin::new(&mut input).poll_next(cx) {
                            Poll::Ready(Some(Ok(WorkerFrame { payload: Some(p) }))) => {
                                frames.push(p)
                            }
                            Poll::Pending => break,
                            _ => return Poll::Ready(true),
                        }
                    }
                    Poll::Ready(false)
                })
                .await;
                match engine
                    .request(|reply| ActorCmd::Frames { session_id, frames, reply })
                    .await
                {
                    Ok(true) if !eof => {}
                    Ok(_) => break,
                    Err(e) => {
                        let _ = out.try_send(Err(e.into()));
                        break;
                    }
                }
            }
            let _ = engine
                .request(|reply| ActorCmd::Disconnect { session_id, reply })
                .await;
        });
        ready.await.map_err(|_| Error::Closed)??;
        Ok(ReceiverStream::new(rx))
    }
}
