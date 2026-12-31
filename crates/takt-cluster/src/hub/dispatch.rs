//! Select work, reserve resources and publish only committed attempts.
use super::*;

fn monitor_frame(monitor: &c::Monitor) -> EngineDispatch {
    EngineDispatch {
        entity_kind: EntityKind::Monitor as i32,
        entity_id: monitor.id.0.to_string(),
        monitor_window: monitor.next_window,
        monitor_revision: monitor.revision.0,
        payload_version: monitor.payload_version,
        payload: monitor.payload.to_vec(),
        checkpoint: monitor.checkpoint.as_ref().map(|v| v.data.to_vec()),
        ..Default::default()
    }
}

impl Actor {
    pub(crate) fn validate(&self, s: Option<&ExecutionSpec>) -> Result<()> {
        let resources: Vec<_> = s
            .ok_or(CoreError::Invalid)?
            .resources
            .iter()
            .map(|r| c::ResourceDemand {
                resource: r.resource.clone(),
                units: r.units,
                tokens: r.tokens,
                release_early: r.release_early,
            })
            .collect();
        self.gov.validate(&resources)?;
        if let Some(r) = &self.port.raft
            && r.shared.total() > 1
            && resources.len() > 1
        {
            r.shared
                .batch_owner(resources.iter().map(|frame| frame.resource.as_str()))
                .map_err(|_| GovError::Invalid)?;
        }
        Ok(())
    }

    pub(crate) async fn dispatch_batch(&mut self, time: Timestamp) -> Result<bool> {
        let state = &self.port.state;
        let job = state.next_job().and_then(|id| state.job(id));
        let monitor = state.next_monitor(time);
        self.hub.jobs_first = !self.hub.jobs_first;
        let mut frame = EngineDispatch::default();
        let (entity, kind, blocked, execution_id) =
            if let Some(job) = job.filter(|_| monitor.is_none() || self.hub.jobs_first) {
                frame.entity_kind = EntityKind::Job as i32;
                frame.entity_id = job.id.0.to_string();
                frame.namespace = job.key.namespace.clone();
                frame.payload_version = job.work.payload_version;
                frame.payload = job.work.payload.to_vec();
                frame.checkpoint = job.checkpoint.as_ref().map(|v| v.data.to_vec());
                (
                    Entity::Job(job.id),
                    job.work.kind,
                    Blocked::Jobs(job.work.kind),
                    job.work.exec_spec,
                )
            } else if let Some(monitor) = monitor {
                frame = monitor_frame(monitor);
                (
                    Entity::Monitor(monitor.id),
                    monitor.kind,
                    Blocked::Group(monitor.kind, monitor.current_class),
                    monitor.exec_spec,
                )
            } else {
                return Ok(false);
            };
        frame.kind = view::kind(state, kind)?;
        let Some(session_id) = self.hub.choose(&frame.kind) else {
            self.block(blocked);
            self.hub.parked.entry(kind).or_default().insert(blocked);
            return Ok(true);
        };
        let mut tx = TxOverlay::new(state, self.port.term, time)?;
        let token = match tx.stage(Command::Dispatch(entity)) {
            Ok(StageResult::Dispatched(t)) => t,
            Err(CoreError::Capacity) => {
                self.block(blocked);
                self.hub.budget.insert(blocked);
                return Ok(true);
            }
            _ => return Err(CoreError::Invalid.into()),
        };
        let spec = state.execution(execution_id).ok_or(CoreError::Missing)?;
        let until = Instant::now() + Duration::from_millis(spec.timeout_ms);
        frame.deadline_ms = time.0.saturating_add(spec.timeout_ms);
        let id = self.hub.next()?;
        let key = LeaseKey { id, token };
        let remote = match &self.port.raft {
            Some(r) => r.reservations(&spec.resources)?,
            None => None,
        };
        let local = remote.as_ref().map(|plan| plan.local.as_slice());
        let reservation = match self
            .gov
            .reserve(key, until, local.unwrap_or(&spec.resources))
        {
            Err(GovError::Invalid) => {
                // Persisted work may refer to a removed or downsized pool.
                // Editing/removing the head or restarting re-evaluates this group.
                self.block(blocked);
                self.hub.invalid.insert(entity, blocked);
                return Ok(true);
            }
            other => other?,
        };
        if let Some(waiter) = reservation {
            self.block(blocked);
            let handle = self.waits.spawn(async move {
                waiter.wait().await;
                entity
            });
            self.hub.pending.insert(entity, (blocked, handle));
            return Ok(true);
        }
        let deadline = frame.deadline_ms;
        let kind_name = frame.kind.clone();
        let mut batch = vec![(
            Flight {
                entity,
                kind,
                key,
                session_id,
                until,
                retired: false,
            },
            frame,
        )];
        if remote.is_none()
            // Only batch reversible local reservations. Rate debits must
            // not be spent speculatively by a suffix.
            && spec.resources.iter().all(|d| d.tokens == 0)
            && let Blocked::Group(kind, class) = blocked
        {
            let free = self.hub.sessions.get(&session_id).map_or(0, |s| s.credit);
            for monitor in state
                .due_group(kind, class, time)
                .take((free as usize).min(self.port.batch_limit))
                .skip(1)
            {
                if monitor.exec_spec != execution_id || Instant::now() >= until {
                    break;
                }
                let entity = Entity::Monitor(monitor.id);
                let Ok(id) = self.hub.next() else {
                    break;
                };
                let Ok(token) = tx.try_dispatch(entity, |token| {
                    // Drop any waiter immediately. The next turn will register
                    // one for the head if the pool is still saturated.
                    matches!(
                        self.gov
                            .reserve(LeaseKey { id, token }, until, &spec.resources),
                        Ok(None)
                    )
                }) else {
                    break;
                };
                let key = LeaseKey { id, token };
                let mut frame = monitor_frame(monitor);
                frame.kind.clone_from(&kind_name);
                frame.deadline_ms = time.0.saturating_add(spec.timeout_ms);
                batch.push((
                    Flight {
                        entity,
                        kind,
                        key,
                        session_id,
                        until,
                        retired: false,
                    },
                    frame,
                ));
            }
        }
        // Finish the overlay before pumping machine events. The delta
        // remains uncommitted until all required owners have confirmed.
        let delta = tx.into_delta_batch();
        if let Some(plan) = remote
            && let Some(r) = &mut self.port.raft
            && !r.prepare(&mut self.port.state, key, deadline, plan).await
        {
            self.close_lease(key);
            self.block(blocked);
            let handle = self.waits.spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                entity
            });
            self.hub.pending.insert(entity, (blocked, handle));
            return Ok(true);
        }
        if let Err(e) = self.port.commit(delta).await {
            for (flight, _) in batch {
                self.close_lease(flight.key);
            }
            return Err(e);
        }
        // Index the entire committed batch before attempting any send. A
        // broken stream can then interrupt even its unsent suffix.
        let width = batch.len();
        let session = self
            .hub
            .sessions
            .get_mut(&session_id)
            .ok_or(Error::Closed)?;
        for (flight, frame) in &mut batch {
            let id = flight.key.id;
            frame.lease_id = id;
            frame.fencing_token = Some(view::token(flight.key.token));
            self.hub.deadlines.insert((flight.until, id));
            self.hub
                .by_entity
                .entry(flight.entity)
                .or_default()
                .insert(id);
            self.hub.owners.insert(id, *flight);
            session.active.insert(id);
        }
        for kind in &session.kinds {
            if let Some(count) = self.hub.slots.get_mut(kind) {
                count.0 += width as u64;
            }
        }
        self.credit(session_id, -(width as i64));
        for (_, frame) in batch {
            if self
                .hub
                .sessions
                .get(&session_id)
                .ok_or(Error::Closed)?
                .send(E::Dispatch(frame))
                .is_err()
            {
                self.disconnect(session_id).await?;
                break;
            }
        }
        Ok(true)
    }
}
