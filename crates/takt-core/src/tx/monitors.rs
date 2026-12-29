//! Plan definition changes and fenced monitor outcomes.
use super::*;

impl Scratch<'_, '_> {
    pub(super) fn put_monitor(&mut self, monitor: Monitor, full: bool) -> Result<(), CoreError> {
        let budget = &self.tx.base.budget;
        let old = self.tx.monitor(monitor.id);
        if let Some(previous) = old {
            self.usage.adjust(
                budget.mask(previous.kind, previous.current_class),
                -(previous.leases() as isize),
            );
        }
        self.usage.adjust(
            budget.mask(monitor.kind, monitor.current_class),
            monitor.leases() as isize,
        );
        budget.check(&self.usage)?;
        if let Some(previous) = old
            && !full
        {
            self.changes.push(Change::Advance(
                monitor.id,
                Advance::between(previous, &monitor),
            ));
        } else {
            self.changes.push(Change::Monitor(monitor));
        }
        Ok(())
    }

    pub(super) fn upsert(
        &mut self,
        spec: MonitorSpec,
        expected: Revision,
        mode: UpdateMode,
    ) -> Result<StageResult, CoreError> {
        self.admission = true;
        self.tx.work(&spec.work)?;
        let old = self.tx.monitor(spec.id);
        if old.map_or(Revision(0), |monitor| monitor.revision) != expected
            || old.is_some_and(|monitor| monitor.status == MonitorStatus::Deleted)
        {
            return Err(CoreError::RevisionConflict);
        }
        if old.is_some_and(|monitor| monitor.blocks_idle_update(&spec))
            && mode == UpdateMode::ApplyWhenIdle
        {
            return Err(CoreError::NotReady);
        }
        let revision = Revision(expected.0.checked_add(1).ok_or(CoreError::Invalid)?);
        let window = spec
            .reset_first_window
            .unwrap_or_else(|| old.map_or(0, |monitor| monitor.next_window));
        let round = match (mode, old) {
            (UpdateMode::KeepInFlightContinue, Some(monitor)) => {
                // A continued attempt still owns its original window. Switching
                // to dispatch-time advancement would give it two cursors.
                if !matches!(monitor.round, MonitorRound::Idle)
                    && (spec.reset_first_window.is_some()
                        || monitor.cadence.parallel() != spec.cadence.parallel())
                {
                    return Err(CoreError::NotReady);
                }
                monitor.round.clone()
            }
            _ => MonitorRound::Idle,
        };
        if spec.cadence.parallel()
            && spec.reset_first_window.is_none()
            && old.is_some_and(|m| m.checkpoint.is_some())
        {
            return Err(CoreError::Invalid);
        }
        let continued = old.filter(|monitor| {
            spec.reset_first_window.is_none()
                && std::mem::discriminant(&monitor.cadence) == std::mem::discriminant(&spec.cadence)
        });
        match spec.cadence {
            Cadence::FixedInterval { missed, .. } => {
                valid(!matches!(missed, MissedPolicy::CatchUp(n) if n.get() > 1024))?;
            }
            Cadence::PolicyDriven {
                policy,
                healthy_class,
                ..
            } => {
                self.tx.policy(policy)?;
                self.tx.class(healthy_class)?;
            }
            Cadence::CompletionDriven { .. } => (),
        }
        let next_due = if !spec.enabled || (round.flight().is_some() && !spec.cadence.parallel()) {
            None
        } else if let Some(monitor) = continued {
            if (monitor.status == MonitorStatus::Paused
                || (monitor.in_flight().is_some()
                    && round.flight().is_none()
                    && monitor.next_due.is_none()))
                && monitor.condition != PARKED
            {
                Some(spec.initial_due)
            } else {
                monitor.next_due
            }
        } else if let Cadence::FixedInterval {
            anchor,
            interval_ms,
            ..
        } = spec.cadence
        {
            Some(
                anchor.after(
                    window
                        .checked_mul(interval_ms.get())
                        .ok_or(CoreError::Invalid)?,
                )?,
            )
        } else {
            Some(spec.initial_due)
        };
        let monitor = Monitor {
            id: spec.id,
            revision,
            status: if spec.enabled {
                MonitorStatus::Enabled
            } else {
                MonitorStatus::Paused
            },
            kind: spec.work.kind,
            initial_class: spec.work.class,
            current_class: continued.map_or(spec.work.class, |monitor| monitor.current_class),
            exec_spec: spec.work.exec_spec,
            payload_version: spec.work.payload_version,
            payload: spec.work.payload,
            cadence: spec.cadence,
            next_window: window,
            next_due,
            condition: continued.map_or(0, |monitor| monitor.condition),
            streak_counters: continued.map_or([0; 2], |monitor| monitor.streak_counters),
            failures: continued.map_or(0, |monitor| monitor.failures),
            checkpoint: old
                .filter(|_| spec.reset_first_window.is_none())
                .and_then(|monitor| monitor.checkpoint.clone()),
            round,
            last_attempt: old.map_or(AttemptId(0), |monitor| monitor.last_attempt),
        };
        self.put_monitor(monitor, true)?;
        Ok(StageResult::Revision(revision))
    }

    pub(super) fn complete_monitor(
        &mut self,
        id: MonitorId,
        token: Option<FencingToken>,
        outcome: Outcome,
    ) -> Result<(), CoreError> {
        let mut monitor = self.tx.monitor(id).ok_or(CoreError::Missing)?.clone();
        let now = self.tx.batch.now;
        let MonitorRound::InFlight(flight) = &mut monitor.round else {
            return Err(CoreError::StaleLease);
        };
        if let Some(t) = token {
            if flight.started_token == t {
                if let Some(l) = flight.parallel.pop() {
                    flight.attempt = l.token.attempt;
                    flight.started_token = l.token;
                    flight.started_at = l.started_at;
                } else {
                    monitor.round = MonitorRound::Idle;
                }
            } else if let Some(i) = flight.parallel.iter().position(|l| l.token == t) {
                flight.parallel.swap_remove(i);
            } else {
                return Err(CoreError::StaleLease);
            }
        } else {
            if flight.started_token.term >= self.tx.batch.term
                || flight
                    .parallel
                    .iter()
                    .any(|l| l.token.term >= self.tx.batch.term)
            {
                return Err(CoreError::StaleLease);
            }
            monitor.round = MonitorRound::Idle;
        }
        let spec = self.tx.spec(monitor.exec_spec)?;
        let previous = monitor.failures;
        monitor.failures = 0;
        let mut emit = None;
        match outcome {
            Outcome::PolicyResult {
                outcome_tag,
                variant,
            } => {
                let Cadence::PolicyDriven { policy, .. } = monitor.cadence else {
                    return Err(CoreError::Invalid);
                };
                self.tx
                    .policy(policy)?
                    .advance(&mut monitor, now, outcome_tag, variant)?;
                monitor.checkpoint = None;
                monitor.next_window = monitor.next_window.saturating_add(1);
            }
            Outcome::Completed | Outcome::Skipped => {
                let skipped = matches!(outcome, Outcome::Skipped);
                match monitor.cadence {
                    Cadence::FixedInterval {
                        overlap: OverlapPolicy::Parallel,
                        ..
                    } => (),
                    Cadence::FixedInterval { .. } => {
                        valid(!skipped || !monitor.has_protected_checkpoint())?;
                        monitor.checkpoint = None;
                        monitor.current_class = monitor.initial_class;
                        monitor.fixed_next(now);
                    }
                    Cadence::CompletionDriven {
                        min_spacing_ms,
                        carry_progress,
                    } => {
                        if !carry_progress {
                            valid(!skipped || !monitor.has_protected_checkpoint())?;
                        }
                        monitor.next_due = Some(now.after(min_spacing_ms.get())?);
                        if !carry_progress {
                            monitor.checkpoint = None;
                        }
                        monitor.next_window = monitor.next_window.saturating_add(1);
                    }
                    Cadence::PolicyDriven { policy, .. } => {
                        valid(!skipped || !monitor.has_protected_checkpoint())?;
                        monitor.next_due =
                            Some(now.after(self.tx.policy(policy)?.default_cadence_ms.get())?);
                        monitor.checkpoint = None;
                        monitor.next_window = monitor.next_window.saturating_add(1);
                    }
                }
            }
            Outcome::Deferred(t) => {
                monitor.failures = previous;
                monitor.suspend_until(t);
            }
            Outcome::Retryable { until, .. } => {
                monitor.failures = previous.saturating_add(1);
                if monitor.failures < spec.max_failures {
                    monitor.suspend_until(
                        until.unwrap_or_else(|| spec.retry_at(now, monitor.failures)),
                    );
                }
            }
            Outcome::PermanentFailure { .. } => {
                monitor.failures = previous.saturating_add(1);
            }
            Outcome::Yield {
                until,
                checkpoint,
                class,
            } => {
                valid(!monitor.cadence.parallel())?;
                monitor.failures = previous;
                if let Some(c) = class {
                    self.tx.class(c)?;
                    monitor.current_class = c;
                }
                monitor.checkpoint = Some(Box::new(replace(
                    monitor.checkpoint.as_deref(),
                    checkpoint,
                )?));
                monitor.suspend_until(until);
            }
            Outcome::CompletionNext {
                next_due,
                skipped,
                progress,
                class,
            } => {
                let Cadence::CompletionDriven {
                    min_spacing_ms,
                    carry_progress,
                } = monitor.cadence
                else {
                    return Err(CoreError::Invalid);
                };
                if let Some(c) = class {
                    self.tx.class(c)?;
                    monitor.current_class = c;
                }
                valid(!skipped || monitor.checkpoint.as_ref().is_none_or(|cp| cp.rebuildable))?;
                if let Some(cp) = progress {
                    let cp = replace(monitor.checkpoint.as_deref(), cp)?;
                    if !skipped {
                        monitor.checkpoint = Some(Box::new(cp));
                    }
                } else if !carry_progress && !skipped {
                    monitor.checkpoint = None;
                }
                monitor.next_due = Some(next_due.max(now.after(min_spacing_ms.get())?));
                monitor.next_window = monitor.next_window.saturating_add(1);
            }
            Outcome::EmitBatch {
                next_due,
                checkpoint,
                children,
                ack_failures,
            } => {
                self.admission = true;
                valid(
                    !monitor.cadence.parallel()
                        && children.len() <= 64
                        && ack_failures.len() <= 64
                        && children.iter().map(|j| j.work.payload.len()).sum::<usize>() <= 131072,
                )?;
                monitor.checkpoint = Some(Box::new(replace(
                    monitor.checkpoint.as_deref(),
                    checkpoint,
                )?));
                monitor.suspend_until(next_due);
                emit = Some((children, ack_failures));
            }
        }
        if monitor.status != MonitorStatus::Enabled
            || (monitor.in_flight().is_some() && !monitor.cadence.parallel())
        {
            monitor.next_due = None;
        }
        self.put_monitor(monitor, false)?;
        if let Some((children, acks)) = emit {
            for id in acks {
                self.ack(id, RetentionHold::UntilFailureAck)?;
            }
            for child in children {
                self.submit(child, true)?;
            }
        }
        Ok(())
    }
}
