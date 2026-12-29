use crate::{Engine, Error, Result, runtime::Actor};
use takt_core::{
    self as c, Command,
    CoreError::{Conflict, Invalid, Missing},
    Entity, JobId, MonitorId, StageResult,
};
use takt_proto::route::Route;
use takt_proto::{
    decode::{self, uuid},
    v1::*,
    view,
};
use tonic::{Request, Response, Status};
fn check(ok: bool) -> Result<()> {
    ok.then_some(()).ok_or(Invalid.into())
}

fn limit(n: u32, max: u32) -> Result<usize> {
    check((1..=max).contains(&n))?;
    Ok(n as usize)
}

fn job(id: &str) -> Result<JobId> {
    Ok(JobId(uuid(id)?))
}

fn monitor(id: &str) -> Result<MonitorId> {
    Ok(MonitorId(uuid(id)?))
}

fn consistency(n: i32) -> Result<()> {
    check(Consistency::try_from(n).is_ok())
}

impl Engine {
    async fn control_rpc<T: Send + 'static>(
        &self,
        method: &'static str,
        f: impl FnOnce(&mut Actor) -> Result<T> + Send + 'static,
    ) -> std::result::Result<Response<T>, Status> {
        let start = std::time::Instant::now();
        let result = self.call(f).await.map(Response::new).map_err(Status::from);
        self.probes
            .rpc("control", method, start, result.as_ref().err());
        result
    }

    async fn mutation_rpc<T: Send + 'static>(
        &self,
        method: &'static str,
        f: impl for<'a> FnOnce(&'a mut Actor) -> futures_util::future::BoxFuture<'a, Result<T>>
        + Send
        + 'static,
    ) -> std::result::Result<Response<T>, Status> {
        let start = std::time::Instant::now();
        let result = self
            .mutate(f)
            .await
            .map(Response::new)
            .map_err(Status::from);
        self.probes
            .rpc("control", method, start, result.as_ref().err());
        result
    }
}

// Explicit redirects occur before executing the request. Never retry an
// ambiguous forwarded mutation, and never forward a worker session.
// Replicated mutations already pass through client_write. Leader-local
// dispatch and snapshot triggers also have no linearizable read to serve.
macro_rules! route {
    ($engine:ident,$request:ident,$method:ident,write) => {
        route!(@leader,$engine,$request,$method,false,false);
    };
    ($engine:ident,$request:ident,$method:ident,$eventual:expr) => {
        route!(@leader,$engine,$request,$method,true,$eventual);
    };
    (@leader,$engine:ident,$request:ident,$method:ident,$barrier:literal,$eventual:expr) => {
        if let Some(groups)=&$engine.fleet {
            let id=$request.get_ref().target($engine.total());
            if id==0 {return Err(crate::cross_shard())}
            let child=groups.get(&id).ok_or_else(crate::cross_shard)?;
            return child.$method($request).await
        }
        if $request.get_ref().target($engine.total())!=$engine.shard(){return Err(crate::cross_shard())}
        if let Some(cluster) = &$engine.cluster && !$eventual {
            let start = std::time::Instant::now();
            if !cluster.serving() {
                let mut request = $request;
                let result = async {
                    let mut client = cluster.forward(&mut request)?;
                    tokio::time::timeout(crate::ha::FORWARD_TIMEOUT, client.$method(request))
                        .await.map_err(|_| Status::deadline_exceeded("forward timeout"))?
                }.await;
                $engine.probes.rpc("control", stringify!($method), start, result.as_ref().err());
                return result;
            }
            if $barrier && let Err(status) = cluster.read_index().await {
                $engine.probes.rpc("control", stringify!($method), start, Some(&status));
                return Err(status);
            }
        }
    };
}

#[tonic::async_trait]
impl control_service_server::ControlService for Engine {
    async fn put_policy(
        &self,
        request: Request<PutPolicyRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, put_policy, write);
        let r = request.into_inner();
        self.mutation_rpc("put_policy", move |a| {
            Box::pin(async move {
                a.port
                    .transact(|tx| {
                        let policy = decode::policy(tx, r.policy.ok_or(Invalid)?)?;
                        Ok(tx.stage(Command::PutPolicy(policy))?)
                    })
                    .await
            })
        })
        .await
    }

    async fn list_policies(
        &self,
        request: Request<ListPoliciesRequest>,
    ) -> std::result::Result<Response<ListPoliciesResponse>, Status> {
        route!(
            self,
            request,
            list_policies,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("list_policies", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            let mut policies = s
                .policies()
                .map(|p| view::policy(s, p))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            policies.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            Ok(ListPoliciesResponse {
                position: Some(view::position(s)),
                policies,
            })
        })
        .await
    }

    async fn upsert_monitor(
        &self,
        request: Request<UpsertMonitorRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, upsert_monitor, write);
        let r = request.into_inner();
        self.mutation_rpc("upsert_monitor", move |a| {
            Box::pin(async move {
                let spec = r.spec.as_ref().ok_or(Invalid)?;
                a.validate(spec.execution.as_ref())?;
                let id = monitor(&spec.id)?;
                let mode = r.update_mode();
                let v = a.port.transact(|tx| Ok(decode::upsert(tx, r)?)).await?;
                a.wake_entity(Entity::Monitor(id));
                if mode == UpdateMode::ImmediateCancelInFlight {
                    a.cancel(Entity::Monitor(id), true).await?;
                } else if mode == UpdateMode::KeepInFlightContinue
                    && a.port.state.monitor(id).is_some_and(|m| m.leases() != 0)
                {
                    // An active lease may now count against another group.
                    // Its former group has no completion event to wake it.
                    a.budget_changed();
                }
                Ok(v)
            })
        })
        .await
    }

    async fn delete_monitor(
        &self,
        request: Request<DeleteMonitorRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, delete_monitor, write);
        let r = request.into_inner();
        self.mutation_rpc("delete_monitor", move |a| {
            Box::pin(async move {
                let id = monitor(&r.id)?;
                let v = a
                    .port
                    .command(Command::DeleteMonitor {
                        id,
                        expected: c::Revision(r.expected_revision),
                    })
                    .await?;
                a.cancel(Entity::Monitor(id), true).await?;
                Ok(v)
            })
        })
        .await
    }

    async fn get_monitor(
        &self,
        request: Request<GetMonitorRequest>,
    ) -> std::result::Result<Response<MonitorDetail>, Status> {
        route!(
            self,
            request,
            get_monitor,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_monitor", move |a| {
            let s = &a.port.state;
            consistency(r.consistency)?;
            Ok(view::detail(s, monitor(&r.id)?)?)
        })
        .await
    }

    async fn get_monitors(
        &self,
        request: Request<GetMonitorsRequest>,
    ) -> std::result::Result<Response<GetMonitorsResponse>, Status> {
        route!(
            self,
            request,
            get_monitors,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_monitors", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            check((1..=64).contains(&r.ids.len()))?;
            let mut monitors = Vec::new();
            for id in r.ids {
                let id = monitor(&id)?;
                if r.allow_missing && s.monitor(id).is_none() {
                    continue;
                }
                monitors.push(view::detail(s, id)?);
            }
            Ok(GetMonitorsResponse {
                position: Some(view::position(s)),
                monitors,
            })
        })
        .await
    }

    async fn list_monitors(
        &self,
        request: Request<ListMonitorsRequest>,
    ) -> std::result::Result<Response<ListMonitorsResponse>, Status> {
        route!(
            self,
            request,
            list_monitors,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("list_monitors", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            let n = limit(r.limit, 256)?;
            let after = r.after_id.as_deref().map(monitor).transpose()?;
            let mut rows: Vec<_> = s
                .monitors()
                .filter(|m| {
                    after.is_none_or(|id| m.id > id)
                        && r.kind
                            .as_deref()
                            .is_none_or(|k| s.kind_name(m.kind) == Some(k))
                        && r.condition.is_none_or(|v| v == u32::from(m.condition))
                })
                .collect();
            rows.sort_unstable_by_key(|m| m.id);
            let more = rows.len() > n;
            let monitors = rows
                .into_iter()
                .take(n)
                .map(|m| view::monitor(s, m))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let next_after_id = monitors.last().filter(|_| more).map(|m| m.id.clone());
            Ok(ListMonitorsResponse {
                position: Some(view::position(s)),
                monitors,
                next_after_id,
            })
        })
        .await
    }

    async fn submit_job(
        &self,
        request: Request<SubmitJobRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, submit_job, write);
        let r = request.into_inner();
        let start = std::time::Instant::now();
        let result = async {
            let term = self.cluster.as_ref().and_then(|c| c.term());
            let receipt = self
                .mutate(move |a| {
                    Box::pin(async move {
                        let spec = r.spec.ok_or(Invalid)?;
                        a.validate(spec.execution.as_ref())?;
                        a.port
                            .transact(|tx| {
                                let j = decode::job(tx, spec)?;
                                Ok(tx.stage(Command::SubmitJob(j))?)
                            })
                            .await
                    })
                })
                .await?;
            // A duplicate bypassed client_write. Verify the same leadership
            // covered both the lookup and the quorum confirmation.
            if receipt.duplicate
                && let Some(c) = &self.cluster
            {
                c.read_index().await?;
                if term.is_none() || c.term() != term {
                    return Err(c.redirect());
                }
            }
            Ok(Response::new(receipt))
        }
        .await;
        self.probes
            .rpc("control", "submit_job", start, result.as_ref().err());
        result
    }

    async fn cancel_job(
        &self,
        request: Request<CancelJobRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, cancel_job, write);
        let r = request.into_inner();
        self.mutation_rpc("cancel_job", move |a| {
            Box::pin(async move {
                let id = job(&r.id)?;
                let v = a.port.command(Command::CancelJob(id)).await?;
                a.cancel(Entity::Job(id), false).await?;
                Ok(v)
            })
        })
        .await
    }

    async fn acknowledge_failure(
        &self,
        request: Request<AcknowledgeJobRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, acknowledge_failure, write);
        let r = request.into_inner();
        self.mutation_rpc("acknowledge_failure", move |a| {
            Box::pin(async move {
                a.port
                    .command(Command::AcknowledgeFailure(job(&r.id)?))
                    .await
            })
        })
        .await
    }

    async fn acknowledge_terminal(
        &self,
        request: Request<AcknowledgeJobRequest>,
    ) -> std::result::Result<Response<MutationReceipt>, Status> {
        route!(self, request, acknowledge_terminal, write);
        let r = request.into_inner();
        self.mutation_rpc("acknowledge_terminal", move |a| {
            Box::pin(async move {
                a.port
                    .command(Command::AcknowledgeTerminal(job(&r.id)?))
                    .await
            })
        })
        .await
    }

    async fn reclaim_jobs(
        &self,
        request: Request<ReclaimJobsRequest>,
    ) -> std::result::Result<Response<ReclaimJobsResponse>, Status> {
        route!(self, request, reclaim_jobs, write);
        let r = request.into_inner();
        self.mutation_rpc("reclaim_jobs", move |a| {
            Box::pin(async move {
                let n = limit(r.limit, 1024)?;
                let mut reclaimed = 0;
                let v = a
                    .port
                    .transact(|tx| {
                        let result = tx.stage(Command::ReclaimJobs(n as u16))?;
                        if let StageResult::Reclaimed(m) = result {
                            reclaimed = m as u32;
                        }
                        Ok(result)
                    })
                    .await?;
                Ok(ReclaimJobsResponse {
                    position: v.position,
                    reclaimed,
                })
            })
        })
        .await
    }

    async fn get_job(
        &self,
        request: Request<GetJobRequest>,
    ) -> std::result::Result<Response<JobView>, Status> {
        route!(
            self,
            request,
            get_job,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_job", move |a| {
            let s = &a.port.state;
            consistency(r.consistency)?;
            let j = s.job(job(&r.id)?).ok_or(Missing)?;
            Ok(JobView {
                summary: Some(view::job(s, j)?),
                checkpoint: j.checkpoint.as_ref().map(|cp| cp.data.to_vec()),
            })
        })
        .await
    }

    async fn get_job_input(
        &self,
        request: Request<GetJobRequest>,
    ) -> std::result::Result<Response<JobInputView>, Status> {
        route!(
            self,
            request,
            get_job_input,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_job_input", move |a| {
            let s = &a.port.state;
            consistency(r.consistency)?;
            Ok(view::input(s, s.job(job(&r.id)?).ok_or(Missing)?)?)
        })
        .await
    }

    async fn get_failed_exclusive(
        &self,
        request: Request<GetFailedExclusiveRequest>,
    ) -> std::result::Result<Response<JobInputView>, Status> {
        route!(
            self,
            request,
            get_failed_exclusive,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_failed_exclusive", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            let j = s
                .owner(&r.exclusive_key)
                .and_then(|id| s.job(id))
                .filter(|j| j.held_failure())
                .ok_or(Missing)?;
            Ok(view::input(s, j)?)
        })
        .await
    }

    async fn list_jobs(
        &self,
        request: Request<ListJobsRequest>,
    ) -> std::result::Result<Response<ListJobsResponse>, Status> {
        route!(
            self,
            request,
            list_jobs,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("list_jobs", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            let n = limit(r.limit, 256)?;
            let after = r.after_id.as_deref().map(job).transpose()?;
            check(r.phase.is_none_or(|p| JobPhase::try_from(p).is_ok()))?;
            let mut rows: Vec<_> = s
                .jobs()
                .filter(|j| {
                    after.is_none_or(|id| j.id > id)
                        && r.kind
                            .as_deref()
                            .is_none_or(|k| s.kind_name(j.work.kind) == Some(k))
                        && r.phase.is_none_or(|p| p == view::phase(j.phase()) as i32)
                })
                .collect();
            rows.sort_unstable_by_key(|j| j.id);
            let more = rows.len() > n;
            let jobs = rows
                .into_iter()
                .take(n)
                .map(|j| view::job(s, j))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let next_after_id = jobs.last().filter(|_| more).map(|j| j.id.clone());
            Ok(ListJobsResponse {
                position: Some(view::position(s)),
                jobs,
                next_after_id,
            })
        })
        .await
    }

    async fn get_request(
        &self,
        request: Request<GetRequestInput>,
    ) -> std::result::Result<Response<RequestView>, Status> {
        route!(
            self,
            request,
            get_request,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_request", move |a| {
            let s = &a.port.state;
            consistency(r.consistency)?;
            let id = job(&r.job_id)?;
            let v = s.receipt(id).ok_or(Missing)?;
            if r.fingerprint.is_some_and(|f| f != v.fingerprint) {
                return Err(Error::Core(Conflict));
            }
            Ok(view::request(s, id, v)?)
        })
        .await
    }

    async fn list_requests(
        &self,
        request: Request<ListRequestsInput>,
    ) -> std::result::Result<Response<ListRequestsResponse>, Status> {
        route!(
            self,
            request,
            list_requests,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("list_requests", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            let n = limit(r.limit, 100)?;
            let before = r.before_job_id.as_deref().map(job).transpose()?;
            let mut rows: Vec<_> = s
                .receipts()
                .filter(|(id, v)| {
                    r.before_log_index.is_none_or(|i| {
                        v.accepted_at_index < i
                            || v.accepted_at_index == i && before.is_some_and(|b| *id < b)
                    }) && r.namespace.as_ref().is_none_or(|k| *k == v.key.namespace)
                        && r.subject.as_ref().is_none_or(|k| *k == v.subject)
                })
                .collect();
            rows.sort_unstable_by_key(|(id, v)| std::cmp::Reverse((v.accepted_at_index, *id)));
            let more = rows.len() > n;
            let requests = rows
                .into_iter()
                .take(n)
                .map(|(id, v)| view::request(s, id, v))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let last = requests.last().filter(|_| more);
            Ok(ListRequestsResponse {
                position: Some(view::position(s)),
                next_before_log_index: last.and_then(|v| v.accepted_at.map(|p| p.log_index)),
                next_before_job_id: last.map(|r| r.job_id.clone()),
                requests,
            })
        })
        .await
    }

    async fn get_quota_usage(
        &self,
        request: Request<GetQuotaUsageRequest>,
    ) -> std::result::Result<Response<GetQuotaUsageResponse>, Status> {
        route!(
            self,
            request,
            get_quota_usage,
            request.get_ref().consistency() == Consistency::Eventual
        );
        let r = request.into_inner();
        self.control_rpc("get_quota_usage", move |a| {
            let s = &a.port.state;

            consistency(r.consistency)?;
            check((1..=64).contains(&r.pools.len()))?;
            let pools = r
                .pools
                .into_iter()
                .map(|pool| {
                    let q = s.quota(&pool);
                    QuotaPoolUsage {
                        pool,
                        window: q.map_or(0, |q| q.window),
                        lanes: q
                            .into_iter()
                            .flat_map(|q| q.lanes.iter().map(|(k, n)| (k.clone(), *n)))
                            .collect(),
                    }
                })
                .collect();
            Ok(GetQuotaUsageResponse {
                position: Some(view::position(s)),
                pools,
            })
        })
        .await
    }

    async fn get_admission_budgets(
        &self,
        request: Request<GetAdmissionBudgetsRequest>,
    ) -> std::result::Result<Response<GetAdmissionBudgetsResponse>, Status> {
        route!(self, request, get_admission_budgets, false);
        self.control_rpc("get_admission_budgets", move |a| {
            let s = &a.port.state;

            let counters = s.metrics().load();
            let mut budgets = Vec::new();
            let mut unfilled = 0;
            for ((g, n), name) in s
                .budget()
                .groups
                .iter()
                .zip(counters.budget_occupancy)
                .zip(&a.budget_names)
            {
                unfilled += g.reserved_slots.saturating_sub(n);
                budgets.push(AdmissionBudgetView {
                    name: name.clone(),
                    kinds: g
                        .kinds
                        .iter()
                        .filter_map(|k| s.kind_name(*k).map(String::from))
                        .collect(),
                    classes: g
                        .classes
                        .iter()
                        .flatten()
                        .filter_map(|c| s.class_name(*c).map(String::from))
                        .collect(),
                    max_unfinished: g.max_unfinished as u64,
                    reserved_slots: g.reserved_slots as u64,
                    unfinished: n as u64,
                });
            }
            Ok(GetAdmissionBudgetsResponse {
                position: Some(view::position(s)),
                job_capacity: s.budget().capacity as u64,
                job_retained: s.jobs().len() as u64,
                unfinished: Some(counters.unfinished as u64),
                reserved_unfilled: unfilled as u64,
                budgets,
            })
        })
        .await
    }

    async fn set_dispatch(
        &self,
        request: Request<SetDispatchRequest>,
    ) -> std::result::Result<Response<SetDispatchResponse>, Status> {
        route!(self, request, set_dispatch, write);
        let r = request.into_inner();
        self.control_rpc("set_dispatch", move |a| {
            let s = &a.port.state;

            a.dispatch = r.enabled;
            Ok(SetDispatchResponse {
                position: Some(view::position(s)),
                dispatch_enabled: a.dispatch,
            })
        })
        .await
    }

    async fn trigger_snapshot(
        &self,
        r: Request<TriggerSnapshotRequest>,
    ) -> std::result::Result<Response<TriggerSnapshotResponse>, Status> {
        route!(self, r, trigger_snapshot, write);
        let start = std::time::Instant::now();
        let result = async {
            Ok(Response::new(TriggerSnapshotResponse {
                snapshot_position: Some(self.snapshot().await?),
            }))
        }
        .await;
        self.probes
            .rpc("control", "trigger_snapshot", start, result.as_ref().err());
        result
    }
}
