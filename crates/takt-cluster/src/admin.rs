//! Local applied reads and explicitly addressed operator commands.
//! Never serialize a domain object. All response fields are projections.
mod observe;
mod pages;
use crate::{Engine, Error};
use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::{StatusCode as Code, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
pub(crate) use observe::{Observation, QueryKind, Worker, observe};
use pages::List;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};
use subtle::ConstantTimeEq;
use takt_core::{self as c, CoreError};
type Reply = Result<Json<Value>, Failure>;
#[derive(Clone)]
struct Admin {
    engine: Engine,
    key: Option<Arc<str>>,
}

#[derive(Debug)]
enum Failure {
    Disabled,
    Unauthorized,
    Missing,
    Invalid,
    Leader(u32, u64, String, u64),
    Busy,
    Offline,
    WrongNode,
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        match e {
            Error::Core(CoreError::Missing) => Self::Missing,
            Error::Core(CoreError::Invalid) => Self::Invalid,
            Error::Closed | Error::Storage(_) => Self::Offline,
            _ => Self::Busy,
        }
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let (status, error) = match self {
            Self::Disabled => (
                Code::FORBIDDEN,
                "Operator controls are disabled on this node",
            ),
            Self::Unauthorized => (Code::UNAUTHORIZED, "Invalid credentials"),
            Self::Invalid => (Code::BAD_REQUEST, "Invalid request"),
            Self::Missing => (Code::NOT_FOUND, "Unknown shard or record"),
            Self::Busy => (Code::CONFLICT, "Conflict or operation in progress"),
            Self::Offline => (Code::SERVICE_UNAVAILABLE, "Replica unavailable"),
            Self::WrongNode => (Code::CONFLICT, "Connect to the requested node"),
            Self::Leader(id, node, addr, epoch) => {
                return (
                    Code::CONFLICT,
                    Json(json!({
                        "error": "not_leader",
                        "shard_id": id,
                        "leader_node_id": node,
                        "leader_addr": addr,
                        "epoch": epoch
                    })),
                )
                    .into_response();
            }
        };
        (status, Json(json!({"error":error}))).into_response()
    }
}

async fn authorize(State(a): State<Admin>, req: Request, next: Next) -> Result<Response, Failure> {
    let key = a.key.ok_or(Failure::Disabled)?;
    let mut values = req.headers().get_all(header::AUTHORIZATION).iter();
    if !values
        .next()
        .is_some_and(|v| bool::from(v.as_bytes().ct_eq(key.as_bytes())))
        || values.next().is_some()
    {
        return Err(Failure::Unauthorized);
    }
    Ok(next.run(req).await)
}

impl Engine {
    pub fn admin(&self, control: Option<String>) -> Router {
        let a = Admin {
            engine: self.clone(),
            key: control
                .filter(|v| !v.trim().is_empty())
                .map(|v| Arc::from(format!("Bearer {v}"))),
        };
        let writes = Router::new()
            .route("/shards/{id}/dispatch", post(dispatch))
            .route("/shards/{id}/snapshot", post(snapshot))
            .route("/shards/{id}/jobs/{key}/cancel", post(cancel))
            .route(
                "/shards/{id}/monitors/{key}/pause",
                post(toggle).layer(axum::Extension(false)),
            )
            .route(
                "/shards/{id}/monitors/{key}/resume",
                post(toggle).layer(axum::Extension(true)),
            )
            .route("/nodes/{id}/drain", post(drain))
            .route_layer(middleware::from_fn_with_state(a.clone(), authorize));
        let api = Router::new()
            .merge(writes)
            .route("/cluster", get(observe::cluster))
            .route("/governor/pools", get(observe::pools))
            .route("/workers", get(observe::workers))
            .route("/shards/{id}/summary", get(pages::stats))
            .route(
                "/shards/{id}/monitors",
                get(pages::list).layer(axum::Extension(List::Monitors)),
            )
            .route(
                "/shards/{id}/jobs",
                get(pages::list).layer(axum::Extension(List::Jobs)),
            )
            .route(
                "/shards/{id}/requests",
                get(pages::list).layer(axum::Extension(List::Requests)),
            )
            .route("/shards/{id}/requests/{key}", get(pages::request))
            .layer(axum::extract::DefaultBodyLimit::max(1024))
            .with_state(a);
        Router::new().nest("/api/v1", api)
    }
}

impl Admin {
    fn node(&self) -> u64 {
        self.engine.cluster.as_ref().map_or(1, |c| c.node_id())
    }

    fn group(&self, id: u32) -> Result<&Engine, Failure> {
        match &self.engine.fleet {
            Some(f) => f.get(&id),
            None => (id == 1).then_some(&self.engine),
        }
        .ok_or(Failure::Missing)
    }

    fn leader(&self, id: u32) -> Result<&Engine, Failure> {
        let e = self.group(id)?;
        if let Some(c) = &e.cluster
            && !c.serving()
        {
            let (node, addr, epoch) = c.leader();
            return Err(Failure::Leader(id, node, addr, epoch));
        }
        Ok(e)
    }

    async fn mutate(
        &self,
        id: u32,
        f: impl for<'a> FnOnce(
            &'a mut crate::runtime::Actor,
        ) -> futures_util::future::BoxFuture<'a, crate::Result<Value>>
        + Send
        + 'static,
    ) -> Reply {
        if id == 0 {
            return Err(Failure::Invalid);
        }
        let e = self.leader(id)?;
        Ok(Json(
            e.mutate(move |a| {
                Box::pin(async move {
                    if a.quiescing || a.port.raft.as_ref().is_some_and(|r| !r.shared.serving()) {
                        return Err(CoreError::NotReady.into());
                    }
                    f(a).await
                })
            })
            .await?,
        ))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Dispatch {
    enabled: bool,
}

async fn dispatch(
    State(a): State<Admin>,
    Path(id): Path<u32>,
    body: Result<Json<Dispatch>, axum::extract::rejection::JsonRejection>,
) -> Reply {
    let Json(d) = body.map_err(|_| Failure::Invalid)?;
    a.mutate(id, move |actor| {
        Box::pin(async move {
            actor.dispatch = d.enabled;
            Ok(json!({"enabled":d.enabled}))
        })
    })
    .await
}

async fn cancel(State(a): State<Admin>, Path((id, key)): Path<(u32, String)>) -> Reply {
    a.mutate(id, move |actor| {
        Box::pin(async move {
            let job = c::JobId(takt_proto::decode::uuid(&key)?);
            actor.port.command(c::Command::CancelJob(job)).await?;
            actor.cancel(c::Entity::Job(job), false).await?;
            Ok(json!({"accepted":true}))
        })
    })
    .await
}

async fn toggle(
    State(a): State<Admin>,
    Path((id, key)): Path<(u32, String)>,
    axum::Extension(enabled): axum::Extension<bool>,
) -> Reply {
    a.mutate(id, move |actor| {
        Box::pin(async move {
            let id = c::MonitorId(takt_proto::decode::uuid(&key)?);
            let s = &actor.port.state;
            let m = s.monitor(id).ok_or(CoreError::Missing)?;
            let expected = m.revision;
            if m.status == c::MonitorStatus::Deleted {
                return Err(CoreError::Missing.into());
            }
            if (m.status == c::MonitorStatus::Enabled) == enabled {
                return Ok(json!({"revision":expected.0}));
            }
            let def = s.definition(id);
            let key = def.map(|d| d.shard_key.clone()).unwrap_or_default();
            let spec = c::MonitorSpec {
                id,
                enabled,
                cadence: m.cadence,
                initial_due: def.map_or_else(crate::runtime::now, |d| d.initial_due),
                reset_first_window: None,
                work: c::Work {
                    kind: m.kind,
                    class: m.initial_class,
                    exec_spec: m.exec_spec,
                    payload_version: m.payload_version,
                    payload: m.payload.clone(),
                },
            };
            let r = actor
                .port
                .transact(|tx| Ok(tx.define(spec, expected, c::UpdateMode::ApplyWhenIdle, key)?))
                .await?;
            Ok(json!({"revision":r.revision}))
        })
    })
    .await
}

async fn snapshot(State(a): State<Admin>, Path(id): Path<u32>) -> Result<Code, Failure> {
    let e = a.leader(id)?.background_handle();
    if e.probes.pending().swap(true, Ordering::AcqRel) {
        return Err(Failure::Busy);
    }
    a.engine.scope.background(async move {
        if e.snapshot().await.is_err() {
            e.probes.snapshot_error();
        }
        e.probes.pending().store(false, Ordering::Release);
    });
    Ok(Code::ACCEPTED)
}

async fn drain(State(a): State<Admin>, Path(id): Path<u64>) -> Result<Code, Failure> {
    if let Some(groups) = &a.engine.fleet {
        let meta = a.leader(0)?;
        meta.cluster
            .as_ref()
            .ok_or(Failure::Offline)?
            .drain_member(groups, id)
            .await
            .map_err(|_| Failure::Busy)?;
        return Ok(Code::NO_CONTENT);
    }
    if id != a.node() {
        return Err(Failure::WrongNode);
    }
    a.engine
        .call(|actor| {
            actor.quiescing = true;
            Ok(())
        })
        .await?;
    Ok(Code::NO_CONTENT)
}

#[cfg(test)]
mod tests;
