use super::*;
use crate::rpc::Credentials;
use prost::Message;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

impl Cluster {
    pub(crate) fn total(&self) -> u32 {
        self.dir.total
    }

    pub(crate) fn topology(&self) -> Arc<ClusterTopology> {
        if self.total() > 1 {
            self.dir.top.load_full()
        } else {
            self.routes.load_full()
        }
    }

    pub(crate) fn leader(&self) -> (u64, String, u64) {
        let t = self.routes.load();
        let id = t.shards.first().map_or(0, |s| s.leader_node_id);
        let t = self.topology();
        let addr = t
            .nodes
            .iter()
            .find(|n| n.node_id == id)
            .map(|n| n.client_addr.clone())
            .unwrap_or_default();
        (id, addr, t.epoch)
    }

    pub(crate) fn redirect(&self) -> Status {
        self.redirect_to(self.shard, self.leader().0, &self.topology())
    }

    pub(super) fn redirect_to(
        &self,
        shard_id: u32,
        leader_node_id: u64,
        top: &ClusterTopology,
    ) -> Status {
        let leader_addr = top
            .nodes
            .iter()
            .find(|n| n.node_id == leader_node_id)
            .map(|n| n.client_addr.clone())
            .unwrap_or_default();
        let topology_epoch = top.epoch;
        let mut status = Status::failed_precondition("not leader");
        let redirect = LeaderRedirect {
            shard_id,
            leader_node_id,
            leader_addr,
            topology_epoch,
        };
        status.metadata_mut().insert_bin(
            "takt-redirect-bin",
            tonic::metadata::MetadataValue::from_bytes(&redirect.encode_to_vec()),
        );
        status
    }

    pub(crate) fn forward<T>(
        &self,
        request: &mut Request<T>,
    ) -> Result<control_service_client::ControlServiceClient<Channel>, Status> {
        let (leader, _, _) = self.leader();
        if !self.forwarding
            || leader == self.id
            || request.metadata().contains_key("x-takt-forward-hop")
        {
            return Err(self.redirect());
        }
        if !request.metadata().contains_key("grpc-timeout") {
            request.set_timeout(FORWARD_TIMEOUT);
        }
        request.metadata_mut().insert(
            "x-takt-forward-hop",
            tonic::metadata::MetadataValue::from_static("1"),
        );
        let channel = self
            .clients
            .get(&leader)
            .cloned()
            .or_else(|| {
                let (_, addr, _) = self.leader();
                endpoint(&addr, self.dir.public_tls.clone()).ok()
            })
            .ok_or_else(|| self.redirect())?;
        Ok(control_service_client::ControlServiceClient::new(channel)
            .max_encoding_message_size(takt_proto::INPUT)
            .max_decoding_message_size(takt_proto::OUTPUT))
    }

    pub(crate) async fn read_index(&self) -> Result<(), Status> {
        #[cfg(test)]
        self.read_indexes.fetch_add(1, Ordering::Relaxed);
        tokio::time::timeout(
            Duration::from_secs(1),
            self.raft
                .ensure_linearizable(openraft::ReadPolicy::ReadIndex),
        )
        .await
        .map_err(|_| Status::unavailable("no quorum"))?
        .map_err(|_| self.redirect())?;
        Ok(())
    }

    pub(super) async fn transfer(&self, id: u64) -> Result<(), Status> {
        if !self.serving() {
            return Err(self.redirect());
        }
        if self.id == id
            || !self
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .voter_ids()
                .any(|v| v == id)
        {
            return Err(Status::invalid_argument("invalid target"));
        }
        self.raft
            .trigger()
            .transfer_leader(id)
            .await
            .map_err(|_| Status::unavailable("transfer failed"))?;
        let mut changes = self.changes.subscribe();
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.leader().0 != id {
                changes
                    .changed()
                    .await
                    .map_err(|_| Status::unavailable("offline"))?;
            }
            Ok(())
        })
        .await
        .map_err(|_| Status::deadline_exceeded("transfer pending"))?
    }
}

impl Engine {
    pub async fn transfer_before_drain(&self) {
        if let Some(groups) = &self.fleet {
            futures_util::future::join_all(groups.values().map(Self::transfer_one)).await;
        } else {
            self.transfer_one().await
        }
    }

    async fn transfer_one(&self) {
        if let Some(c) = &self.cluster
            && c.serving()
        {
            let target = {
                let metrics = c.raft.metrics();
                let m = metrics.borrow_watched();
                m.replication.as_ref().and_then(|r| {
                    r.iter()
                        .filter(|(id, _)| {
                            **id != c.id
                                && m.membership_config.voter_ids().any(|v| v == **id)
                                && !c
                                    .dir
                                    .top
                                    .load()
                                    .nodes
                                    .iter()
                                    .any(|n| n.node_id == **id && (n.draining || n.unavailable))
                        })
                        .max_by_key(|(id, v)| (*v, std::cmp::Reverse(**id)))
                        .map(|(id, _)| *id)
                })
            };
            if let Some(id) = target {
                let _ = c.transfer(id).await;
            }
        }
    }

    pub(crate) fn topology_routes(
        &self,
        routes: tonic::service::Routes,
        keys: crate::Auth,
    ) -> tonic::service::Routes {
        use axum::{
            extract::Request as HttpRequest,
            middleware::{self, Next},
        };
        let Some(c) = self.cluster.clone() else {
            return routes;
        };
        let svc = Discovery {
            fleet: self.fleet.clone(),
            cluster: c.clone(),
            control: Credentials::new(keys.control),
            worker: Credentials::new(keys.worker),
        };
        let mut routes = routes.add_service(cluster_service_server::ClusterServiceServer::new(svc));
        let layer = middleware::from_fn(move |req: HttpRequest, next: Next| {
            let cluster = c.clone();
            async move {
                let mut response = next.run(req).await;
                response
                    .headers_mut()
                    .insert("x-takt-topology-epoch", cluster.topology().epoch.into());
                response
            }
        });
        *routes.axum_router_mut() = std::mem::take(routes.axum_router_mut()).layer(layer);
        routes
    }
}

#[derive(Clone)]
struct Discovery {
    fleet: Option<Arc<Fleet>>,
    cluster: Arc<Cluster>,
    control: Credentials,
    worker: Credentials,
}

impl Discovery {
    fn check<T>(&self, r: &Request<T>, admin: bool) -> Result<(), Status> {
        if self.control.accepts(r) || (!admin && self.worker.accepts(r)) {
            Ok(())
        } else {
            Err(Status::unauthenticated("invalid credentials"))
        }
    }
}

type Rpc<T> = Result<Response<T>, Status>;
#[tonic::async_trait]
impl cluster_service_server::ClusterService for Discovery {
    async fn get_topology(&self, r: Request<Empty>) -> Rpc<ClusterTopology> {
        self.check(&r, false)?;
        Ok(Response::new((*self.cluster.topology()).clone()))
    }
    type WatchTopologyStream = ReceiverStream<Result<ClusterTopology, Status>>;
    async fn watch_topology(
        &self,
        r: Request<WatchTopologyRequest>,
    ) -> Rpc<Self::WatchTopologyStream> {
        self.check(&r, false)?;
        let c = self.cluster.clone();
        let mut changes = if c.total() > 1 {
            c.dir.changes.subscribe()
        } else {
            c.changes.subscribe()
        };
        let (tx, rx) = mpsc::channel(4);
        let mut last = r.into_inner().since_epoch;
        let draining = self.cluster.scope.draining.clone();
        let watch = async move {
            loop {
                let epoch = *changes.borrow_and_update();
                if epoch > last {
                    let top = c.topology();
                    last = top.epoch;
                    if tx.send(Ok((*top).clone())).await.is_err() {
                        break;
                    }
                }
                tokio::select! {
                    _ = tx.closed() => break,
                    result = changes.changed() => if result.is_err() { break; },
                }
            }
        };
        self.cluster.scope.background(async move {
            // This also interrupts a send blocked by a slow subscriber.
            draining.run_until_cancelled(watch).await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn transfer_leadership(&self, r: Request<TransferLeadershipRequest>) -> Rpc<Empty> {
        self.check(&r, true)?;
        let r = r.into_inner();
        if let Some(groups) = &self.fleet {
            let c = groups
                .get(&r.shard_id)
                .and_then(|e| e.cluster.as_ref())
                .ok_or_else(crate::cross_shard)?;
            c.transfer(r.target_node_id).await?;
        } else {
            crate::selector(r.shard_id)?;
            self.cluster.transfer(r.target_node_id).await?;
        }
        Ok(Response::new(Empty {}))
    }

    async fn add_node(&self, r: Request<AddNodeRequest>) -> Rpc<ClusterTopology> {
        self.check(&r, true)?;
        let groups = self
            .fleet
            .as_ref()
            .ok_or_else(|| Status::unimplemented("static membership"))?;
        self.cluster
            .dir
            .change(groups, directory::Admin::Add(r.into_inner()))
            .await
            .map(Response::new)
    }

    async fn remove_node(&self, r: Request<RemoveNodeRequest>) -> Rpc<ClusterTopology> {
        self.check(&r, true)?;
        let groups = self
            .fleet
            .as_ref()
            .ok_or_else(|| Status::unimplemented("static membership"))?;
        self.cluster
            .dir
            .change(groups, directory::Admin::Remove(r.into_inner().node_id))
            .await
            .map(Response::new)
    }

    async fn drain_node(&self, r: Request<DrainNodeRequest>) -> Rpc<ClusterTopology> {
        self.check(&r, true)?;
        let groups = self
            .fleet
            .as_ref()
            .ok_or_else(|| Status::unimplemented("static membership"))?;
        self.cluster
            .dir
            .change(groups, directory::Admin::Drain(r.into_inner().node_id))
            .await
            .map(Response::new)
    }
}
