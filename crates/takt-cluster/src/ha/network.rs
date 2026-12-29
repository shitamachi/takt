use super::*;
use openraft::{
    BasicNode, RaftNetworkFactory, RaftNetworkV2,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendError,
        TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Serialize, de::DeserializeOwned};
use takt_proto::v1::{
    RaftEnvelope as Frame, raft_internal_service_client::RaftInternalServiceClient as Client,
    raft_internal_service_server::RaftInternalService,
};
use takt_storage::raft::{Id, Image, ImageMeta, Meta, Vote};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::{Request, Response, Status, transport::Channel};

type WireResult = Result<Option<Id>, StreamAppendError<Types>>;
type Reply = Result<Response<Frame>, Status>;
type Rpc<T> = Result<T, RPCError<Types>>;
pub const MAX: usize = 36 << 20;
fn unreachable() -> Unreachable<Types> {
    Unreachable::from_string("peer unavailable")
}
pub(super) fn encode<T: Serialize>(cid: &str, shard: u32, v: &T) -> Result<Frame, Status> {
    Ok(Frame {
        cluster_id: cid.into(),
        shard_id: shard,
        message: postcard::to_stdvec(v).map_err(|_| Status::internal("encoding"))?,
        ..Default::default()
    })
}
fn decode<T: DeserializeOwned>(cid: &str, shard: u32, f: &Frame) -> Result<T, Status> {
    if f.shard_id != shard || f.cluster_id != cid {
        return Err(Status::permission_denied("wrong group"));
    }
    let (v, tail) = postcard::take_from_bytes(&f.message)
        .map_err(|_| Status::invalid_argument("invalid frame"))?;
    if !tail.is_empty() {
        return Err(Status::invalid_argument("trailing bytes"));
    }
    Ok(v)
}

pub struct Network {
    pub shard: u32,
    pub listen: SocketAddr,
    pub tls: Option<ClientTlsConfig>,
    pub channels: BTreeMap<u64, Channel>,
    pub cid: String,
}
pub struct Peer {
    shard: u32,
    channel: Option<Channel>,
    cid: String,
}
impl RaftNetworkFactory<Types> for Network {
    type Network = Peer;
    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Peer {
        Peer {
            shard: self.shard,
            channel: self
                .channels
                .get(&target)
                .cloned()
                .or_else(|| raft_endpoint(self.listen, &node.addr, self.tls.clone()).ok()),
            cid: self.cid.clone(),
        }
    }
}
impl Peer {
    fn client(&self) -> Result<Client<Channel>, Unreachable<Types>> {
        Ok(Client::new(self.channel.clone().ok_or_else(unreachable)?)
            .max_encoding_message_size(MAX)
            .max_decoding_message_size(MAX))
    }
}
macro_rules! send {
    ($peer:ident,$method:ident,$msg:ident,$opt:ident) => {{
        let mut req =
            Request::new(encode(&$peer.cid, $peer.shard, &$msg).map_err(|_| unreachable())?);
        req.set_timeout($opt.hard_ttl());
        let f = tokio::time::timeout($opt.hard_ttl(), $peer.client()?.$method(req))
            .await
            .map_err(|_| unreachable())?
            .map_err(|_| unreachable())?
            .into_inner();
        decode(&$peer.cid, $peer.shard, &f).map_err(|_| unreachable())?
    }};
}
impl RaftNetworkV2<Types> for Peer {
    type SnapshotData = Image;
    async fn append_entries(
        &mut self,
        r: AppendEntriesRequest<Types>,
        o: RPCOption,
    ) -> Rpc<AppendResult<Types>> {
        let wire: WireResult = send!(self, append_entries, r, o);
        Ok(wire.map_err(Into::into))
    }
    async fn vote(&mut self, r: VoteRequest<Types>, o: RPCOption) -> Rpc<VoteResponse<Types>> {
        Ok(send!(self, vote, r, o))
    }
    async fn pre_vote(&mut self, r: VoteRequest<Types>, o: RPCOption) -> Rpc<VoteResponse<Types>> {
        Ok(send!(self, pre_vote, r, o))
    }
    async fn transfer_leader(
        &mut self,
        r: TransferLeaderRequest<Types>,
        o: RPCOption,
    ) -> Rpc<TransferLeaderResponse<Types>> {
        Ok(send!(self, transfer_leader, r, o))
    }
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        s: openraft::alias::SnapshotOf<Types, Image>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let shard = self.shard;
        let mut client = self.client()?;
        let (tx, rx) = tokio::sync::mpsc::channel(3);
        let head = encode(&self.cid, shard, &(vote, s.meta, s.snapshot.meta))
            .map_err(|_| unreachable())?;
        let cid = self.cid.clone();
        let mut file = tokio::fs::File::from_std(s.snapshot.file);
        tokio::spawn(async move {
            if tx.send(head).await.is_err() {
                return;
            }
            let mut offset = 0;
            loop {
                let mut chunk = vec![0; 256 << 10];
                let Ok(n) = file.read(&mut chunk).await else {
                    break;
                };
                if n == 0 {
                    break;
                }
                chunk.truncate(n);
                if tx
                    .send(Frame {
                        cluster_id: cid.clone(),
                        shard_id: shard,
                        chunk,
                        offset,
                        ..Default::default()
                    })
                    .await
                    .is_err()
                {
                    break;
                }
                offset += n as u64;
            }
        });
        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        tokio::select! {
            e=cancel=>Err(e.into()),
            r=tokio::time::timeout(option.hard_ttl(),client.install_snapshot(stream))=>{
                let frame=r.map_err(|_|unreachable())?.map_err(|_|unreachable())?.into_inner();
                Ok(decode(&self.cid,shard,&frame).map_err(|_|unreachable())?)
            }
        }
    }
}
#[derive(Clone)]
pub struct Internal {
    pub(super) groups: Arc<Fleet>,
    pub root: PathBuf,
    pub(super) replicas: Arc<BTreeMap<u32, Replica>>,
    pub(super) dir: Arc<Directory>,
    pub governor: takt_governor::Governor,
    pub cid: String,
}
pub struct Replica {
    pub raft: Raft,
    pub installs: Arc<AtomicU64>,
}
fn failed<T>(_: T) -> Status {
    Status::unavailable("replica unavailable")
}
#[tonic::async_trait]
impl RaftInternalService for Internal {
    async fn observe(&self, r: Request<Frame>) -> Reply {
        let query = decode(&self.cid, 0, r.get_ref())?;
        let data = crate::admin::observe(self.groups.values(), &self.governor, query)
            .await
            .map_err(failed)?;
        Ok(Response::new(encode(&self.cid, 0, &data)?))
    }
    async fn health(&self, r: Request<Frame>) -> Reply {
        let _: () = decode(&self.cid, 0, r.get_ref())?;
        Ok(Response::new(encode(&self.cid, 0, &self.dir.id)?))
    }
    async fn reserve(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        let req: pools::Reserve = decode(&self.cid, shard, r.get_ref())?;
        self.dir.reserve(&self.governor, shard, req).await?;
        Ok(Response::new(encode(&self.cid, shard, &())?))
    }
    async fn close_lease(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        let (id, token): (_, takt_core::FencingToken) = decode(&self.cid, shard, r.get_ref())?;
        if shard == 0 || shard > self.dir.total || token.shard.0 != shard || self.dir.total == 1 {
            return Err(crate::cross_shard());
        }
        self.governor.close(takt_governor::LeaseKey { id, token });
        Ok(Response::new(encode(&self.cid, shard, &())?))
    }
    async fn reconfigure(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        if self.dir.total == 1 {
            return Err(crate::cross_shard());
        }
        let edit = decode(&self.cid, shard, r.get_ref())?;
        let group = self.replicas.get(&shard).ok_or_else(crate::cross_shard)?;
        directory::edit(&group.raft, edit).await?;
        Ok(Response::new(encode(&self.cid, shard, &())?))
    }
    async fn vote(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        let group = self.replicas.get(&shard).ok_or_else(crate::cross_shard)?;
        let v = group
            .raft
            .vote(decode(&self.cid, shard, r.get_ref())?)
            .await
            .map_err(failed)?;
        Ok(Response::new(encode(&self.cid, shard, &v)?))
    }
    async fn pre_vote(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        let group = self.replicas.get(&shard).ok_or_else(crate::cross_shard)?;
        let v = group
            .raft
            .pre_vote(decode(&self.cid, shard, r.get_ref())?)
            .await
            .map_err(failed)?;
        Ok(Response::new(encode(&self.cid, shard, &v)?))
    }
    async fn append_entries(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        let group = self.replicas.get(&shard).ok_or_else(crate::cross_shard)?;
        let v: WireResult = group
            .raft
            .append_entries(decode(&self.cid, shard, r.get_ref())?)
            .await
            .map_err(failed)?
            .map_err(Into::into);
        Ok(Response::new(encode(&self.cid, shard, &v)?))
    }
    async fn transfer_leader(&self, r: Request<Frame>) -> Reply {
        let shard = r.get_ref().shard_id;
        let group = self.replicas.get(&shard).ok_or_else(crate::cross_shard)?;
        let v = group
            .raft
            .handle_transfer_leader(decode(&self.cid, shard, r.get_ref())?)
            .await
            .map_err(failed)?;
        Ok(Response::new(encode(&self.cid, shard, &v)?))
    }
    async fn install_snapshot(&self, r: Request<tonic::Streaming<Frame>>) -> Reply {
        let mut stream = r.into_inner();
        let invalid = || Status::invalid_argument("invalid snapshot stream");
        let first = stream.message().await?.ok_or_else(invalid)?;
        let shard = first.shard_id;
        let group = self.replicas.get(&shard).ok_or_else(crate::cross_shard)?;
        let (vote, meta, image): (Vote, Meta, ImageMeta) = decode(&self.cid, shard, &first)?;
        let checks = image.checks;
        if !first.chunk.is_empty() || first.offset != 0 || checks.0 == 0 {
            return Err(invalid());
        }
        let root = self.root.clone();
        let (tmp, writer) = tokio::task::spawn_blocking(move || {
            let tmp = Image::stage(&root, takt_core::ShardId(shard))?;
            let writer = tmp.reopen()?;
            Ok::<_, std::io::Error>((tmp, writer))
        })
        .await
        .map_err(failed)?
        .map_err(failed)?;
        let mut file = tokio::fs::File::from_std(writer);
        let mut at = 0u64;
        let mut hash = sha2::Sha256::new();
        while let Some(f) = stream.message().await? {
            if f.shard_id != shard
                || f.cluster_id != self.cid
                || f.offset != at
                || f.chunk.is_empty()
                || f.chunk.len() > 256 << 10
                || !f.message.is_empty()
            {
                return Err(invalid());
            }
            at = at.checked_add(f.chunk.len() as u64).ok_or_else(invalid)?;
            if at > checks.0 {
                return Err(invalid());
            }
            hash.update(&f.chunk);
            file.write_all(&f.chunk).await.map_err(failed)?;
        }
        if at != checks.0 || hash.finalize().as_slice() != checks.1 {
            return Err(invalid());
        }
        file.flush().await.map_err(failed)?;
        drop(file);
        let snapshot = Image::received(tmp, image);
        let resp = group
            .raft
            .install_full_snapshot(vote, openraft::Snapshot { meta, snapshot })
            .await
            .map_err(failed)?;
        group.installs.fetch_add(1, Ordering::Release);
        Ok(Response::new(encode(&self.cid, shard, &resp)?))
    }
}

impl Cluster {
    pub(crate) fn node_id(&self) -> u64 {
        self.id
    }
    pub(crate) async fn observations(
        &self,
        node: &NodeInfo,
        q: crate::admin::QueryKind,
    ) -> Result<crate::admin::Observation, Status> {
        let t = self.topology();
        let frame = self
            .dir
            .peer(node)?
            .observe(encode(&t.cluster_id, 0, &q)?)
            .await?
            .into_inner();
        decode(&t.cluster_id, 0, &frame)
    }
    pub(crate) async fn drain_member(&self, groups: &Fleet, id: u64) -> Result<(), Status> {
        self.dir
            .change(groups, directory::Admin::Drain(id))
            .await
            .map(|_| ())
    }
}
