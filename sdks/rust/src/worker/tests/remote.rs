//! Drive real HTTP/2 streams while controlling each response independently.
use super::*;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Streaming, transport::Server};
use wire::{
    governor_service_server::{GovernorService, GovernorServiceServer},
    worker_service_server::{WorkerService, WorkerServiceServer},
};

mod leases;

const LIMIT: Duration = Duration::from_secs(4);
type Rpc<T> = std::result::Result<Response<T>, Status>;

struct Peer {
    register: wire::WorkerRegister,
    input: Streaming<wire::WorkerFrame>,
    output: mpsc::Sender<std::result::Result<wire::EngineFrame, Status>>,
}

impl Peer {
    async fn send(&self, msg: wire::EngineFrame) {
        self.output.send(Ok(msg)).await.unwrap();
    }

    async fn register(&self, heartbeat_interval_ms: u64) {
        self.send(frame(E::Registered(wire::EngineRegistered {
            shard_id: self.register.shard_id,
            heartbeat_interval_ms,
            ..Default::default()
        })))
        .await;
    }

    async fn finish(
        mut self,
        stop: &CancellationToken,
        worker: tokio::task::JoinHandle<Result<()>>,
        mut expect_completion: bool,
    ) {
        stop.cancel();
        let mut expect_drain = true;
        while expect_drain || expect_completion {
            let event = self.input.message().await.unwrap().unwrap();
            match event.payload.unwrap() {
                W::Heartbeat(_) => self.send(heartbeat()).await,
                W::Complete(done) => {
                    assert!(expect_completion);
                    assert_eq!(done.lease_id, 1);
                    assert_eq!(done.credit_replenish, 1);
                    assert!(matches!(done.outcome.unwrap().kind, Some(K::Completed(_))));
                    expect_completion = false;
                    self.send(ack(done.lease_id)).await;
                }
                W::Drain(_) => {
                    assert!(expect_drain);
                    expect_drain = false;
                }
                _ => unreachable!(),
            }
        }
        drop(self.output);
        worker.await.unwrap().unwrap();
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Call {
    Acquire(wire::AcquireWaitMode),
    Release,
    Report,
}

struct Stub {
    peers: mpsc::Sender<Peer>,
    calls: mpsc::UnboundedSender<Call>,
}

#[tonic::async_trait]
impl WorkerService for Stub {
    type SessionStream = ReceiverStream<std::result::Result<wire::EngineFrame, Status>>;
    async fn session(
        &self,
        request: Request<Streaming<wire::WorkerFrame>>,
    ) -> Rpc<Self::SessionStream> {
        let mut input = request.into_inner();
        let Some(W::Register(register)) = input.message().await?.and_then(|m| m.payload) else {
            return Err(Status::invalid_argument("expected registration"));
        };
        let (output, rx) = mpsc::channel(8);
        self.peers
            .send(Peer {
                register,
                input,
                output,
            })
            .await
            .map_err(|_| Status::cancelled("test finished"))?;
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl GovernorService for Stub {
    async fn acquire_batch(
        &self,
        req: Request<wire::AcquireBatchRequest>,
    ) -> Rpc<wire::AcquireBatchResponse> {
        self.calls
            .send(Call::Acquire(req.into_inner().wait_mode()))
            .unwrap();
        std::future::pending().await
    }
    async fn release_resource(&self, _: Request<wire::ReleaseResourceRequest>) -> Rpc<wire::Empty> {
        self.calls.send(Call::Release).unwrap();
        std::future::pending().await
    }
    async fn report_call(&self, _: Request<wire::ReportCallRequest>) -> Rpc<wire::Empty> {
        self.calls.send(Call::Report).unwrap();
        std::future::pending().await
    }
    async fn get_pool_policies(
        &self,
        _: Request<wire::Empty>,
    ) -> Rpc<wire::GetPoolPoliciesResponse> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_pool_usage(&self, _: Request<wire::Empty>) -> Rpc<wire::GetPoolUsageResponse> {
        Err(Status::unimplemented("unused"))
    }
}

struct Service {
    endpoint: String,
    peers: mpsc::Receiver<Peer>,
    calls: mpsc::UnboundedReceiver<Call>,
    _server: tokio::task::JoinSet<()>,
}

impl Service {
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (peer_tx, peers) = mpsc::channel(8);
        let (call_tx, calls) = mpsc::unbounded_channel();
        let stub = Arc::new(Stub {
            peers: peer_tx,
            calls: call_tx,
        });
        let mut server = tokio::task::JoinSet::new();
        server.spawn(async move {
            Server::builder()
                .add_service(WorkerServiceServer::from_arc(stub.clone()))
                .add_service(GovernorServiceServer::from_arc(stub))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Self {
            endpoint,
            peers,
            calls,
            _server: server,
        }
    }
    async fn connect(
        &mut self,
        worker: RemoteWorker,
    ) -> (Peer, CancellationToken, tokio::task::JoinHandle<Result<()>>) {
        let stop = CancellationToken::new();
        let handle = tokio::spawn(worker.run(stop.clone()));
        let peer = self.peers.recv().await.unwrap();
        (peer, stop, handle)
    }
}

#[tokio::test]
async fn default_workers_register_distinct_identities_and_explicit_id_is_preserved() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let endpoint = service.endpoint.clone();
        let worker = || {
            RemoteWorker::builder(&endpoint).handler("work", WaitCancel(CancellationToken::new()))
        };
        let (a, stop_a, task_a) = service.connect(worker()).await;
        a.register(500).await;
        let (b, stop_b, task_b) = service.connect(worker()).await;
        b.register(500).await;
        let (c, stop_c, task_c) = service.connect(worker().worker_id("instance-1")).await;
        c.register(500).await;
        assert_ne!(a.register.worker_id, b.register.worker_id);
        assert_ne!(a.register.worker_id, "embedded");
        assert_eq!(c.register.worker_id, "instance-1");
        // Observe a heartbeat before stopping, so setup has finished.
        for (mut peer, stop, task) in [
            (a, stop_a, task_a),
            (b, stop_b, task_b),
            (c, stop_c, task_c),
        ] {
            assert!(matches!(
                peer.input.message().await.unwrap().unwrap().payload,
                Some(W::Heartbeat(_))
            ));
            peer.finish(&stop, task, false).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn no_response_after_register_is_cancellable() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let worker = RemoteWorker::builder(&service.endpoint)
            .handler("work", WaitCancel(CancellationToken::new()));
        let (peer, stop, task) = service.connect(worker).await;
        stop.cancel();
        task.await.unwrap().unwrap();
        peer.output.closed().await;
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn running_worker_reconnects_with_same_id_after_missing_heartbeats() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let fallback = Service::new().await;
        let worker = RemoteWorker::seeds([service.endpoint.clone(), fallback.endpoint.clone()])
            .handler("work", WaitCancel(CancellationToken::new()));
        let (mut first, stop, task) = service.connect(worker).await;
        first.register(80).await;
        for _ in 0..2 {
            assert!(matches!(
                first.input.message().await.unwrap().unwrap().payload,
                Some(W::Heartbeat(_))
            ));
        }
        // Keep the old HTTP/2 stream open without sending any ACK.
        let mut next = service.peers.recv().await.unwrap();
        assert_eq!(next.register.worker_id, first.register.worker_id);
        first.output.closed().await;
        next.register(500).await;
        assert!(matches!(
            next.input.message().await.unwrap().unwrap().payload,
            Some(W::Heartbeat(_))
        ));
        next.finish(&stop, task, false).await;
    })
    .await
    .unwrap();
}

struct Acquire(wire::AcquireWaitMode);

impl Handler for Acquire {
    type Error = Error;
    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        let demands = [ResourceCallDemand::scoped("p", 1)];
        let result = match self.0 {
            wire::AcquireWaitMode::Wait => ctx.governor().acquire_batch(&demands).await,
            wire::AcquireWaitMode::NonBlocking => ctx.governor().try_acquire(&demands).await,
            _ => unreachable!(),
        };
        assert!(matches!(result, Err(Error::Interrupted)));
        assert!(ctx.cancellation().is_cancelled());
        Ok(Outcome::completed())
    }
}

#[tokio::test]
async fn cancellation_interrupts_both_acquire_modes_while_session_is_healthy() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        for mode in [
            wire::AcquireWaitMode::NonBlocking,
            wire::AcquireWaitMode::Wait,
        ] {
            let worker = RemoteWorker::builder(&service.endpoint).handler("work", Acquire(mode));
            let (peer, stop, task) = service.connect(worker).await;
            peer.register(500).await;
            peer.send(dispatch()).await;
            assert_eq!(service.calls.recv().await, Some(Call::Acquire(mode)));
            peer.send(cancel()).await;
            peer.finish(&stop, task, true).await;
            assert!(service.calls.try_recv().is_err());
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_immediate_resource_calls_timeout_without_replay() {
    timeout(LIMIT, async {
        let mut service = Service::new().await;
        let routes = RemoteClient::connect(&service.endpoint).await.unwrap();
        let client = GovernorClient::new(
            Transport::Remote(routes.current(), routes),
            LeaseKey {
                id: 1,
                token: takt_proto::decode::token(Some(token())).unwrap(),
            },
            CancellationToken::new(),
            Duration::from_millis(200),
        );
        let grants = [Grant {
            pool: "p".into(),
            ticket: 1,
        }];
        let demands = [ResourceCallDemand::scoped("p", 1)];
        let (acquire, report, release) = tokio::join!(
            client.try_acquire(&demands),
            client.report_all(&grants, CallOutcome::Healthy),
            client.release("p")
        );
        for op in [acquire.map(drop), report, release] {
            assert!(matches!(op, Err(Error::Rpc(tonic::Code::DeadlineExceeded))));
        }
        let mut observed = Vec::new();
        while let Ok(call) = service.calls.try_recv() {
            observed.push(call);
        }
        assert_eq!(observed.len(), 3);
        for call in [
            Call::Acquire(wire::AcquireWaitMode::NonBlocking),
            Call::Report,
            Call::Release,
        ] {
            assert!(observed.contains(&call), "missing {call:?} in {observed:?}");
        }
    })
    .await
    .unwrap();
}
