#![forbid(unsafe_code)]
mod http;
use serde::Deserialize;
use std::time::Duration;
use std::{collections::BTreeMap, env, net::SocketAddr, path::PathBuf, process::ExitCode};
use takt_cluster::{Auth, Config, Engine};
use takt_governor::ResourcePoolPolicy;
use tokio::{net::TcpListener, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tracing_subscriber::{EnvFilter, filter::filter_fn, prelude::*};
type Result<T> = std::result::Result<T, &'static str>;
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    data_dir: Option<PathBuf>,
    grpc_addr: Option<SocketAddr>,
    http_addr: Option<SocketAddr>,
    wal_max_bytes: Option<u64>,
    job_capacity: Option<usize>,
    #[serde(default)]
    admission: takt_storage::AdmissionPlan,
    dispatch: Option<bool>,
    control_token: Option<String>,
    worker_token: Option<String>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    tls_ca: Option<String>,
    cluster: Option<takt_cluster::ha::ClusterConfig>,
    pools: BTreeMap<String, ResourcePoolPolicy>,
}
async fn settings() -> Result<(Settings, bool)> {
    let mut path = env::var("TAKT_CONFIG").ok();
    let mut allow = false;
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => path = Some(args.next().ok_or("missing config path")?),
            "--allow-insecure-bind" => allow = true,
            _ => return Err("usage: taktd [--config file.toml] [--allow-insecure-bind]"),
        }
    }
    let mut cfg = if let Some(p) = path {
        toml::from_str::<Settings>(
            &tokio::fs::read_to_string(p)
                .await
                .map_err(|_| "cannot read config")?,
        )
        .map_err(|_| "invalid config")?
    } else {
        Settings::default()
    };
    macro_rules! override_env {
        ($($field:ident),*) => {
            $(if let Ok(value) = env::var(format!("TAKT_{}", stringify!($field).to_uppercase())) {
                cfg.$field = Some(value.parse().map_err(|_| "invalid setting")?);
            })*
        };
    }
    override_env!(
        data_dir,
        grpc_addr,
        http_addr,
        wal_max_bytes,
        job_capacity,
        dispatch,
        control_token,
        worker_token,
        tls_cert,
        tls_key,
        tls_ca
    );
    Ok((cfg, allow))
}
async fn signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
async fn run() -> Result<()> {
    let (s, allow) = settings().await?;
    let grpc = s.grpc_addr.unwrap_or(([127, 0, 0, 1], 7233).into());
    let http = s.http_addr.unwrap_or(([127, 0, 0, 1], 7234).into());
    let mut server = Server::builder();
    let mut peer_tls = None;
    match (s.tls_cert, s.tls_key, s.tls_ca) {
        (Some(cert), Some(key), Some(ca)) => {
            let (cert, key, ca) = tokio::try_join!(
                tokio::fs::read(cert),
                tokio::fs::read(key),
                tokio::fs::read(ca)
            )
            .map_err(|_| "cannot read TLS files")?;
            let identity = Identity::from_pem(cert, key);
            let ca = Certificate::from_pem(ca);
            peer_tls = Some(
                tonic::transport::ClientTlsConfig::new()
                    .identity(identity.clone())
                    .ca_certificate(ca.clone()),
            );
            let tls = ServerTlsConfig::new().identity(identity).client_ca_root(ca);
            server = server
                .tls_config(tls)
                .map_err(|_| "invalid TLS configuration")?;
        }
        (None, None, None) if grpc.ip().is_loopback() || allow => (),
        _ => return Err("gRPC requires complete mTLS settings or explicit insecure bind"),
    }
    if !http.ip().is_loopback() && !allow {
        return Err("HTTP requires loopback or explicit insecure bind");
    }
    if s.control_token.as_deref() == Some("") || s.worker_token.as_deref() == Some("") {
        return Err("empty bearer token");
    }
    let auth = Auth::new(s.control_token, s.worker_token);
    let mut storage = takt_storage::Config::default();
    if let Some(n) = s.wal_max_bytes {
        storage.set_wal_max_bytes(n);
    }
    if let Some(n) = s.job_capacity {
        storage.budget.capacity = n;
    }
    let mut cfg = Config::new(s.data_dir.unwrap_or_else(|| ".data".into()));
    cfg.dispatch = s.dispatch.unwrap_or(true);
    storage.admission = s.admission;
    cfg.storage = storage;
    cfg.pools = s.pools;
    let grpc = TcpListener::bind(grpc)
        .await
        .map_err(|_| "gRPC bind failed")?;
    let http = TcpListener::bind(http)
        .await
        .map_err(|_| "HTTP bind failed")?;
    let engine = if let Some(cluster) = s.cluster {
        Engine::open_ha(cfg, cluster, peer_tls).await
    } else {
        Engine::open(cfg).await
    }
    .map_err(|_| "engine startup failed")?;
    println!(
        "grpc={} http={}",
        grpc.local_addr().map_err(|_| "gRPC address")?,
        http.local_addr().map_err(|_| "HTTP address")?
    );
    let admin = http::router(&engine, auth.control.clone());
    let routes = engine.routes(auth);
    let result = serve(server, routes, grpc, http, admin, &engine, signal()).await;
    engine
        .shutdown()
        .await
        .map_err(|_| "engine shutdown failed")?;
    result
}
async fn serve(
    mut server: Server,
    routes: tonic::service::Routes,
    grpc: TcpListener,
    http: TcpListener,
    admin: axum::Router,
    engine: &Engine,
    signal: impl Future<Output = ()>,
) -> Result<()> {
    let stop = CancellationToken::new();
    let grpc = server
        .add_routes(routes)
        .serve_with_incoming_shutdown(TcpListenerStream::new(grpc), stop.clone().cancelled_owned());
    let http = axum::serve(http, admin).with_graceful_shutdown(stop.clone().cancelled_owned());
    let serving = async {
        tokio::try_join!(async { grpc.await.map_err(|_| "gRPC stopped") }, async {
            http.await.map_err(|_| "HTTP stopped")
        },)?;
        Ok(())
    };
    tokio::pin!(serving);
    tokio::select! {
        result = &mut serving => return result,
        _ = async {
            signal.await;
            engine.transfer_before_drain().await;
            let _ = timeout(Duration::from_secs(15), engine.drain()).await;
        } => {}
    }
    // Keep the engine alive while both listeners stop accepting connections
    // and send GOAWAY. A stalled peer can still outlive the grace period.
    stop.cancel();
    match timeout(Duration::from_secs(2), serving).await {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!("server drain deadline reached");
            Ok(())
        }
    }
}
#[tokio::main]
async fn main() -> ExitCode {
    // Even at trace level never enable lower-level wire or storage dumps.
    let targets = filter_fn(|meta| {
        matches!(
            meta.target().split("::").next(),
            Some("taktd" | "takt_cluster" | "takt_storage" | "takt_governor" | "takt")
        )
    });
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(targets)
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(reason = e, "daemon stopped");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::{
        extract::Request,
        middleware::{self, Next},
    };
    use takt_proto::v1::{
        GetAdmissionBudgetsRequest, control_service_client::ControlServiceClient,
    };

    #[tokio::test]
    async fn shutdown_stops_accepting_before_finishing_an_inflight_unary() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(Config::new(dir.path())).await.unwrap();
        let grpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = grpc.local_addr().unwrap();
        let probes = http.local_addr().unwrap();
        let mut routes = engine.routes(Auth::default());
        let entered = CancellationToken::new();
        let release = CancellationToken::new();
        let signal = CancellationToken::new();
        let gate = middleware::from_fn({
            let entered = entered.clone();
            let release = release.clone();
            move |req: Request, next: Next| {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    let response = next.run(req).await;
                    entered.cancel();
                    release.cancelled().await;
                    response
                }
            }
        });
        *routes.axum_router_mut() = std::mem::take(routes.axum_router_mut()).layer(gate);
        let running = tokio::spawn({
            let engine = engine.clone();
            let signal = signal.clone();
            async move {
                serve(
                    Server::builder(),
                    routes,
                    grpc,
                    http,
                    http::router(&engine, None),
                    &engine,
                    signal.cancelled(),
                )
                .await
            }
        });
        let request = tokio::spawn(async move {
            ControlServiceClient::connect(format!("http://{addr}"))
                .await
                .unwrap()
                .get_admission_budgets(GetAdmissionBudgetsRequest { shard_id: 1 })
                .await
        });
        timeout(Duration::from_secs(3), entered.cancelled())
            .await
            .unwrap();
        signal.cancel();
        timeout(Duration::from_secs(1), async {
            for listener in [addr, probes] {
                while tokio::net::TcpStream::connect(listener).await.is_ok() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        })
        .await
        .unwrap();
        assert!(!running.is_finished());
        release.cancel();
        let reply = timeout(Duration::from_secs(1), request)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(reply.into_inner().position.unwrap().shard_id, 1);
        timeout(Duration::from_secs(1), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        engine.shutdown().await.unwrap();
    }
}
