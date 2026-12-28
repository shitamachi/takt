#![forbid(unsafe_code)]
use serde::Deserialize;
use std::{collections::BTreeMap, env, fs, net::SocketAddr, path::PathBuf, process::ExitCode};
use takt_cluster::{Auth, Config, Engine};
use takt_governor::ResourcePoolPolicy;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
type Result<T> = std::result::Result<T, &'static str>;
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    data_dir: Option<PathBuf>,
    grpc_addr: Option<SocketAddr>,
    http_addr: Option<SocketAddr>,
    wal_max_bytes: Option<u64>,
    job_capacity: Option<usize>,
    dispatch: Option<bool>,
    control_token: Option<String>,
    worker_token: Option<String>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    tls_ca: Option<String>,
    cluster: Option<takt_cluster::ha::ClusterConfig>,
    pools: BTreeMap<String, ResourcePoolPolicy>,
}
fn settings() -> Result<(Settings, bool)> {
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
        toml::from_str::<Settings>(&fs::read_to_string(p).map_err(|_| "cannot read config")?)
            .map_err(|_| "invalid config")?
    } else {
        Settings::default()
    };
    macro_rules! override_env{($($field:ident),*)=>{$(if let Ok(v)=env::var(format!("TAKT_{}",stringify!($field).to_uppercase())){cfg.$field=Some(v.parse().map_err(|_|"invalid setting")?);})*}}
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
        tokio::select! {_=term.recv()=>(),_=tokio::signal::ctrl_c()=>()}
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
async fn run() -> Result<()> {
    let (s, allow) = settings()?;
    let grpc = s.grpc_addr.unwrap_or(([127, 0, 0, 1], 7233).into());
    let http = s.http_addr.unwrap_or(([127, 0, 0, 1], 7234).into());
    let mut server = Server::builder();
    let mut peer_tls = None;
    match (s.tls_cert, s.tls_key, s.tls_ca) {
        (Some(cert), Some(key), Some(ca)) => {
            let read = |p: String| fs::read(p).map_err(|_| "cannot read TLS files");
            let identity = Identity::from_pem(read(cert)?, read(key)?);
            let ca = Certificate::from_pem(read(ca)?);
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
    let auth = Auth {
        control: s.control_token,
        worker: s.worker_token,
    };
    let mut storage = takt_storage::Config::default();
    if let Some(n) = s.wal_max_bytes {
        storage.set_wal_max_bytes(n);
    }
    if let Some(n) = s.job_capacity {
        storage.budget.capacity = n;
    }
    let cfg = Config {
        data_dir: s.data_dir.unwrap_or_else(|| ".data".into()),
        dispatch: s.dispatch.unwrap_or(true),
        storage,
        pools: s.pools,
    };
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
    let routes = engine.routes(auth);
    let result = tokio::select! {
        _ = async {
            signal().await;
            engine.transfer_before_drain().await;
            let _ = tokio::time::timeout(std::time::Duration::from_secs(15), engine.drain()).await;
        } => Ok(()),
        _ = server.add_routes(routes).serve_with_incoming(TcpListenerStream::new(grpc))=>Err("gRPC stopped"),
        _ = axum::serve(http,engine.probes.http())=>Err("HTTP stopped"),
    };
    engine
        .shutdown()
        .await
        .map_err(|_| "engine shutdown failed")?;
    result
}
#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
