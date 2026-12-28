#![forbid(unsafe_code)]
use std::{env, fs, process::ExitCode};
use takt::RemoteClient;
use takt_proto::v1::{GetAdmissionBudgetsRequest, TriggerSnapshotRequest};
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
async fn run() -> Result<(), &'static str> {
    let action = env::args()
        .nth(1)
        .ok_or("usage: takt-cli inspect|snapshot")?;
    let addr = env::var("TAKT_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7233".into());
    let mut ep = Endpoint::from_shared(addr).map_err(|_| "invalid endpoint")?;
    if ep.uri().scheme_str() == Some("https") {
        let read = |k| {
            env::var(k)
                .ok()
                .and_then(|v| fs::read(v).ok())
                .ok_or("TLS files required")
        };
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(read("TAKT_TLS_CA")?))
            .identity(Identity::from_pem(
                read("TAKT_TLS_CERT")?,
                read("TAKT_TLS_KEY")?,
            ));
        ep = ep
            .tls_config(tls)
            .map_err(|_| "invalid TLS configuration")?;
    }
    let mut client = RemoteClient::with_endpoint(ep, env::var("TAKT_CONTROL_TOKEN").ok())
        .await
        .map_err(|_| "connection failed")?
        .control();
    match action.as_str() {
        "inspect" => {
            let v = client
                .get_admission_budgets(GetAdmissionBudgetsRequest { shard_id: 1 })
                .await
                .map_err(|_| "inspect failed")?
                .into_inner();
            let p = v.position.ok_or("missing position")?;
            println!(
                "shard={} term={} index={} jobs={} reserved_unfilled={}",
                p.shard_id, p.term, p.log_index, v.job_retained, v.reserved_unfilled
            );
        }
        "snapshot" => {
            let p = client
                .trigger_snapshot(TriggerSnapshotRequest { shard_id: 1 })
                .await
                .map_err(|_| "snapshot failed")?
                .into_inner()
                .snapshot_position
                .ok_or("missing position")?;
            println!(
                "snapshot shard={} term={} index={}",
                p.shard_id, p.term, p.log_index
            );
        }
        _ => return Err("usage: takt-cli inspect|snapshot"),
    }
    Ok(())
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
