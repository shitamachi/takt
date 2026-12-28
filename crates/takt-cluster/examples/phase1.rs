//! Measure the same axum service mounted by taktd. Instrument both the
//! readiness predicate and the entire router, including request construction.
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use std::{
    num::NonZeroU64,
    path::Path,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Instant,
};
use takt_cluster::{Config, Engine};
use takt_core::*;
use takt_proto::v1::{
    GetAdmissionBudgetsRequest, GetMonitorRequest, control_service_server::ControlService,
};
use takt_storage::{LocalDisk, Storage};
use tower::ServiceExt;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MONITORS: usize = 333_673;
const JOBS: usize = 10_000;
const SAMPLES: usize = 10_000;
fn seed(path: &Path) -> Result<()> {
    let (store, mut s) = Storage::open(LocalDisk, path, [1; 16], ShardId(1), Default::default())?;
    s.reserve_monitors(MONITORS);
    let work = Work {
        kind: KindId(0),
        class: ClassId(0),
        exec_spec: ExecutionSpecId(0),
        payload_version: 1,
        payload: Bytes::new(),
    };
    for start in (0..MONITORS + JOBS).step_by(60) {
        let mut tx = TxOverlay::new(&s, 1, Timestamp(1))?;
        if start == 0 {
            tx.stage(Command::InternKind("test".into()))?;
            tx.stage(Command::InternExecution(ExecutionSpec {
                timeout_ms: 1000,
                max_failures: 1,
                retry_delay_ms: 0,
                retry_backoff: RetryBackoff::Fixed,
                resources: Default::default(),
            }))?;
            tx.stage(Command::PutPolicy(SchedulePolicy {
                name: "policy".into(),
                default_cadence_ms: NonZeroU64::MIN,
                rules: vec![],
            }))?;
        }
        for i in start..(start + 60).min(MONITORS + JOBS) {
            let id = Uuid::from_u128(i as u128 + 1);
            let cmd = if i < MONITORS {
                Command::UpsertMonitor {
                    spec: MonitorSpec {
                        id: MonitorId(id),
                        work: work.clone(),
                        enabled: true,
                        cadence: Cadence::PolicyDriven {
                            policy: PolicyId(0),
                            healthy_class: ClassId(0),
                            phase_seed: i as u32,
                        },
                        initial_due: Timestamp(i as u64),
                        reset_first_window: None,
                    },
                    expected: Revision(0),
                    mode: UpdateMode::ApplyWhenIdle,
                }
            } else {
                Command::SubmitJob(JobSpec {
                    id: JobId(id),
                    work: work.clone(),
                    key: RequestKey {
                        namespace: "test".into(),
                        idempotency_key: i.to_string(),
                    },
                    due_at: Timestamp(0),
                    exclusive_key: None,
                    hold: RetentionHold::Reclaimable,
                    receipt: None,
                    quota: None,
                })
            };
            tx.stage(cmd)?;
        }
        let d = Arc::new(tx.into_delta_batch());
        store.writer.submit(d.clone())?.wait()?;
        s.apply_batch(&d);
    }
    if s.monitors().len() != MONITORS || s.jobs().len() != JOBS {
        return Err("incomplete fixture".into());
    }
    Ok(())
}
async fn loopback(router: axum::Router) -> Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut conn = BufReader::new(tokio::net::TcpStream::connect(addr).await?);
    conn.get_ref().set_nodelay(true)?;
    let mut times = Vec::with_capacity(1000);
    let mut line = String::new();
    for _ in 0..1000 {
        let start = Instant::now();
        conn.get_mut()
            .write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await?;
        let mut first = true;
        loop {
            line.clear();
            if conn.read_line(&mut line).await? == 0 || first && !line.starts_with("HTTP/1.1 200 ")
            {
                return Err("invalid HTTP response".into());
            }
            first = false;
            if line == "\r\n" {
                break;
            }
        }
        times.push(start.elapsed().as_nanos());
    }
    server.abort();
    times.sort_unstable();
    let p99 = times.get(989).ok_or("missing samples")?;
    println!(
        "loopback_samples=1000 p99_ns={p99} max_ns={}",
        times.last().ok_or("missing samples")?
    );
    if times.last().is_none_or(|v| *v >= 1_000_000) {
        return Err("loopback maximum exceeded".into());
    }
    Ok(())
}
async fn measure(full: bool) -> Result<(u64, u64)> {
    let d = tempfile::tempdir()?;
    if full {
        seed(d.path())?;
    }
    let e = Engine::open(Config {
        data_dir: d.path().into(),
        ..Default::default()
    })
    .await?;
    if full {
        let jobs = e
            .get_admission_budgets(tonic::Request::new(GetAdmissionBudgetsRequest {
                shard_id: 1,
            }))
            .await?
            .into_inner()
            .job_retained;
        if jobs != JOBS as u64 {
            return Err("missing jobs".into());
        }
        e.get_monitor(tonic::Request::new(GetMonitorRequest {
            id: Uuid::from_u128(MONITORS as u128).to_string(),
            ..Default::default()
        }))
        .await?;
    }
    let router = e.probes.http();
    let call = || async {
        let req = Request::builder().uri("/readyz").body(Body::empty())?;
        if router.clone().oneshot(req).await?.status() != StatusCode::OK {
            return Err("not ready".into());
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    for _ in 0..100 {
        call().await?;
    }
    let predicate = allocation_counter::measure(|| {
        for _ in 0..SAMPLES {
            std::hint::black_box(e.probes.readiness());
        }
    });
    // Count the request thread only. The route must finish on the first
    // poll, without yielding to a shard task or to the network.
    let mut times = Vec::with_capacity(SAMPLES);
    let mut success = true;
    let stats = allocation_counter::measure(|| {
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..SAMPLES {
            let start = Instant::now();
            let mut request = std::pin::pin!(call());
            if !matches!(request.as_mut().poll(&mut cx), Poll::Ready(Ok(()))) {
                success = false;
                break;
            }
            times.push(start.elapsed().as_nanos());
        }
    });
    if !success {
        return Err("readiness yielded or failed".into());
    }
    times.sort_unstable();
    let p99 = times.get(SAMPLES * 99 / 100 - 1).ok_or("missing samples")?;
    let max = times.last().ok_or("missing samples")?;
    println!(
        "full={full} samples={SAMPLES} predicate_allocs={} route_allocs={} route_bytes={} p99_ns={p99} max_ns={max}",
        predicate.count_total, stats.count_total, stats.bytes_total
    );
    if full {
        loopback(router).await?;
    }
    e.shutdown().await?;
    if predicate.count_total != 0 || *max >= 1_000_000 {
        return Err("readiness gate failed".into());
    }
    Ok((stats.count_total, stats.bytes_total))
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let empty = measure(false).await?;
    let full = measure(true).await?;
    if empty != full {
        return Err("allocation counts differ".into());
    }
    Ok(())
}
