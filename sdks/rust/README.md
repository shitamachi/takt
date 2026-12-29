# Takt Rust SDK

`takt-sdk` provides a remote client and a credit-paced worker for [Takt](https://github.com/shitamachi/takt).
For an in-process scheduler, the `takt` crate re-exports the same client,
`Handler` trait and worker types alongside `EmbeddedEngine`.

## Install

```toml
[dependencies]
takt-sdk = "0.1.1"
tokio = { version = "1", features = ["rt-multi-thread", "macros", "signal"] }
```

The normal dependency graph uses shared core and governor types, the protocol
client and Tokio/Tonic. A standalone client build excludes OpenRaft, Axum and
the storage engine. The generated service traits remain available to existing
clients. The SDK's own integration tests enable Tonic server transport.

## Route each job consistently

```rust
use takt_sdk::{JobRef, JobSpec, RemoteClient, wire::JobView};

async fn submit(client: &RemoteClient, spec: JobSpec) -> takt_sdk::Result<JobView> {
    let job = JobRef::from(&spec);
    client.submit_job(spec).await?;
    client.get_job(job).await
}
```

Use `RemoteClient::connect_seeds` with the allowed cluster endpoints. A topology
read queries the seeds concurrently and prefers the newest valid response.
An empty shard key selects hashing by ID. Keep the key for later cancellation
and acknowledgement. Use `MonitorRef` for monitor queries. When the routed
client receives a Tonic request with `set_timeout`, retries and discovery
share that budget. A timeout does not prove that a mutation was rolled back.

## Run a worker

From a checkout with a local daemon running, try
`cargo run --locked -p takt-sdk --example remote`. Set `TAKT_ENDPOINT` to
change the default URL of `http://127.0.0.1:7233`. The example submits a fresh
job, waits for confirmed success and drains its worker before returning.

Each worker shares its handlers and topology watch across shard sessions.
Worker IDs are unique by default and stable across reconnects. Reusing an
explicit ID replaces that worker on the same shard. A displaced worker
returns `Error::Superseded` when it receives the replacement notification.
Use unique IDs if network failures can make instances overlap.

Credits apply per stream. A lease holds its credit until the completion
acknowledgement. Normal acknowledgement, cancellation and disconnection all
signal the invocation's cancellation token. A panicking handler in an
unwinding application consumes one retry attempt. A completion over the
512 KiB frame limit fails only that lease.
Handlers should observe `ExecutionContext::cancellation` and use idempotency
keys for external effects. An interrupted completion can already be durable.

`run` waits for a graceful drain. For a bounded wait, use
`run_with_drain_timeout(stop, budget)`. Treat `Error::DrainTimeout` as an
unknown result for all unacknowledged completions.

See the [example](https://github.com/shitamachi/takt/blob/main/sdks/rust/examples/remote.rs)
and [migration guide](https://github.com/shitamachi/takt/blob/main/docs/embedded-rust.md)
for cancellation, error recovery and the v0.1.1 change to `Outcome::kind()`.
