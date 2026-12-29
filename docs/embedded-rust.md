# Embedded Rust

Run `cargo run --locked -p takt --example embedded` from the workspace. The [complete example](../crates/takt/examples/embedded.rs) uses a temporary directory, a single Tokio runtime and no network listener. For an application in this workspace add `takt.workspace = true` and `tokio.workspace = true` to its dependencies.

```rust
use takt::{Bytes, EmbeddedEngine, Error, ExecutionContext, Handler, Outcome};

struct Refresh;
impl Handler for Refresh {
    type Error = Error;
    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> takt::Result<Outcome> {
        if ctx.cancellation().is_cancelled() {
            return Err(Error::Interrupted);
        }
        Ok(Outcome::completed())
    }
}

#[tokio::main]
async fn main() -> takt::Result<()> {
    let engine = EmbeddedEngine::builder()
        .data_dir("./state")
        .handler("refresh", Refresh)
        .build().await?;
    // Submit a JobSpec or upsert a monitor here.
    tokio::signal::ctrl_c().await.map_err(|_| Error::Interrupted)?;
    engine.shutdown().await
}
```

Use one owner per durable directory. Opening recovers storage before handlers receive work. Declare pools with `resource_pool` and acquire grants through the invocation's governor. Report the call outcome and honor cancellation in each wait. The example exercises a running cancellation and verifies the terminal state after reopening.

Stop producers first. Await `shutdown()` while the runtime is alive. It signals the local worker, awaits the task and closes the engine. Dropping the engine or cancelling its shutdown future aborts any remaining local worker task. Only a completed shutdown guarantees that the directory can be reopened immediately. Keep a stable directory across restarts. Use the job identity or monitor window as a deduplication key at external boundaries.

## Migrating an existing Rust client

Use `EmbeddedConfig::new(data_dir)` or `Default` and assign optional settings. Use `ResourcePoolPolicy::new(limit)` for dispatch-time reservation and `ResourcePoolPolicy::scoped(limit)` for per-call acquisition. Construct a cluster with `Member::new` and `ClusterConfig::new`, and configure RPC authorization with `Auth::new`. Extensible config structs now require these constructors or deserialization. Include a fallback arm when matching non-exhaustive errors.

| Operation | Single shard | Multi-Raft |
| --- | --- | --- |
| Install a policy | `put_policy(policy)` | `put_policy_on(shard_id, policy)` |
| Read a job | `job(id)` | `job_with_key(id, key)` |
| Cancel a job | `cancel_job(id)` | `cancel_job_with_key(id, key)` |

Keep the key used in the submitted specification. An explicit empty key requests hashing by ID. The three single-shard helpers return `Error::RoutingRequired` on a known multi-shard topology. Use the same deployment's configured seed URLs for redirects. Raw control and administration clients now expose an opaque `RpcChannel`. Use `RemoteClient::with_endpoints` to supply TLS and authentication. Low-level consensus adapters must implement the asynchronous `ConsensusPort::commit` contract.

A remote worker shares one topology watch across its shard sessions. Each shard and pool remembers the epoch of its last redirect so a delayed discovery response cannot overwrite a newer route. A route update interrupts a session only when its endpoint changes. Each session continues processing incoming cancellation and completion acknowledgements while outbound flow control is blocked. A fatal session error requests sibling drain. The first failure is returned once the sessions finish. During drain, a stream with no send or receive progress in either direction for three heartbeat intervals returns `Error::Interrupted`. A handler can continue for longer while its session remains responsive. Reconcile unacknowledged work using its idempotency key.

## Diagnostics

Libraries emit tracing events and leave subscriber installation to the application. The daemon accepts filters such as `RUST_LOG=warn,takt_cluster=info,takt_storage=warn`. Targets are restricted to Takt modules even at trace level. The daemon logs term and leader changes, snapshot failures and WAL syncs taking at least 50 ms. The SDK records the handler type, error type and enum discriminant for a failed invocation. Applications can classify errors further in their own handler. Avoid logging raw payloads, checkpoints, tokens and application error messages.
