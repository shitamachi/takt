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

Stop producers first. Await `shutdown()` while the runtime is alive. It signals the local worker, awaits the task and closes the engine. Dropping the engine signals cancellation and aborts the task without awaiting the drain. Keep a stable directory across restarts. Use the job identity or monitor window as a deduplication key at external boundaries.
