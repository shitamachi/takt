//! This consumer only depends on the previous embedded facade and Tokio.
#![forbid(unsafe_code)]
use takt::{Bytes, EmbeddedEngine, Error, ExecutionContext, Handler, Outcome};

struct Work;

impl Handler for Work {
    type Error = Error;

    async fn execute(&self, _: ExecutionContext, _: Bytes) -> takt::Result<Outcome> {
        Ok(Outcome::completed())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> takt::Result<()> {
    let path = std::env::args_os().nth(1).ok_or(Error::Invalid)?;
    let engine = EmbeddedEngine::builder()
        .handler("check", Work)
        .data_dir(path)
        .build()
        .await?;
    engine.shutdown().await
}
