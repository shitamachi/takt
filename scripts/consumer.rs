//! Downstream API check, compiled only against unpacked release archives.
#![forbid(unsafe_code)]
use takt_sdk::{Bytes, Error, ExecutionContext, Handler, JobRef, JobSpec, Outcome, RemoteWorker};

struct HandlerImpl;

impl Handler for HandlerImpl {
    type Error = Error;

    async fn execute(&self, _: ExecutionContext, _: Bytes) -> takt_sdk::Result<Outcome> {
        Ok(Outcome::completed())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> takt_sdk::Result<()> {
    let _worker = RemoteWorker::builder("http://127.0.0.1:7233").handler("check", HandlerImpl);
    let job = JobRef::from(&JobSpec::default());
    let _request = job.read();
    #[cfg(feature = "takt")]
    {
        let dir = std::env::args_os().nth(1).ok_or(Error::Invalid)?;
        let engine = takt::EmbeddedEngine::builder()
            .data_dir(&dir)
            .handler("check", HandlerImpl)
            .build()
            .await?;
        if !matches!(
            takt::EmbeddedEngine::builder().data_dir(dir).build().await,
            Err(Error::Local {
                kind: takt::LocalFailure::Locked,
                ..
            })
        ) {
            return Err(Error::Invalid);
        }
        engine.shutdown().await?;
    }
    Ok(())
}
