//! A node owns one task tree. Only external Engine handles carry the drop
//! guard, so service and replica references cannot keep the node alive.
use crate::{Error, Result};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[derive(Clone, Default)]
pub(crate) struct Scope {
    // Close discovery streams and reject new registrations while active
    // sessions can still submit completions and await durable replies.
    pub draining: CancellationToken,
    pub cancel: CancellationToken,
    pub tasks: TaskTracker,
    failed: Arc<AtomicBool>,
}

impl Scope {
    pub fn supervise(&self, worker: takt_storage::raft::IoThread) {
        let scope = self.clone();
        self.tasks.spawn(async move {
            if let Err(error) = worker.join().await {
                tracing::error!(kind = ?error.kind(), "storage writer stopped");
                scope.fail();
            }
        });
    }

    pub fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.cancel.cancel();
    }

    pub fn background(&self, work: impl Future<Output = ()> + Send + 'static) {
        let stop = self.cancel.clone();
        self.tasks.spawn(async move {
            tokio::select! {
                _ = stop.cancelled() => {}
                () = work => {}
            }
        });
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.cancel.cancel();
        self.tasks.close();
        self.tasks.wait().await;
        if self.failed.load(Ordering::Acquire) {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }
}
