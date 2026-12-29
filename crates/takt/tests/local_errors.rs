#![allow(clippy::unwrap_used)]
use std::error::Error as _;
use takt::{EmbeddedEngine, EngineError, Error, LocalFailure, StorageError};

#[tokio::test]
async fn startup_preserves_local_failures_and_their_source() {
    let dir = tempfile::tempdir().unwrap();
    let open = || EmbeddedEngine::builder().data_dir(dir.path()).build();
    let first = open().await.unwrap();
    let error = open().await.unwrap_err();
    assert!(matches!(
        error,
        Error::Local {
            kind: LocalFailure::Locked,
            ..
        }
    ));
    assert!(matches!(
        error.source().unwrap().downcast_ref::<EngineError>(),
        Some(EngineError::Storage(StorageError::Locked))
    ));
    first.shutdown().await.unwrap();

    std::fs::write(dir.path().join("node.lock"), [2; 16]).unwrap();
    let error = open().await.unwrap_err();
    assert!(matches!(
        error,
        Error::Local {
            kind: LocalFailure::Identity,
            ..
        }
    ));
    assert!(matches!(
        error.source().unwrap().downcast_ref::<EngineError>(),
        Some(EngineError::Storage(StorageError::Identity))
    ));
    assert!(!format!("{error:?} {error}").contains(&dir.path().display().to_string()));
}
