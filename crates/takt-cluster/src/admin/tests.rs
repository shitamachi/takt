#![allow(clippy::unwrap_used)]
use super::*;
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use tower::ServiceExt;

async fn send(app: &Router, method: &str, path: &str, key: &str) -> (Code, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/api/v1{path}"))
                .header(header::AUTHORIZATION, key)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"enabled":false}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn all_changes_fail_closed_before_parsing() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(crate::Config {
        data_dir: dir.path().to_owned(),
        ..Default::default()
    })
    .await
    .unwrap();
    let locked = e.admin(None);
    let key = c::Uuid::from_u128(37).to_string();
    let app = e.admin(Some(key.clone()));
    for path in [
        "/shards/1/snapshot",
        "/shards/1/dispatch",
        "/shards/1/jobs/invalid/cancel",
        "/shards/1/monitors/invalid/pause",
        "/shards/1/monitors/invalid/resume",
        "/nodes/1/drain",
    ] {
        assert_eq!(send(&locked, "POST", path, "").await.0, Code::FORBIDDEN);
        for bad in ["", "Bearer incorrect"] {
            let (code, body) = send(&app, "POST", path, bad).await;
            assert_eq!(code, Code::UNAUTHORIZED);
            assert!(!body.contains(&key) && !body.contains("incorrect"));
        }
    }
    let auth = format!("Bearer {key}");
    assert_eq!(
        send(&app, "POST", "/shards/1/dispatch", &auth).await.0,
        Code::OK
    );
    for path in ["/shards/2/dispatch", "/shards/0/dispatch", "/nodes/2/drain"] {
        assert!(send(&app, "POST", path, &auth).await.0.is_client_error());
    }
    let (code, body) = send(&app, "GET", "/cluster", "").await;
    assert_eq!(code, Code::OK);
    assert!(body.contains("Standalone") && body.contains("\"dispatch\":false"));
    for bad in [
        "limit=0",
        "limit=201",
        "after=0",
        "after=junk",
        "limit=1&limit=2",
    ] {
        assert_eq!(
            send(&app, "GET", &format!("/shards/1/jobs?{bad}"), "")
                .await
                .0,
            Code::BAD_REQUEST
        );
    }
    e.shutdown().await.unwrap();
}
