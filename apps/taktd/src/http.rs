use axum::{
    Router,
    http::{HeaderValue, header},
    middleware,
    response::Response,
};
use takt_cluster::Engine;

pub fn router(engine: &Engine, key: Option<String>) -> Router {
    let routes = engine.admin(key);
    #[cfg(feature = "ui")]
    let routes = routes.fallback(axum::routing::get(asset));
    let routes = routes.layer(middleware::map_response(secure));
    engine.probes.http().merge(routes)
}
async fn secure(mut r: Response) -> Response {
    let h = r.headers_mut();
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(header::CONTENT_SECURITY_POLICY,HeaderValue::from_static("default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; font-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"));
    h.entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    r
}

#[cfg(feature = "ui")]
async fn asset(uri: axum::http::Uri) -> Response {
    use axum::{http::StatusCode, response::IntoResponse};
    #[derive(rust_embed::RustEmbed)]
    #[folder = "../../ui/dist/"]
    struct Assets;
    let path = uri.path().trim_start_matches('/');
    let name = match path {
        "" | "index.html" | "monitors" | "jobs" | "governor" | "workers" => "index.html",
        p if p.starts_with("assets/") => p,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let Some(file) = Assets::get(name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (mime, cache) = match name.rsplit('.').next() {
        Some("html") => ("text/html; charset=utf-8", "no-cache"),
        Some("css") => (
            "text/css; charset=utf-8",
            "public,max-age=31536000,immutable",
        ),
        Some("js") => (
            "text/javascript; charset=utf-8",
            "public,max-age=31536000,immutable",
        ),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        [(header::CONTENT_TYPE, mime), (header::CACHE_CONTROL, cache)],
        file.data,
    )
        .into_response()
}
