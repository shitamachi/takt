//! Serve atomic readiness and encode scrapes on the blocking pool.
use super::*;

impl Probes {
    pub fn http(&self) -> Router {
        Router::new()
            .route("/healthz", get(|| async { StatusCode::OK }))
            .route(
                "/readyz",
                get(|State(p): State<Probes>| async move { p.readiness() }),
            )
            .route(
                "/metrics",
                get(|State(p): State<Probes>| async move {
                    Ok::<_, StatusCode>((
                        [(
                            header::CONTENT_TYPE,
                            "application/openmetrics-text; version=1.0.0; charset=utf-8",
                        )],
                        tokio::task::spawn_blocking(move || p.render())
                            .await
                            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?,
                    ))
                }),
            )
            .with_state(self.clone())
    }

    /// Encode only on demand. A node scrape shares one short-lived merged
    /// projection across collectors. Individual registries stay live.
    pub fn render(&self) -> String {
        let Some(groups) = self.0.groups.get() else {
            return self.collect_metrics();
        };
        if let Some(cache) = self.0.cache.load_full()
            && cache.0.elapsed() < Duration::from_millis(250)
        {
            return cache.1.clone();
        }
        let text = self.merged(groups);
        self.0
            .cache
            .store(Some(Arc::new((Instant::now(), text.clone()))));
        text
    }
}
