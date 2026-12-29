#![forbid(unsafe_code)]
// Standalone and SDK builds have no dependency on the frontend toolchain.
fn main() -> std::io::Result<()> {
    if std::env::var_os("CARGO_FEATURE_UI").is_none() {
        return Ok(());
    }
    let ui = std::path::Path::new("../../ui");
    for file in [
        "src",
        "index.html",
        "package.json",
        "pnpm-lock.yaml",
        "pnpm-workspace.yaml",
        "vite.config.ts",
        "dist",
    ] {
        println!("cargo:rerun-if-changed=../../ui/{file}");
    }
    let index = ui.join("dist/index.html");
    if !index.exists() || stale(ui, index.metadata()?.modified()?)? {
        for args in [&["install", "--frozen-lockfile"][..], &["build"][..]] {
            if !std::process::Command::new("pnpm")
                .current_dir(ui)
                .args(args)
                .status()?
                .success()
            {
                return Err(std::io::Error::other("console build failed"));
            }
        }
    }
    Ok(())
}

fn stale(ui: &std::path::Path, built: std::time::SystemTime) -> std::io::Result<bool> {
    for entry in ui.read_dir()? {
        let entry = entry?;
        if matches!(entry.file_name().to_str(), Some("node_modules" | "dist")) {
            continue;
        }
        let metadata = entry.metadata()?;
        if metadata.modified()? > built || (metadata.is_dir() && stale(&entry.path(), built)?) {
            return Ok(true);
        }
    }
    Ok(false)
}
