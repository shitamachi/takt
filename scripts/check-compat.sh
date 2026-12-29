#!/bin/sh
# Called by check-crates.sh after extracting the candidate archives. Recreate
# the previous published *manifest* and resolve from scratch, without paths
# back into the workspace or a pre-existing consumer lockfile.
set -eu
tmp=$1
version=$2
previous=0.1.0
mkdir -p "$tmp/previous" "$tmp/mixed/src"
git archive "v$previous" >"$tmp/previous.tar"
tar -xf "$tmp/previous.tar" -C "$tmp/previous"
# The old schema was outside its crate. Only use Cargo to normalize the old
# package manifests. The actual consumer below must build and run offline.
CARGO_TARGET_DIR="$tmp/previous/target" cargo package --workspace --no-verify \
    --locked --offline --manifest-path "$tmp/previous/Cargo.toml"
tar -xzf "$tmp/previous/target/package/takt-$previous.crate" -C "$tmp"
manifest="$tmp/mixed/Cargo.toml"
cat >"$manifest" <<TOML
[workspace]
[package]
name = "takt-compat"
edition = "2024"
version = "0.0.0"

[dependencies]
takt = "=$previous"
tokio = { version = "1", features = ["macros", "rt"] }

[patch.crates-io]
takt = { path = "../takt-$previous" }
TOML
for name in takt-core takt-storage takt-governor takt-proto takt-cluster takt-sdk; do
    echo "$name = { path = \"../$name-$version\" }" >>"$manifest"
done
cp scripts/compat-010.rs "$tmp/mixed/src/main.rs"
cargo metadata --offline --manifest-path "$manifest" --format-version=1 |
    python3 -c '
import json, pathlib, sys
root = pathlib.Path(sys.argv[1]).resolve()
packages = json.load(sys.stdin)["packages"]
for name, version in [("takt", sys.argv[2]), ("takt-sdk", sys.argv[3])]:
    expected = root / f"{name}-{version}" / "Cargo.toml"
    actual = [pathlib.Path(p["manifest_path"]).resolve() for p in packages if p["name"] == name]
    if actual != [expected]:
        sys.exit(f"expected {expected}, resolved {actual}")
' "$tmp" "$previous" "$version"
cargo run --locked --offline --manifest-path "$manifest" -- "$tmp/compat-node"
