#!/bin/sh
# Verify the published archives and a consumer that cannot see workspace paths.
set -eu
cd "$(dirname "$0")/.."
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
version=$(cargo metadata --locked --no-deps --format-version=1 |
    python3 -c 'import json,sys; print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"]=="takt-sdk"))')
libs="takt-core takt-governor takt-storage takt-proto takt-cluster takt-sdk takt"
set -- --workspace
if [ "${ALLOW_DIRTY:-0}" = 1 ]; then
    set -- "$@" --allow-dirty
fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# A new staging registry prevents Cargo from using sources cached for a
# previous rehearsal with the same version. Cargo places that registry
# under the build directory even when the artifact directory is separate.
CARGO_BUILD_BUILD_DIR="$tmp/staged" cargo package --offline --locked --target-dir "$tmp/staged" "$@"
mkdir -p "$tmp/consumer/src"
manifest="$tmp/consumer/Cargo.toml"
# Resolve both ordinary version dependencies against only the local archives.
cat >"$manifest" <<TOML
[workspace]
[package]
name = "takt-consumer"
edition = "2024"
version = "0.0.0"

[dependencies]
takt-sdk = "=$version"
takt = { version = "=$version", optional = true }
tokio = { version = "1", features = ["macros", "rt"] }

[patch.crates-io]
TOML
for name in $libs; do
    tar -xzf "$tmp/staged/package/$name-$version.crate" -C "$tmp"
    echo "$name = { path = \"../$name-$version\" }" >>"$manifest"
done
cmp crates/takt-proto/proto/takt/v1/takt.proto "$tmp/takt-proto-$version/proto/takt/v1/takt.proto"
cp scripts/consumer.rs "$tmp/consumer/src/main.rs"
cargo tree --offline --manifest-path "$manifest" -e normal --prefix none >"$tmp/deps"
if grep -E '^(axum|openraft|takt-cluster|takt-storage|zstd|zstd-native) ' "$tmp/deps"; then
    echo "Remote SDK pulled in server dependencies" >&2
    exit 1
fi
# Fail if dependency resolution selected a registry release in place of
# a library under test, even when that release has a compatible version.
host=$(rustc -vV | sed -n 's/^host: //p')
cargo metadata --offline --locked --manifest-path "$manifest" --features takt --filter-platform "$host" --format-version=1 |
    python3 -c '
import json, pathlib, sys
packages = json.load(sys.stdin)["packages"]
root = pathlib.Path(sys.argv[1]).resolve()
for name in sys.argv[3:]:
    expected = root / f"{name}-{sys.argv[2]}" / "Cargo.toml"
    found = [pathlib.Path(p["manifest_path"]).resolve() for p in packages if p["name"] == name]
    if found != [expected]:
        sys.exit(f"{name} must resolve only to its own release archive")
' "$tmp" "$version" $libs
cargo check --offline --locked --manifest-path "$manifest"
cargo run --offline --locked --manifest-path "$manifest" --features takt -- "$tmp/node"
scripts/check-compat.sh "$tmp" "$version"
