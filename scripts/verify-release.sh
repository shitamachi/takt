#!/bin/sh
# Rehearse a release locally. No publication, tag or external cluster is needed.
set -eu
cd "$(dirname "$0")/.."
command -v promtool >/dev/null || { echo 'Put promtool on PATH' >&2; exit 1; }
mkdir -p "${CARGO_TARGET_DIR:-target}"
export CARGO_TARGET_DIR="$(cd "${CARGO_TARGET_DIR:-target}" && pwd)"
export TAKTD_BIN="$CARGO_TARGET_DIR/release/taktd"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

make check-bindings ui-check
promtool check rules observability/prometheus/*-rules.yaml
promtool test rules observability/prometheus/rules-test.yaml
cargo fmt --all --check
rustfmt --edition 2024 --check scripts/consumer.rs scripts/compat-010.rs
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
cargo +1.99.0 check --locked -p takt -p takt-sdk --all-targets
unset TAKT_SEED
export PROPTEST_CASES=1024 TAKT_HA_SEEDS=2000 TAKT_HA_START=0
cargo test --workspace --all-features --locked
cargo test --locked -p takt-sdk --all-targets
cargo run --locked -p takt --example embedded
make check-crates

export TMPDIR="$CARGO_TARGET_DIR"
cargo build --release --locked --all-features -p taktd -p takt-cli
cargo build --locked -p takt-sdk --example remote
(
    cd sdks/go
    unformatted=$(gofmt -l .)
    if [ -n "$unformatted" ]; then
        echo "$unformatted" >&2
        exit 1
    fi
    go vet ./...
    go test -race -count=1 -v ./...
)
make python-check
uv run --locked --project sdks/python ruff check --config sdks/python/pyproject.toml scripts/check-remote.py
PYTHON_VERSION="3.10 3.11 3.12 3.13" sdks/python/check-release.sh
uv run --locked --project sdks/python python scripts/check-remote.py "$CARGO_TARGET_DIR/debug/examples/remote"

# Run the large fixtures sequentially without competing builds or simulations.
cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
cargo run --release --locked --bin phase0
cargo run --release --locked -p takt-cluster --example phase1
(cd sdks/go && TAKT_SCALE=1 go test -race -count=1 -run '^TestShardScaling$' -v)
scrapes=$(mktemp -d "$TMPDIR/scrapes.XXXXXX")
trap 'rm -rf "$scrapes"' EXIT
(cd sdks/go && TAKT_CONSOLE="$scrapes" go test -race -timeout 10m -count=1 -run '^TestConsole$' -v)
python3 observability/verify.py "$scrapes"/*.prom
