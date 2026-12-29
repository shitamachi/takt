#!/bin/sh
# Verify the exact artifact an external user installs, without editable imports.
set -eu
case "${TAKTD_BIN:-}" in
    "") TAKTD_BIN="$(dirname "$0")/../../target/release/taktd" ;;
esac
if [ ! -x "$TAKTD_BIN" ]; then
    echo "Set TAKTD_BIN to a built taktd or run cargo build --release -p taktd" >&2
    exit 1
fi
export TAKTD_BIN="$(cd "$(dirname "$TAKTD_BIN")" && pwd)/$(basename "$TAKTD_BIN")"
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
uv build --wheel --out-dir "$tmp"
cp examples/quickstart.py "$tmp/quickstart.py"
for version in ${PYTHON_VERSION:-3.10}; do
    for resolution in lowest highest; do
        echo "Testing Python $version with $resolution dependency versions"
        env_dir="$tmp/$version-$resolution"
        uv venv --python "$version" "$env_dir"
        python="$env_dir/bin/python"
        uv pip install --python "$python" --resolution "$resolution" "$tmp"/*.whl
        uv pip check --python "$python"
        uv run --locked mypy --python-executable "$python" "$tmp/quickstart.py"
        "$python" -I tests/test_registration.py
        "$python" -I tests/check_wheel.py "$tmp/quickstart.py" "$resolution"
    done
done
