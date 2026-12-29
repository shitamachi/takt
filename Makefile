export PATH := $(HOME)/go/bin:$(PATH)
.PHONY: generate generate-python python-check ui-build ui-check release
generate:
	protoc -I proto --go_out=sdks/go --go_opt=module=github.com/shitamachi/takt/sdks/go --go-grpc_out=sdks/go --go-grpc_opt=module=github.com/shitamachi/takt/sdks/go proto/takt/v1/takt.proto
generate-python:
	cd sdks/python && uv run python -m grpc_tools.protoc -I ../../proto --python_out=src --pyi_out=src --grpc_python_out=src ../../proto/takt/v1/takt.proto
python-check:
	cd sdks/python && uv run ruff check src tests && uv run mypy src && uv run pytest -v
ui-build:
	cd ui && pnpm install --frozen-lockfile && pnpm build
ui-check: ui-build
	cd ui && pnpm typecheck && pnpm lint && pnpm test
release: ui-build
	cargo build --release --locked -p taktd --features ui
