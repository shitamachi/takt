export PATH := $(HOME)/go/bin:$(PATH)
PROTO_ROOT := crates/takt-proto/proto
PROTO := $(PROTO_ROOT)/takt/v1/takt.proto
GO_OUT ?= sdks/go
PYTHON_OUT ?= src
GO_MODULE := github.com/shitamachi/takt/sdks/go

.PHONY: generate generate-python python-check ui-build ui-check release check-crates check-bindings verify-release
generate:
	protoc -I $(PROTO_ROOT) --go_out="$(GO_OUT)" --go_opt=module=$(GO_MODULE) --go-grpc_out="$(GO_OUT)" --go-grpc_opt=module=$(GO_MODULE) $(PROTO)
generate-python:
	cd sdks/python && uv run --locked python -m grpc_tools.protoc -I ../../$(PROTO_ROOT) --python_out="$(PYTHON_OUT)" --pyi_out="$(PYTHON_OUT)" --grpc_python_out="$(PYTHON_OUT)" ../../$(PROTO)
python-check:
	cd sdks/python && uv run --locked ruff check src tests examples && uv run --locked mypy src examples && uv run --locked pytest -v
ui-build:
	cd ui && pnpm install --frozen-lockfile && pnpm build
ui-check: ui-build
	cd ui && pnpm typecheck && pnpm lint && pnpm test
release: ui-build
	cargo build --release --locked -p taktd --features ui
check-crates:
	scripts/check-crates.sh
check-bindings:
	scripts/check-bindings.sh
verify-release:
	scripts/verify-release.sh
