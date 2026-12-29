export PATH := $(HOME)/go/bin:$(PATH)
.PHONY: generate
generate:
	protoc -I proto --go_out=sdks/go --go_opt=module=github.com/shitamachi/takt/sdks/go --go-grpc_out=sdks/go --go-grpc_opt=module=github.com/shitamachi/takt/sdks/go proto/takt/v1/takt.proto

.PHONY: ui-build ui-check release
ui-build:
	cd ui && pnpm install --frozen-lockfile && pnpm build
ui-check: ui-build
	cd ui && pnpm typecheck && pnpm lint && pnpm test
release: ui-build
	cargo build --release --locked -p taktd --features ui
