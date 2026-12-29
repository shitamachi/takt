# Quickstart

Use the pinned Rust toolchain, Node 24 and pnpm 12 for the console, Go 1.25 or later for the Go SDK and Python 3 for the loopback demo. Run from the repository root. Download build dependencies before moving the release binary into an offline network.

## One process

```sh
make release
cargo build --release --locked -p takt-cli
target/release/taktd
```

The daemon uses `.data`, loopback gRPC port 7233 and HTTP port 7234. Open [the console](http://127.0.0.1:7234) or use another shell.

```sh
target/release/takt-cli inspect
curl -fsS http://127.0.0.1:7234/readyz
curl -fsS http://127.0.0.1:7234/api/v1/shards/1/summary
target/release/takt-cli snapshot
```

Use `cargo build --release --locked -p taktd --no-default-features` for a headless binary. The admin API and metrics remain available. Standalone users who need no listeners can [embed the library](embedded-rust.md).

## Three voters

Run `python3 docs/loopback.py --shards 1` for static HA, or use the following for Multi-Raft. Each process gets its own temporary volume. Ctrl-C closes the processes and deletes the demo data. Use a clean environment without conflicting `TAKT_*` overrides.

```sh
python3 docs/loopback.py --shards 16
```

Once voters have elected leaders, inspect from another terminal.

```sh
export TAKT_ENDPOINT=http://127.0.0.1:17231,http://127.0.0.1:17232,http://127.0.0.1:17233
target/release/takt-cli topology
target/release/takt-cli shard status --shard 1
target/release/takt-cli inspect --shard 1
curl -fsS http://127.0.0.1:17331/api/v1/cluster
```

Visit ports 17331 through 17333 to compare local projections. Shard 0 contains metadata in Multi-Raft. To use real disks and mTLS see [Kubernetes](../deploy/kubernetes/README.md). Keep the configured voter IDs, data directories, pool policies and shard count stable.

## Operator access and pagination

Loopback demos use plaintext. For remote use, configure gRPC mTLS and restrict the HTTP port to an authenticated TLS proxy or tunnel. The public and peer TLS tables each take `tls_ca`, `tls_cert` and `tls_key` file paths. Set distinct control and worker credentials via a secret manager. The daemon accepts `TAKT_CONTROL_TOKEN` and `TAKT_WORKER_TOKEN`. The CLI also reads the control credential and, for HTTPS endpoints, the three `TAKT_TLS_*` paths. Unconfigured gRPC roles have no bearer check. HTTP writes are disabled without a configured control credential.

- Select **Unlock Operator Actions** and enter the control credential. Each operation asks for confirmation. Lock or reload to clear it. The server checks each write. Read-only data is available without login.
- GET `/api/v1/shards/1/monitors?limit=50`, `jobs` or `requests`. Pass the returned `after` back unchanged with the same node, shard, filters and resource. A sparse filter can yield an empty page with a continuation. Stop at null. Receipt lookup uses `requests/{job_id}`.
- POST `/api/v1/shards/1/dispatch` with JSON `{"enabled":false}` to pause local grants. Other commands use empty POST bodies. Pause and resume require an idle monitor. Snapshot returns 202 and progress appears on the replica. A dispatch switch is local and can change on failover. On 409 check the indicated leader and reconcile before resubmitting.
- Drain targets the metadata leader in Multi-Raft. The change persists in membership. In static HA and standalone, connect to the target itself to quiesce its process. Use the [operations notes](../deploy/kubernetes/README.md) before draining.

## 中文快速开始

在仓库根目录执行 `make release` 和 `cargo build --release --locked -p takt-cli`。用 `target/release/taktd` 启动单机，然后访问 [控制台](http://127.0.0.1:7234)。另开终端执行 `target/release/takt-cli inspect`。默认目录为 `.data`，HTTP 写操作默认关闭。

用 `python3 docs/loopback.py --shards 1` 启动三节点单分片 HA，或把参数改为 16 验证 Multi-Raft。按上面的命令设置 `TAKT_ENDPOINT` 并查看拓扑。浏览器访问 17331 至 17333 端口。脚本退出会清除演示数据。生产环境请按[部署指南](../deploy/kubernetes/README.md)配置独立持久卷、双向 TLS 和私有管理通道。控制台只在内存保存操作凭证，刷新或点击 Lock 即清除。
