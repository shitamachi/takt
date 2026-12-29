# Takt

[English](README.md) · [快速开始](docs/quickstart.md#中文快速开始) · [架构](docs/architecture.md) · [基准](docs/benchmarks.md) · [v0.1.1 发布验收](docs/v0.1.1.md)

Takt 是纯 Rust 实现的高密度持久化调度与资源治理分布式派发引擎。可嵌入 Tokio 应用零网络运行，也可部署为单机守护进程或 Multi-Raft 复制集群。Worker 通过双向 gRPC 流声明任务类型与并发额度；引擎先持久化租约再派发，切主后严格拒绝过期的迟到完成。

## 本地运行

```sh
cargo run --locked -p takt --example embedded
make release
cargo build --release --locked -p takt-cli
target/release/taktd
```

浏览器打开[本机控制台](http://127.0.0.1:7234)，另开终端运行 `target/release/takt-cli inspect`。前端构建依赖 Node 24 与 pnpm 12，发布二进制内置全部静态资源可完全离线运行。无前端环境可直接运行 `cargo run --locked -p taktd`。Rust 工具链版本见 [rust-toolchain.toml](rust-toolchain.toml)。

## 官方多语言 SDK

| 语言 | 包 / 目录 | 特点 | 文档 |
| --- | --- | --- | --- |
| Rust（远端轻量版） | [`takt-sdk`](sdks/rust) | 轻量远端 Client + Worker，零 Raft/Axum/存储依赖 | [Rust SDK](sdks/rust/README.md) |
| Rust（嵌入式 + 远端） | [`takt`](crates/takt) | 进程内 `EmbeddedEngine`，共享同一 `Handler` ABI 并重导出 `takt-sdk` | [嵌入指南](docs/embedded-rust.md) |
| Go | [`github.com/shitamachi/takt/sdks/go`](sdks/go) | 拓扑感知客户端、并发 Governor 上报、共享 Watch 双向流 Worker | [Go SDK](docs/go-sdk.md) |
| Python | [`takt-sdk`](sdks/python)（`import takt`） | 纯 Python `asyncio` + `grpcio` 异步客户端、资源治理与双向流 Worker | [Python SDK](docs/python-sdk.md) |

## 部署方式

| 部署方式 | 工作方式 | 入口 |
| --- | --- | --- |
| 嵌入式 Rust | 进程内通信、本地持久化、显式关闭 | [嵌入指南](docs/embedded-rust.md) |
| 单机 | 分段二进制 WAL、CRC32C、组提交、流式 Zstd 快照 | [快速开始](docs/quickstart.md) |
| 单分片 HA | 三个 OpenRaft 投票节点、独立磁盘、按活跃租约恢复 | [高可用验收](docs/phase2a.md) |
| Multi-Raft | 0 号元数据组、1 至 N 号数据组、分布式资源池归属 | [Kubernetes 部署](deploy/kubernetes/README.md)与[扩展性实测](docs/phase2b.md) |

- Monitor 支持固定周期、完成驱动与策略驱动，原地流转进度、分类、退避与停放状态而不产生历史运行墓碑。
- Job 支持幂等提交、互斥准入、回执保留、失败确认、窗口配额与同分片原子派生。
- Rust、Go、Python 三端 SDK 采用字节级一致的 XXH3-64 分片哈希，自动跟随 Leader 迁移并防止陈旧拓扑覆盖重定向。
- 内嵌控制台涵盖集群、Monitor、Job 与回执、Governor 和 Worker，默认只读且写操作需要控制令牌。监控规则与面板见 [Prometheus 和 Grafana](observability/README.md)。

在本地 Apple 芯片主机上，333,673 个策略驱动 Monitor 的存储基准实测常驻内存 117.95 MiB，120 QPS 逻辑 WAL 约 1.11 GiB/天，含 10,000 条尾日志的冷恢复耗时 0.22 秒；三进程 16 分片下查询 200 条 Monitor 元数据耗时 0.57 ms，吞吐扩展 4.23×。详见[基准报告](docs/benchmarks.md)、[Rust 质量复审](docs/rust-review.md)与 [Phase 3 验收报告](docs/phase3.md)。

[设计 RFC](docs/rfc) · [协议](crates/takt-proto/proto/takt/v1/takt.proto) · [工程规范](AGENTS.md) · [Apache-2.0](LICENSE-APACHE) 或 [MIT](LICENSE-MIT) 双许可
