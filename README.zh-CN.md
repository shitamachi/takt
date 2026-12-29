# Takt

[English](README.md) · [快速开始](docs/quickstart.md#中文快速开始) · [架构](docs/architecture.md) · [基准](docs/benchmarks.md)

Takt 是面向高密度周期调度和事务作业的 Rust 引擎。可嵌入 Tokio 程序，也可部署为单机服务或三节点复制集群。Worker 通过双向流声明处理能力和可用额度。调度端先提交租约再派发，切主后拒绝失效的迟到完成。

## 本地运行

```sh
cargo run --locked -p takt --example embedded
make release
cargo build --release --locked -p takt-cli
target/release/taktd
```

浏览器打开[本机控制台](http://127.0.0.1:7234)，另开终端运行 `target/release/takt-cli inspect`。构建前端需要 Node 24 和 pnpm 12，运行时只需发布二进制。无前端环境可直接运行 `cargo run --locked -p taktd`。Rust 版本见 [工具链配置](rust-toolchain.toml)。

| 部署方式 | 工作方式 | 入口 |
| --- | --- | --- |
| 嵌入式 Rust | 进程内通信、本地持久化、显式关闭 | [嵌入指南](docs/embedded-rust.md) |
| 单机 | 分段二进制 WAL、CRC32C、组提交、流式 Zstd 快照 | [快速开始](docs/quickstart.md) |
| 单分片 HA | 三个 OpenRaft 投票节点、独立磁盘、按活跃租约恢复 | [高可用验收](docs/phase2a.md) |
| Multi-Raft | 0 号元数据组、1 至 N 号数据组、分布式资源池归属 | [Kubernetes 部署](deploy/kubernetes/README.md)与[扩展性实测](docs/phase2b.md) |

- Monitor 支持固定周期、完成驱动和策略驱动，保留进度、分类、退避与停放状态。
- Job 支持幂等提交、互斥准入、回执、失败确认、配额和同分片原子派生。
- [Rust SDK](crates/takt) 和 [Go SDK](docs/go-sdk.md) 自动跟随 Leader 变化。资源治理支持并发、速率、熔断和同归属资源的原子申请。
- 控制台涵盖集群、Monitor、Job 与回执、Governor 和 Worker。默认只读，变更需要控制凭证。管理端口应限制访问。监控接入见 [Prometheus 和 Grafana](observability/README.md)。

在本地 Apple 芯片主机上，333,673 个策略驱动 Monitor 的存储基准实测常驻内存 117.98 MiB，含 10,000 条尾日志的冷恢复耗时 0.204 秒。三进程、16 数据分片下，查询 200 条 Monitor 元数据耗时 0.652 ms。测量条件和复现命令见[基准报告](docs/benchmarks.md)与 [Phase 3 验收报告](docs/phase3.md)。

[设计 RFC](docs/rfc) · [协议](proto/takt/v1/takt.proto) · [工程规范](AGENTS.md) · [Apache-2.0](LICENSE-APACHE) 或 [MIT](LICENSE-MIT) 双许可
