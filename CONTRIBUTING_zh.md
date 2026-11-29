# 开发指南

## 环境与构建

需要 Linux、Rust 1.94+、C 编译器与 protobuf 编译器 `protoc`。SQLite 使用 bundled 构建；qcow2-rs 使用官方 0.1.6 加仓库内 `.patch`，由 `patch-crate` 生成源码。首次安装 `cargo install patch-crate --version 0.1.13 --locked`；编译工具需要 Git、pkg-config 及 OpenSSL/D-Bus 开发库。部署渲染和 Kubernetes VM 工具需要 Python 3 与 PyYAML；VM 工具的其他依赖见[测试指南](docs/testing/README_zh.md)。

```sh
cargo patch-crate
cargo build --locked
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

生成源码位于 `target/patch/`；新 checkout 和 `cargo clean` 后先运行 `cargo patch-crate`。修改补丁后用 `cargo patch-crate --force` 重新生成，勿把生成目录当作补丁权威。Cargo 构建依赖已缓存时可加 `--offline`。常规 Rust 测试使用临时目录及用户态 Unix/TCP socket，不需要加载本机 NBD 或运行 Kubernetes；受限环境需允许测试创建 socket。真实设备与 Kubernetes 验收仅在隔离 VM 内进行。

## 源码导航

先读[架构](docs/architecture_zh.md)，再按改动选择入口：

| 改动 | 入口 | 重点回归 |
| --- | --- | --- |
| 镜像和布局提交 | `src/engine/volume.rs`、`durable.rs`、`backend.rs` | recovery、compaction、提交边界测试 |
| 引用、滚动恢复点和预算 | `src/engine/lifecycle.rs`、`rolling.rs`、`capacity.rs` | lifecycle、rolling、capacity |
| 块请求和在线控制 | `src/node/nbd.rs`、`control.rs` | nbd、backend 错误隔离；必要时 VM |
| 网络和复制重试 | `src/replication/` | transport、replica_service、双 VM |
| CSI、调度和恢复 | `src/kubernetes/` | agent/store 单测、真实 Kubernetes VM |
| 安装清单 | `deploy/`、`proto/` | 离线渲染检查，涉及挂载/权限时 VM |

`src/lib.rs` 是统一库入口，不放卷引擎实现；模块定位以职责目录为准。生成的 CSI 类型通过 `localreplica_csi::csi` 暴露，不手工编辑生成代码。

## 改动约定

数据路径修改需要验证中断后的可恢复性，不能只验证成功路径。项目尚未发布，接口或格式调整时同步源码、清单、文档和测试，不增加旧版本兼容层；不支持的 CSI 能力应明确拒绝。

修改进程内模块路径时，要同步检查子进程故障测试的 `--exact` 过滤器，避免测试子进程没有执行目标用例。移动文档时运行本地链接检查。

```sh
python3 tools/check-docs.py
```

修改公开行为时更新对应指南与 `docs/status_zh.md`，计划只写入路线图。验收报告必须保留实际构建摘要与范围，不能因源码改变而更新旧报告的摘要。

## 产物与验证记录

`target/`、Python bytecode、临时 VM 磁盘和测试私钥是生成产物，不进入源码包。验收报告与日志属于本地生成产物，不放入源码；每次运行使用独立输出目录和二进制摘要。

测试输出目录必须为新目录。已有真实集群与节点数据不用于本地验收；安装渲染不连接 Kubernetes。构建容器入口见 `deploy/Dockerfile`，安装操作见[使用指南](docs/guides/kubernetes_zh.md)。
