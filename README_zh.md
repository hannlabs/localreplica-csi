# LocalReplica CSI

[English](README.md) | 简体中文

Kubernetes CSI storage with local I/O and asynchronous snapshot replication.

面向 Linux Kubernetes 的本地存储组件：业务读写本机 qcow2 块设备，后台将完整快照异步复制到其他存储节点；主节点故障后，可从最后完整副本受控恢复。

**当前阶段：开发验证，尚未发布或生产就绪。** 接管允许回滚已确认但未复制的写入，需要操作者确认旧主已隔离。复制周期不等于最大数据损失时间。

## 从这里开始

- [安装与使用](docs/guides/kubernetes_zh.md)：节点条件、部署、双副本、故障恢复。
- [监控与告警](docs/guides/monitoring_zh.md)：指标、抓取配置、仪表盘与必要兜底。
- [架构](docs/architecture_zh.md)：组件职责、状态归属、数据流与失败语义。
- [能力与限制](docs/status_zh.md)：已实现范围及对应验收证据。
- [开发指南](CONTRIBUTING_zh.md)：构建、源码导航与验证。
- [文档索引](docs/README_zh.md)：操作手册、协议参考和测试环境。
- [变更记录](CHANGELOG_zh.md)：结构与行为的版本变更。

## 工作方式

```text
PVC → CSI Controller → LocalReplicaVolume（Kubernetes 期望状态）
                             ↓
                       Node agent
                             ↓
Pod → ext4 → Linux NBD → 本地活动 qcow2
                             ↓ 周期封存
                       不可变恢复点 ──异步 TLS──→ 另一节点完整副本
```

一个 `localreplica-csi` 二进制提供 controller、node agent 和诊断 CLI。Kubernetes 保存卷的期望位置、副本策略和恢复授权；节点保存镜像、提交记录和设备清单。普通 PVC 使用不需要串联内部 CLI。

支持 ext4、单节点写者、不同节点上的 1..64 份数据。卷容量遵循 PVC 请求及格式表示范围，不设 1 GiB 产品上限。全局默认 2 份（一主一从），支持 PVC annotation 和 StorageClass 覆盖；多副本必须配置节点身份，详见[副本配置](docs/guides/replicas_zh.md)。

## 本地构建

需要 Linux、Rust 1.94+、C 编译器、Git 和 `protoc`。首次执行 `cargo install patch-crate --version 0.1.13 --locked` 安装固定版本的准备工具；编译该工具可能需要 pkg-config 和 OpenSSL/D-Bus 开发库。Python 部署渲染需要 PyYAML。

```sh
cargo patch-crate
cargo build --locked
cargo run --locked -- demo /tmp/localreplica-demo-new
```

demo 在新目录内模拟两个卷，不挂载设备，不启动 Kubernetes。目录必须不存在。`cargo clean` 后需重新执行 `cargo patch-crate`；补丁维护详见依赖说明。测试与隔离 VM 验收见[开发指南](CONTRIBUTING_zh.md)。

## 项目结构

```text
src/
  engine/          卷布局、后端、持久提交、引用和空间预算
  node/            NBD 导出与本地在线控制接口
  replication/     检查点传输、授权接收与后台复制
  kubernetes/      CRD、CSI、协调循环与节点设备清单
  lib.rs           库入口与公开类型
  main.rs          进程角色和 CLI 分派
proto/             CSI 协议定义
patches/           应用于官方 crate 源码的本地补丁
deploy/           镜像与 Kubernetes 安装渲染
tests/            跨模块回归
tools/            隔离 VM 构建和验收工具
docs/             使用、设计、参考与验收证据索引
```

## 验证范围

当前回归覆盖卷提交恢复、复制、NBD 协议、空间预算和监控；告警通过 promtool 的规则场景验证。真实 NBD/ext4、单节点 CSI 与双节点故障场景由隔离 VM 工具复现，运行结果绑定具体二进制摘要。[测试入口](docs/testing/README_zh.md)

已提供 Prometheus metrics、可选抓取与告警规则和 Grafana 仪表盘；完整故障矩阵、长稳、密钥轮换与升级迁移仍待完成；已增加显式启用的同 PVC 自动接管、Kubernetes 节点超时交接、接管后副本重建、控制面短暂抖动期间的 NBD 有界零落盘挂起（租约过期后绝不执行底层磁盘 I/O）、`NeedsRemount` 自动闭环自愈与可选 fail-open 主节点放置 Mutating Admission Webhook，见[故障接管指南](docs/guides/failover_zh.md)；同步复制、RWX、S3 和在线扩容尚未提供。[路线图](docs/roadmap_zh.md)

## GitHub Actions 与镜像发布

Pull Request 与 merge queue 会运行 Rust/文档/Prometheus 检查，以及复用仓库 VM 脚本的单节点 CSI、双节点恢复和底层故障 E2E；全部通过后 PR 必需检查才通过。GitHub runner 使用 QEMU TCG，不要求 KVM；由于 runner 的宿主内核与本地不同，脚本会在 guest 中启动从 Ubuntu 包源取得的内核和模块。

推送 `master` 会发布 `ghcr.io/<owner>/localreplica-csi:master`；推送 `vMAJOR.MINOR.PATCH` 会发布版本 tag 和 `latest`。发布前同样运行全部 E2E。报告和串口日志以 7 天 Actions artifact 保存。详见 [CI 指南](docs/testing/ci_zh.md)。

## 许可证

LocalReplica 使用 [Apache-2.0](LICENSE)。第三方依赖及本地后端补丁见 [依赖说明](docs/dependencies_zh.md)。

## GitHub Actions 与镜像

测试与发布分属 `.github/workflows/tests.yml` 和 `.github/workflows/publish.yml`。Pull Request 与 merge queue 只运行前者，执行 Rust、文档、Prometheus 规则检查及隔离 VM E2E；PR 必需检查汇总要求全部通过。后者仅在对应的 master/tag push 测试 workflow 成功后发布，并 checkout 已测试的精确提交。

在 Publish images workflow 手动选择 `master` 并勾选 `confirm_publish`，可以跳过 E2E 先发布当前 master；普通 master 推送仍等待测试全部通过。当前容器构建需要 `libprotobuf-dev` 提供 CSI `.proto` imports；镜像推送失败时先检查 build 阶段的 protoc include 文件。推送 `master` 时发布 `ghcr.io/<owner>/localreplica-csi:master`；推送 `vMAJOR.MINOR.PATCH` 版本 tag 时发布对应 tag 和 `latest`。发布前同样要求 CI 与全部 E2E 通过。镜像支持 `linux/amd64` 和 `linux/arm64`，使用对应架构的原生 GitHub runner 构建，再合并多架构 manifest；CI 使用 QEMU TCG，不依赖 KVM。报告和串口日志作为短期 Actions artifact 保存。更详细的 workflow 说明见 [CI 指南](docs/testing/ci_zh.md)。
