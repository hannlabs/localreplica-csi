# 变更记录

## Unreleased

- 新增分离的 GitHub Actions 测试与发布 workflow：PR/merge queue 运行 Rust、文档、规则和三类隔离 VM E2E；发布 workflow 只在 master/tag 测试成功后发布镜像。



- qcow2-rs 改为固定官方 0.1.6 依赖，通过 patch-crate 0.1.13 应用本地补丁；构建前生成源码，不再维护完整 vendor 副本。

LocalReplica CSI 尚未发布，当前只维护一套接口、配置和数据格式。

- 提供本地 qcow2/NBD I/O、异步快照双副本和受控恢复。
- 提供 Kubernetes CSI、卷 CRD、节点服务、安装渲染及 PVC/Pod 示例。
- 提供 Prometheus metrics、29 条告警规则、15 组告警场景和 Grafana 仪表盘。
- 按存储引擎、节点 I/O、复制、Kubernetes 四个职责组织源码。
- 提供卷提交恢复、空间预留、错误隔离和监控回归，以及隔离 VM 验收工具。

尚未完成的工作和发布门槛见[路线图](docs/roadmap_zh.md)。
