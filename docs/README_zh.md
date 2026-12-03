# 文档导航

[项目首页](../README_zh.md)介绍用途和入口；[能力与限制](status_zh.md)是当前实现状态的唯一汇总。架构描述现有机制，路线图描述尚未交付的工作，测试报告记录特定构建的历史证据。

## 使用与运维

| 文档 | 解决的问题 |
| --- | --- |
| [Kubernetes 安装与恢复](guides/kubernetes_zh.md) | 如何部署、配置双副本、创建 PVC、隔离旧主后恢复 |
| [监控与告警](guides/monitoring_zh.md) | metrics、Prometheus 抓取、Grafana 与告警处置 |
| [后端错误恢复](guides/recovery_zh.md) | 写入失败后如何回退到完整恢复点 |
| [LXC 环境](guides/lxc_zh.md) | 原生 LXC 的 NBD 设备与权限准备 |
| [CLI 参考](reference/cli_zh.md) | 服务角色、离线诊断与在线维护命令 |

## 设计与开发

- [架构](architecture_zh.md)：职责、状态归属、运行模型和数据安全约定。
- [开发指南](../CONTRIBUTING_zh.md)：源码导航、构建、测试和改动约定。
- [能力与限制](status_zh.md)：现状及其证据。
- [路线图](roadmap_zh.md)：剩余工作与完成条件。
- [依赖说明](dependencies_zh.md)：官方后端、本地补丁和修改边界。

## 存储机制参考

- [在线快照](reference/snapshots_zh.md)
- [链合并](reference/compaction_zh.md)
- [滚动恢复点与引用](reference/rolling-replication_zh.md)
- [检查点传输协议](reference/transport_zh.md)
- [后台复制服务](reference/replication-service_zh.md)

参考文档包含高级诊断命令。操作受管卷时，应通过其在线控制接口或 Kubernetes 生命周期管理，不能绕过正在运行的 agent 修改镜像。

## 测试与验收

- [测试环境与复现入口](testing/README_zh.md)
- [NBD/ext4 VM 验收](testing/vm_zh.md)
- [双 VM 故障场景](testing/faults_zh.md)

验收运行生成 JSON、串口日志和执行命令；这些是本地输出，不作为源码保存。测试证书、磁盘和临时运行目录不属于发布包。

- [同 PVC 故障接管、节点超时交接与副本重建](guides/failover_zh.md)

- [每卷副本数与全局默认值](guides/replicas_zh.md)
