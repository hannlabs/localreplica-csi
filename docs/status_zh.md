# 能力与限制

LocalReplica CSI 当前处于开发验证阶段，尚未发布或生产就绪。本文统一描述当前能力；验证记录绑定具体构建，不能把历史通过视为每次修改后都已复验。

## 已实现

| 能力 | 实现范围 |
| --- | --- |
| Kubernetes 生命周期 | CSI Identity/Controller/Node、LocalReplicaVolume CRD、RBAC、安装渲染、WaitForFirstConsumer、Delete/Retain |
| 本地 I/O | ext4、Linux NBD、qcow2 活动层、多卷 agent、节点设备与挂载清单 |
| 快照与复制 | 外部 COW 快照、单 follower、mTLS、分块校验/续传、后台周期复制、确认后释放 pin |
| 同 PVC 自动接管 | 显式启用、节点连续 NotReady/Unknown 超时、Lease CAS、冻结恢复点、原 PVC/PV 身份、工作负载重建、新 epoch 副本重建；见[接管指南](guides/failover_zh.md) |
| 受控恢复 | 外部隔离确认、回滚确认、新 CSI 卷、epoch 提升幂等、旧卷退休与旧 PVC 拒绝 |
| 提交保护 | 镜像校验和 fsync、布局 intent 重放、提交失败后停写、引用 GC、失败标记与显式回退 |
| 空间与容量 | 按 PVC 请求创建、不设 1 GiB 产品上限；接收与合并共享进程内预算 |
| 服务重启 | 干净失效挂载报告 NeedsRemount，经 Pod 重建及 CSI 重挂载恢复；不确定活动层要求显式恢复 |

副本数支持 1 或 2，默认 1。在线合并和哈希可能长时间暂停对应卷；当前空间预算不是持久磁盘配额。内部快照功能不代表已实现 CSI VolumeSnapshot API。

## 可观测性

已接入 controller/node metrics、操作耗时与错误、恢复点生成时间、空间预留与卷状态；提供可选 ServiceMonitor、31 条告警规则及 Grafana 仪表盘。监控独立采集并暴露新鲜度，旧恢复点时间未知时告警。配置与限制见[监控指南](guides/monitoring_zh.md)。

监控逻辑与告警规则测试不替代真实设备及 Kubernetes 验收。

## 验证范围

Rust 回归覆盖布局提交边界、错误后停写、引用保护、复制中断重试、容量与监控。Prometheus 规则包含 16 组触发及恢复场景。

隔离 VM 工具提供以下验收流程：

| 入口 | 范围 |
| --- | --- |
| 单节点 CSI | 挂载中 agent 重启、3 GiB PVC、高文件偏移、重挂载、只读、Retain 与清理 |
| 双节点 Kubernetes | 网络分区时本地写、续传、隔离旧主、恢复点回滚、epoch 幂等及旧节点返回保护 |
| 双 VM 底层故障 | 源端 ENOSPC、接收端低空间预检、VM 突然断电后的数据校验和 fsck |

当前源码不附带 VM 运行报告；这些是可复现的场景，不代表当前构建已经逐项通过。验收时必须保存实际 report.json、构建摘要和日志。[复现入口](testing/README_zh.md)

## 尚未提供或证明

- RWX、多 follower、同步远端持久化、S3、在线扩容、CSI 快照/克隆 API。
- 任意网络分区下绝无双写的保证、透明恢复所有旧挂载、多 PVC 应用协调接管。
- 全组件高可用故障矩阵、密钥最小分发与轮换、端到端外部通知验证和升级/迁移契约。
- 后台短暂停写合并、有界维护延迟、限速、完整跨任务故障矩阵、72 小时多卷长稳。
- 任意硬件或应用上的零数据丢失、跨卷一致性或生产性能保证。

计划及完成条件见[路线图](roadmap_zh.md)。
