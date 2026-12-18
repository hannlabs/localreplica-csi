# 同一 PVC 的节点超时接管

自动接管只依赖 Kubernetes 节点状态与写 Lease，不需要云 API、云凭据或外部关机程序。默认不启用；启用后，主节点的 Ready 条件持续为 False（NotReady）或 Unknown 达到配置时间，控制器便放弃旧主，在副本节点恢复原 PVC。

## 接管条件

- `nodeNotReadyTimeoutSeconds` 默认 **300 秒**，范围 10..86400 秒；从 Kubernetes Ready 条件的 `lastTransitionTime` 开始计算。
- 在提交放弃旧主的 Lease 事务前恢复 Ready，取消接管等待；再次异常按新的 lastTransitionTime 重新计时。False 与 Unknown 互相转换时，按 Kubernetes 新的转换时间保守重新计时。
- 节点没有 Ready 条件、转换时间缺失或位于未来时，不直接接管。节点对象被删除需要人工处理。
- 目标副本节点必须 Ready，PV 和工作负载的节点约束必须允许目标；副本必须有完整恢复点，身份与 epoch 匹配。
- 旧主的 writer Lease 也必须过期，再加 `maxClockSkewSeconds` 裕量；只有节点 NotReady、但旧主仍持续续租时不会接管。
- 恢复点年龄不得超过 `maxCheckpointAgeSeconds`，默认 **900 秒**。它应大于节点超时、租约裕量和复制延迟；设置过小会导致副本在等待期间过期，接管被阻止。

控制器以 Kubernetes Ready 条件判断异常，API 读取失败不会被当作节点故障。多个控制器重复调谐时，通过 CR/Lease resourceVersion CAS 协调，旧快照不能覆盖新事务。

## 三个阶段

1. **稳定身份恢复**：PVC UID、PV UID、CSI volumeHandle 和 LocalReplicaVolume UID 保持不变，writer_epoch 严格加一。Stage/Publish 均检查当前归属；旧节点不能重新挂载已交接的写分支。
2. **节点放弃与交接**：连续 NotReady/Unknown 达到超时，先记录包含 Node UID、故障起始时间和 source epoch 的 Abandoning 事务，再通过 CAS 将旧 writer Lease 改为撤销令牌。接收端撤销旧复制权限、排空传输并报告 Frozen；控制器随后提升副本。提交撤租后即使旧节点恢复 Ready，仍完成既定交接，避免在两个写主之间来回切换。
3. **工作负载与副本重建**：更新归属后，控制器只删除旧节点上属于该 PVC、由 ReplicaSet/StatefulSet 管理的单 PVC Pod，删除带 UID/resourceVersion 前置条件，由原工作负载控制器创建替代 Pod。旧主返回后停止争夺主权，将旧分支隔离到 `volumes/<id>.retired-epoch-N`，从新主接收新的 `replicas/<id>-epoch-N`。不自动回切。

状态路径为 WaitingForNode → Abandoning → Freezing → Recovering → Rebuilding → Complete。撤租后、归属提交前或提交后重启控制器，都按持久事务继续；不会因重试重复提升 epoch。恢复后尚无新完整副本时为 Rebuilding，确认当前 epoch 的所有请求副本后为 Complete。

裸 Pod、多 PVC 应用、多个工作负载控制器共享同一 PVC，以及固定在旧节点的调度约束需要人工处理。不会修改应用 finalizer 或给整个节点添加 out-of-service taint。

## 配置

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: localreplica-auto
provisioner: localreplica.csi.hann.in
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Retain
parameters:
  replicas: "2"
  replicaIntervalSeconds: "30"
  failover: automatic
  dataLossAcknowledgement: rollback-to-complete-replica
  nodeNotReadyTimeoutSeconds: "300"
  writerLeaseSeconds: "30"
  maxClockSkewSeconds: "5"
  maxCheckpointAgeSeconds: "900"
```

安装渲染可使用 `--replicas 2 --automatic-failover --node-not-ready-timeout-seconds 300 --tls-directory /secure/tls`。TLS 目录仍用于节点之间的复制认证，不包含云账户凭据。渲染器会按节点超时选择至少 900 秒的恢复点年龄上限。若 `--tls-directory` 同时包含 `webhook.pem`/`webhook.key`（或通过 `--webhook-tls-secret` 与 `--webhook-cert-manager-ca` 指定 cert-manager 证书），渲染器会自动启用 `localreplica-controller` 内置的 Pod 主节点放置 Mutating Admission Webhook（`failurePolicy: Ignore`，排除 `kube-system`、`kube-public`、`kube-node-lease`、`localreplica-system` 与 `localreplica` 命名空间），在主节点健康可调度时为挂载已绑定 LocalReplica PVC（兼容存量双节点不可变 PV 与新建 PV）的 Pod 注入指向当前 `spec.node_id` 的节点亲和，避免重建 Pod 因从节点空闲资源更高而误落从节点报 `wrong node`；控制器对账同时在重启窗口提供兜底，优雅驱逐误落非主节点且卡在未就绪/未挂载的单 PVC 工作负载 Pod。

新自动卷的 PV 包含主、副两个节点拓扑；副本节点必须在 CSI 请求允许的 requisite 范围内。不要使用 provisioner 的 `--strict-topology` 将请求限制为单一节点。已有 PV 如果不允许副节点，报告 `pv_topology_blocks_replica`，不会自动修改 nodeAffinity。既有人工卷也不会自动升级为自动策略，需迁移到新的 StorageClass/PVC。

## 停写保护、`NeedsRemount` 自愈与一致性边界

节点在向 Kubernetes API 续租之前，使用 CLOCK_BOOTTIME 计算本地截止时间；API 返回不会延长原截止时间。`WriterLease` 明确区分显式围栏撤销（API Lease 被置为 `fenced:<epoch>`、epoch 推进、`request_writer_fence`）与控制面短暂抖动导致的续租暂不可用：
- 一旦显式围栏撤销，NBD 导出器立即断开关闭 socket 自封禁；
- 若仅是续租暂未到达或剩余租约不足安全余量（默认 2 秒），导出器在低于内核 `NBD_SET_TIMEOUT`（300 秒）的有界挂起窗口（默认 240 秒）内暂停读取/执行新 NBD 请求与变更型控制命令，期间**零底层磁盘读写与控制元数据写入**；控制面恢复且续租成功后无缝继续服务，避免误杀 NBD socket 触发 `ext4` 不可逆 shutdown；若超挂起上限仍未续租成功或写入落盘期间跨过租约截止线，立即自封禁失败关闭。
- 若因节点 DaemonSet 重启或超长断联进入 `NeedsRemount` 且主节点保持 `Ready`、无切主/删除/退役，控制器会带 `uid`/`resourceVersion` 前置条件与退避去重优雅删除运行在主节点上的单 PVC 托管 Pod；当所有已挂载 publication 归零后，`NodeStageVolume`（以及 kubelet 复用旧全局挂载而跳过 Stage 直接调用的 `NodePublishVolume`）原地安全卸载旧全局挂载、回收退出 worker、校验 `io-health == 0` 并重新挂载 `ext4`（若 `io-health != 0` 则转入 `RecoveryRequired` 拒绝自动重挂）。

节点恢复通信后读取当前归属，已被放弃的 epoch 不能续租或 Publish。

这些是**协作式停写和逻辑交接，不是物理隔离**。NotReady 加超时不能证明旧主已经停止：进程/内核暂停、长时间在途 I/O 或不遵守租约的旧版本仍可能在新主接管后写旧磁盘。删除 Kubernetes Pod 对象也不意味着断网节点上的进程立即退出。此模式优先保障超时后恢复服务，不承诺任意网络分区下绝无双写。

复制仍然异步，接管可能丢失最后完整恢复点之后的写入。旧分支与新分支不合并；旧节点若残留 kernel mount，需等 kubelet 清理旧 Pod 和挂载，必要时重启该节点，再重建副本。隔离数据和旧 epoch 恢复点保留供核验，清理需人工确认；多次接管应关注空间告警。

## 状态、监控与验证

LocalReplicaVolume.status 包含接管阶段、原因、放弃节点的 UID、故障起始时间、handoff ID 和 source epoch。自动事务使用 `node_abandonment_accepted`，不伪装成人工物理隔离确认；默认人工新 PVC 恢复仍保留显式隔离/回滚确认流程。

PV/PVC annotations 展示主、副节点、replica-phase、checkpoint-sequence、writer-epoch 和 failover-phase。metrics 包含 writer epoch、failover state、恢复点序列与起始时间。WaitingForNode/Abandoning/Freezing/Recovering/Blocked 持续 5 分钟触发 critical；Rebuilding 持续 10 分钟触发 warning。节点超时配置大于 5 分钟时，应按策略调整该等待告警阈值。

本地集成测试覆盖短暂 NotReady、Ready 恢复后重新计时、持续异常后交接、过期/续租 Lease 竞争、冻结门槛、控制器重启、同一 PVC 多次接管和旧节点 Stage/Publish 拒绝。真实 qcow2 文件测试验证回滚、旧分支保留和重建。

CI 的 `failover` 双 QEMU 场景保留旧 VM 运行，仅断开其虚拟网卡：短暂异常不迁移，持续异常到达超时后自动接管；验证同一 PVC/PV/volumeHandle 与文件校验和，并在旧 VM 返回后检查副本重建。场景代码存在不代表当前构建已通过，以实际 report.json 和 Actions 结果为准。

多个从节点时，接管会选择合格候选中最新的完整恢复点，并在事务开始后固定目标；所有成员从新主重建到新 epoch。详见[多副本配置](replicas_zh.md)。
