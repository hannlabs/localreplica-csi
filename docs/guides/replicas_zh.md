# 每卷副本数与全局默认值

`replicas` 表示**包含主卷的总份数**：1 为仅主卷，2 为一主一从，3 为一主两从。支持 1..64 份，实际不能超过可用的不同存储节点数。默认 2 份。只有两台存储节点时，申请 3 份会明确报节点不足，不会把多个副本放在同一台机器或静默降级。

## 配置优先级

1. PVC annotation `localreplica.hann.in/replicas`。
2. StorageClass 的 `parameters.replicas`，用于为一类卷提供默认值。
3. controller 环境变量 `LOCALREPLICA_DEFAULT_REPLICAS`，全局默认值为 `2`。

每个 PVC 独立解析并固定自己的副本策略，改变全局默认只影响新建卷。不同 controller 实例应配置相同的全局默认。副本数在卷创建时确定；当前不支持修改已绑定 PVC 的 annotation 来在线增减副本，也不修改既有 PV 的拓扑。已绑定卷改 annotation 不会迁移数据；重新调用 CreateVolume 时会拒绝与原请求不一致的配置。

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: database
  annotations:
    localreplica.hann.in/replicas: "3"
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: localreplica-csi
  resources:
    requests:
      storage: 10Gi
```

另一个 PVC 可将同一 annotation 设为 `1` 或 `2`。设为 1 时关闭该卷的自动接管，即使 StorageClass 设置了 `failover: automatic`，因为此卷没有从节点可供接管。

controller Deployment 的全局默认值：

```yaml
env:
- name: LOCALREPLICA_DEFAULT_REPLICAS
  value: "2"
```

provisioner sidecar 必须加 `--extra-create-metadata`，将 PVC namespace/name/UID 传给 CSI。CSI 通过 Kubernetes API 读取该 PVC annotation，并核对 UID；无法读取时返回错误，不跳过覆盖配置。仓库安装模板已包含此参数及读取 PVC 的 RBAC。使用默认安装渲染时，StorageClass 不固定 `replicas`，因此会继承全局默认；显式填写 `parameters.replicas` 会优先于全局默认。

离线渲染支持 `--replicas 3`，它设置 controller 的全局默认值。默认现在为 2；2 份及以上需要提供 `--tls-directory`，仅主卷的隔离测试可显式使用 `--replicas 1`。

## PV 与存储身份

动态创建 PV 的 CSI `volumeAttributes.replicas` 保存实际总份数；PVC 和 PV 一一绑定，因此每个 PV 有独立的副本策略。LocalReplicaVolume.spec 保存实际成员：`node_id` 为主节点，`replica` 为第一个从节点，`additional_replicas` 为其余从节点。保留原字段以允许已有双副本卷读取旧记录。

PV/PVC annotations 展示 `replica-count`、`replica-nodes` 与各节点 `replica-statuses`。这些是观测结果，不是修改副本数的控制入口。不能通过直接改已创建 PV 的 `volumeAttributes` 修改副本数；Kubernetes PV 的 CSI source 也不是可变的配置接口。手工导入静态 PV 不会自动创建后端数据，仍需准备匹配的 LocalReplicaVolume 和数据布局。

## 放置、复制与故障恢复

每个从节点必须与主节点及其他从节点不同，处于 Ready、有节点身份公钥证书，并在请求允许的拓扑范围内。应只为安装了 CSI agent 的节点提供证书及 allowedTopologies；显式 `hann.in/localreplica=false` 的节点不参与新放置。

主节点每轮固定一个不可变完整恢复点，最多 4 个发送线程并发复制到从节点；每个 agent 同时最多 2 个卷复制任务。所有本轮线程退出后，只要至少一个从节点完成校验和持久化确认，就释放本轮 pin，并允许生成下一恢复点。失败节点下轮重试，重新连接后可接收新的完整镜像清单并追赶；它不要求其他从节点等待同一个旧恢复点。全部目标失败则保留持久 pin，重启或重试仍传同一完整恢复点。

这是异步复制。成功向一个从节点交付不代表所有请求副本都已同步，更不代表每次本地写入都持久化到远端。每个从节点的状态和恢复点独立观测；复制失败、超时、落后需要看相应告警。

主节点超过 NotReady/Unknown 超时并且 writer Lease 过期时，从 Ready、拓扑允许、当前 epoch、恢复点完整且未过期的候选中选择 checkpoint sequence 最大的一个；序列相同时按节点名稳定选择。交接事务开始后固定目标，避免不同控制器提升不同节点。重建尚未全部完成时，如果新主再次故障，已有合格的新 epoch 从节点仍可接管。每轮仅提升一个新主、epoch 加一，保留相同 PVC/PV/handle 和成员数量；其他从节点和旧主都从新主重建到新 epoch。不自动回切。

完整副本年龄上限仍适用。没有合格目标时等待并报告原因，不把半成品或未知 epoch 用于恢复。NotReady + Lease 仍是协作式停写，不能证明物理隔离，详见[接管指南](failover_zh.md)。

删除卷时，等待所有已分配从节点报告 Deleted 后才释放保护 finalizer。离线从节点会阻止最终完成数据删除，不能提前宣称数据已全部清理。

## 监控与验证

- `localreplica_volume_replica_count_desired`：包含主卷的目标总份数。
- `localreplica_volume_replica_count_synced`：当前 epoch 的 Synced 从节点数量，不含主卷。
- `localreplica_follower_state`、`localreplica_follower_checkpoint_timestamp_seconds`、`localreplica_follower_checkpoint_sequence`、`localreplica_follower_writer_epoch`：通过 `replica_node` 区分各个从节点。
- 原聚合恢复点年龄指标取最旧从节点，缺失状态按未知处理；不会用最快从节点掩盖其他副本的落后。
- `LocalReplicaRedundancyDegraded`：Synced 从节点少于请求数量减一，持续 5 分钟告警；每副本年龄和状态指标用于定位。

测试覆盖全局默认、StorageClass/PVC 覆盖及错误值、不同 PVC 独立策略、节点不足、真实 mTLS 一主两从复制、单从断线时健康从继续前进、重新连接追赶、全部失败保留 pin、从额外副本接管、成员及凭据更新、所有从节点删除前不释放保护。完整多节点 Kubernetes VM 验收仍需对应集群环境；本地测试不等于当前线上已经升级。
