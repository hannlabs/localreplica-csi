# Metrics、监控与告警

LocalReplica controller 与 node agent 各自提供 Prometheus `/metrics`。采集与 HTTP 服务独立于数据面，默认安装模板启用端点；Prometheus Operator 资源由渲染开关选择，普通安装不依赖监控 CRD。

## 安装与抓取

在仓库根目录构建与镜像相同版本的二进制，渲染安装资源：

```sh
cargo patch-crate
cargo build --release --locked
python3 deploy/render.py --binary target/release/localreplica-csi \
  --image YOUR_REGISTRY/localreplica-csi:VERSION --monitoring > install.json
```

双副本仍需原有 `--replicas 2 --tls-directory ...`，见[安装指南](kubernetes_zh.md)。渲染不会连接集群。将结果应用到预期集群后，确认 Prometheus 的 ServiceMonitor/namespace 和 rule selectors 能选中 `localreplica-system` 内资源；不能只看对象已经创建。

- node：`0.0.0.0:9808`；controller：`0.0.0.0:9809`，部署环境变量 `LOCALREPLICA_METRICS_LISTEN` 可修改。
- metrics Service 分别为 `localreplica-node-metrics`、`localreplica-controller-metrics`，端口名均为 `metrics`。
- CLI 诊断命令不启动 metrics。直接运行服务角色时，未设置环境变量则不监听。
- [ServiceMonitor](../../deploy/monitoring/service-monitor.yaml)按 Service 标签发现，目标 job 为 `localreplica-node` 或 `localreplica-controller`，并保留 `kubernetes_node` 和 namespace。
- 无 Operator 时使用[普通 scrape job](../../deploy/monitoring/scrape-config.yaml)，将[规则文件](../../deploy/monitoring/alerts.yaml)加入 Prometheus `rule_files`。发现所需 Kubernetes RBAC 沿用 Prometheus 的采集身份。
- 多集群汇聚时，为序列保留一致的 `cluster` 标签；告警按 cluster/namespace/node/volume 匹配，不跨集群关联副本。

HTTP 端点无身份认证，只提供指标。node 使用 hostNetwork，因此端口也可能通过节点地址访问；应通过网络策略/防火墙将其限制在可信采集网络，不能暴露到公网。业务标签不包含错误字符串、证书或私钥。

[Grafana 仪表盘](../../deploy/monitoring/dashboard.json)可以直接导入，选择 Prometheus 数据源；不自动修改现有 Grafana 或通知路由。通知使用现有 Alertmanager 配置，规则中的 `component="localreplica-csi"` 和 `severity` 可用于路由。安装规则不等于外部通知链路已经验证。

## 指标语义

| 指标 | 含义 |
| --- | --- |
| `localreplica_build_info` | 当前服务角色与版本，用于发现兜底 |
| `localreplica_metrics_collection_success` / `localreplica_metrics_last_success_timestamp_seconds` | 最近独立采集是否成功及成功时间；HTTP 可用不代表状态新鲜 |
| `localreplica_reconcile_last_success_timestamp_seconds` | 最近完整且无所记录错误的 node 协调循环完成时间 |
| `localreplica_volume_state` / `localreplica_local_volume_state` | Kubernetes 观察状态与 node SQLite 记录的本地阶段 |
| `localreplica_node_metrics_expected` | Controller 期望承载主卷或副本的节点，用于发现单个节点 metrics 消失 |
| `localreplica_volume_replica_required` | 需要远端保护的卷；单副本、删除中与已退休的卷不进入副本年龄告警 |
| `localreplica_volume_replica_checkpoint_timestamp_seconds` | 接收端最后完整提交恢复点的**生成时间**；0 表示未知 |
| `localreplica_volume_replica_checkpoint_sequence` | 最后完整副本的序号，不是心跳或 ACK 次数 |
| `localreplica_filesystem_available_bytes` / `size_bytes` / `reserved_bytes` | 数据目录所在文件系统可用、总量，以及尚未实际分配的进程内预留 |
| `localreplica_filesystem_free_inodes` / `inodes` | 数据文件系统 inode 可用与总量 |
| `localreplica_local_volume_collection_success` | 单卷只读布局采集是否成功；坏卷不会使其余卷指标消失 |
| `localreplica_local_volume_layer_files` / `unreferenced_layer_bytes` | 镜像数量及未被所读清单引用的逻辑字节估计；不是删除授权 |
| `localreplica_local_volume_transfer_pending` | 存在持久化的在途传输 pin |
| `localreplica_replication_job_state` / `retry_attempts` | 持久化任务阶段及连续失败次数 |
| `localreplica_operation_duration_seconds` | 操作耗时直方图，包含失败；标签 operation，见下文 |
| `localreplica_operation_inflight` / `localreplica_operation_oldest_inflight_seconds` | 在途操作数量与最长等待时间；即使没有完成样本也能发现 I/O 卡死 |
| `localreplica_operation_errors_total` | 进程生命周期内操作错误计数 |
| `localreplica_replication_sent_bytes_total` / `received_bytes_total` | 实际传输载荷字节，重传也计入；不包含 TLS/协议开销 |
| `localreplica_nbd_read_bytes_total` / `written_bytes_total` | 成功请求的逻辑字节；written 包含清零 |
| `localreplica_nbd_unexpected_exits_total` | 已运行 NBD 会话的非受控结束；进程突然被杀无法在退出后记计数，靠发现与状态告警覆盖 |
| `localreplica_space_rejections_total` / `localreplica_gc_reclaimed_bytes_total` | 空间预检拒绝次数及成功 GC 删除的文件逻辑字节 |

operation 包括 `nbd_read/write/flush/zero/other`、离线 `snapshot/compact/gc`、在线 `online_snapshot/online_compact/online_rolling/online_ack`、`replication_send/replication_receive` 和 `reconcile`。在线快照和离线快照分别记录；滚动封存走 online_rolling，不要求出现离线 snapshot 样本。只读 CLI 写入不计入 NBD 请求指标。

计数器按进程重启归零，使用 `rate`/`increase`。操作指标按进程聚合，不带每卷标签；卷指标来自定期完整快照，卷删除后不会永久保留序列。接收端扫描、快照、合并或 GC 的操作计数可能嵌套，不能将所有 operation 求和解释为独立任务总数。

## 恢复点年龄

新恢复点的 `checkpoint_created_at` 随镜像清单持久化并传给接收端，重试、重新抓取、重启或 ACK 不更新这个时间。副本状态公开它，controller metrics 使用该值，年龄为 `time() - checkpoint timestamp`。

卷清单必须包含当前格式的恢复点时间字段；0 表示尚无已知完整恢复点。**不以文件 mtime 或当前时间伪造恢复点年龄。** 未取得完整副本时触发未知时间告警。各角色、CRD、规则和仪表盘使用同一版本。

采集 node 布局只读取元数据、不计算镜像哈希、不取得卷锁，也不会清理文件。因此未引用字节只是并发观察下的估计，不能证明数据损坏或决定 GC。无法读取完整清单时报告该卷 collection_success=0。存在并发提交时短暂采集失败可能正常，告警有持续时间窗口。

## 告警默认值与处置

[32 条规则](../../deploy/monitoring/alerts.yaml)使用 `for` 降低短暂抖动的噪声。默认副本周期为 30 秒，年龄阈值应按可接受回滚范围调整；修改复制周期不会自动放宽告警。

| 场景 | 默认触发 | 处置 |
| --- | --- | --- |
| 目标抓取失败 | 连续 2 分钟 | 查 Pod、节点和采集链路 |
| 一类目标全部消失 | 5 分钟无样本，再持续 1 分钟 | 查发现、selectors 和部署，不将缺数据视为健康 |
| 承载数据的单个节点指标消失 | Controller 期望节点无对应 build_info，持续 5 分钟 | 查 agent 与发现标签 `kubernetes_node` |
| 采集陈旧 / 协调停滞 | 采集成功时间超过 2 分钟 / 协调成功超过 3 分钟，再持续 2 分钟 | 查 API、磁盘和阻塞操作；HTTP 仍活着也会告警 |
| 卷需恢复或重挂载 | 连续 2 分钟 | 区分 NeedsRemount 与 RecoveryRequired，按[恢复指南](recovery_zh.md)处理 |
| 无观察状态 | 连续 10 分钟 | 查卷初始化与 node 协调 |
| 副本时间未知 | 连续 5 分钟 | 查首次复制、恢复点及 CRD 状态 |
| 完整恢复点过旧 | 5 分钟 warning，30 分钟 critical，分别持续 2/1 分钟 | 查复制失败与实际回滚暴露；不要清 pin 来消告警 |
| 时间来自未来 | 超过采集时钟 5 分钟，持续 2 分钟 | 修复时钟同步，年龄暂不可依赖 |
| 空间不足 | 可用比例低于 15% warning；低于 5% 或扣预留后不足 64 MiB critical | 安全释放空间；固定恢复点不作为可随意清理对象 |
| inode 不足 / 空间预检拒绝 | inode 低于 5% / 10 分钟内出现拒绝 | 查文件数量与临时产物 |
| NBD 错误 / exporter 意外退出 | 5 分钟内出现错误，无额外 for | 查日志，判断是否需要显式回退；参数错误也计入 NBD 请求错误 |
| 复制/维护反复失败 | 10 分钟至少 3 次，再持续 2 分钟 | 查网络、身份、空间和提交记录 |
| I/O 卡死 | 在途 NBD 请求超过 2 分钟，再持续 1 分钟 | HTTP 和采集仍健康时也告警，查磁盘和内核状态 |
| I/O 延迟 | p99 超过 1 秒，持续 10 分钟 | 查本地磁盘与维护竞争 |
| 层积压 / 删除等待 | 超过 48 层 / 删除请求持续 15 分钟 | 查 pin、历史引用、合并、双端清理与 finalizer |

DaemonSet 和 Deployment 可用性告警依赖 kube-state-metrics，用于覆盖没有任何卷时的节点服务缺失；其库存本身消失也有 warning。即使未安装 kube-state-metrics，metrics 端点仍可用，但告警会提示该兜底缺失。

Prometheus/Alertmanager 自己完全停机后无法可靠给自己发通知；平台需要独立的 watchdog/dead-man 通知链路。这里没有把一个永真告警伪称为已送达的外部兜底。

## 验证

```sh
cargo test --locked
python3 tools/check-docs.py
promtool check rules deploy/monitoring/alerts.yaml
promtool test rules deploy/monitoring/alerts.test.yaml
```

已使用 promtool 2.53.3 校验规则及场景。测试包含真实回环 HTTP、分段请求、指标格式、缓存新鲜度、必需清单字段验证、重试不刷新时间、损坏布局隔离、锁争用，以及 17 组 PromQL 触发/恢复场景。规则遵循 [Prometheus 告警规则](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/)；[promtool 规则测试](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/)用于验证实际表达式，不只是 YAML 解析。

自动接管新增 writer epoch、failover phase、接管恢复点序列和起始时间；PV/PVC annotation 同步主副位置及恢复点。`LocalReplicaFailoverBlocked` 在接管等待 5 分钟后 critical，`LocalReplicaReplicaRebuildPending` 在新副本重建等待 10 分钟后 warning。排查与超时交接语义见[接管指南](failover_zh.md)。

多副本增加 desired/synced 数量、每从节点的状态与恢复点指标，并提供 `LocalReplicaRedundancyDegraded` 告警；字段语义见[副本配置](replicas_zh.md)。
