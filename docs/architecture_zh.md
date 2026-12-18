# 架构

LocalReplica 在主节点提供本地块 I/O，以不可变恢复点进行异步复制。Kubernetes 负责期望状态和生命周期，节点服务负责本地设备、镜像及数据提交。本文描述当前实现；未实现的改进集中在[路线图](roadmap_zh.md)。

## 服务与模块

```mermaid
flowchart LR
  PVC[PVC / Pod] --> CSI[CSI sidecars]
  CSI --> Controller[Controller]
  Controller --> CRD[LocalReplicaVolume]
  CRD --> Agent[Node agent]
  Pod[业务 ext4] --> NBD[Linux NBD]
  NBD --> Engine[本地卷引擎]
  Agent --> NBD
  Agent --> Runtime[复制调度]
  Runtime --> Control[本地控制 socket]
  Control --> Engine
  Runtime --> TLS[检查点 TLS 传输]
  TLS --> Follower[授权接收端 / 完整副本]
```

| 源码域 | 职责 | 主要入口 |
| --- | --- | --- |
| `engine` | 卷身份、qcow2 布局、提交重放、引用 GC 和空间预算 | `Volume`、`State`；`volume.rs`、`durable.rs`、`lifecycle.rs` |
| `node` | Linux NBD 导出和在线快照/确认/合并控制 | `nbd.rs`、`control.rs` |
| `replication` | 分块传输、mTLS 与卷级接收授权、重试和并发预算 | `transport.rs`、`replica.rs`、`replication_runtime.rs` |
| `kubernetes` | CRD、CSI RPC、协调、节点设备与发布清单 | `cluster.rs`、`driver.rs`、`agent.rs`、`store.rs` |

这些域在同一 Rust crate 中，未拆成独立服务。`lib.rs` 提供统一公开入口；域之间仍有协调依赖，例如复制运行时使用 Kubernetes 的策略与状态类型。目录边界不代表已实现严格单向依赖。

## 进程与并发

`localreplica-csi controller SOCKET` 提供 CSI Controller，使用 Kubernetes API 存取卷记录。默认安装一个 controller；CSI provisioner 使用 leader election，接管协调器通过持久节点放弃事务及 CR/Lease 的 resourceVersion CAS 支持重复调谐和控制器中途重启。

`localreplica-csi agent ROOT NODE SOCKET KUBELET_ROOT` 提供 CSI Node 和协调循环，持节点实例锁。Agent 管理操作经互斥锁串行化；各卷 NBD 会话在独立线程运行。网络发送在线程中执行，不在传输期间持有 Agent 管理锁。每卷一个发送任务、每节点最多两个发送任务；接收端按连接串行处理。

节点使用系统 `mkfs.ext4` 格式化文件系统。qcow2 读写、哈希、复制和 NBD 服务在进程内实现，不依赖 qemu-img 或外部复制进程。VM 工具仅供测试。

快照哈希、手动在线合并仍暂停对应卷 I/O。滚动复制将不可变链的稀疏合并移到后台，切换时复制并哈希当前 active；不能宣称维护延迟有界或后台零停顿。

## 状态归属

| 状态 | 权威来源 | 含义 |
| --- | --- | --- |
| 卷容量、所属节点、副本配置、恢复授权、退休关系 | Kubernetes `LocalReplicaVolume.spec` | 期望状态；容量和请求身份不可变，位置仅允许受控 epoch+1 接管事务改变 |
| 卷阶段、副本完整点、错误原因 | `LocalReplicaVolume.status` | 节点观察结果，可能滞后于本地提交 |
| 设备预留、格式化、staging/publish、复制任务调度水位 | 节点 SQLite，WAL/FULL | 节点副作用与重试所需清单 |
| 当前镜像链、完整恢复点、活动层 | 卷目录 `state.json` | 数据布局的本地已提交状态 |
| 未完成布局发布 | `state.commit.json` | 启动重放或拒绝修改的依据 |
| 用户/传输引用、确认和分块进度 | `pins/`、`history/`、确认记录、`.partial.progress` | 防止误删及支持幂等重试 |
| 后端写入健康 | `io-health` | `0` 干净、`1` 失败、`2` 变更在途 |

Controller 没有本地持久数据库；节点仍需要保存不可由 Kubernetes 重建的数据提交与设备记录。SQLite 事务不覆盖镜像文件，Kubernetes status 也不能代替本地 fsync 或提交日志。当前没有统一的跨记录事务任务引擎。

`volume_id` 标识数据卷，`writer_epoch` 区分写主权分支，`checkpoint_seq` 标识恢复点，`generation` 跟踪布局变化。人工恢复创建新 CSI 卷 ID；显式自动接管保留原 CSI/PV/PVC 身份，通过冻结恢复点和 epoch+1 事务改变主节点。两条路径都校验数据身份、恢复点和 epoch。

## 正常写入与复制

1. CSI Controller 根据消费者拓扑创建卷记录；节点预留设备并创建镜像。
2. CSI Stage 启动 NBD、首次格式化 ext4、持久化挂载意图；Publish 将 staging 挂载发布给 Pod。
3. NBD 写请求先持久化在途标记，再修改镜像、刷元数据与文件，最后清除标记并响应。普通业务写入无需等待远端副本。
4. 后台周期任务通过本地控制接口固定恢复点。重复 begin 复用在途 pin，避免断网期间无限生成待传输快照。
5. 接收端校验每块和完整文件，持久化分块进度及镜像后，才原子发布完整清单并确认。
6. 主端只接受匹配当前卷、epoch、恢复点和清单的确认，再释放传输引用。

快照是外部 COW 镜像层，复制只传封存数据，不能将接收一半的文件用于恢复。引用 GC 沿当前状态、history 和 pin 保留依赖；空间不足时拒绝任务，不删除固定恢复点。

## 失败与接管

本地布局变更先校验并 fsync 镜像，再持久化 intent，原子发布状态，最后清理 intent。待提交记录存在时，已持有的卷对象也拒绝继续修改和 GC；重开时重放，冲突或损坏则拒绝打开。

活跃 NBD worker 的标记 `2` 表示正在执行写入，不能直接判为永久失败。worker 丢失后仍留下 `2`，或出现标记 `1`，则需要显式恢复；不能直接重新导出不确定活动层。干净卷的服务退出可能留下失效挂载，协调报告 `NeedsRemount`，通过 Pod 重建与 CSI 卸载/重挂载恢复。不会自动重启所有业务 Pod。

接管要求操作者确认旧主已停止服务，并接受回滚。Node NotReady 和 Lease 超时不能证明隔离。Controller 将源卷退休到唯一恢复目标，目标从完整副本恢复并推进 epoch；重复请求不重复格式化或提升。旧节点返回后旧 PVC 被拒绝，新卷可以向它重新建立 follower。此段描述默认人工恢复。显式自动接管只依赖 Kubernetes 节点连续 NotReady/Unknown 超时和写 Lease 过期，通过撤销旧租约、冻结副本和 CAS 更新同一 CSI 卷的归属来重建工作负载与副本；这种协作式停写不证明物理隔离，详见[接管指南](guides/failover_zh.md)。

删除由 finalizer 保护；主卷卸载与主/副本数据清理完成后才释放 LocalReplica 自己的保护，不移除其他控制器的 finalizer。节点离线时物理删除可能持续等待。Retain 保留数据，重新绑定与最终销毁是显式操作。

## 约束

默认一致性为单卷崩溃一致性，不是跨 PVC 的应用一致性。允许恢复到过去的数据状态；复制间隔不是实际 RPO。长时间断网会使完整远端恢复点变旧。

NBD 单连接、串行请求，普通请求最多 32 MiB；支持 FLUSH、FUA、WRITE_ZEROES，不广告 TRIM 或多连接。文件系统空间预留在进程内共享，不是磁盘配额，仍须安全处理外部进程导致的 ENOSPC。

部署节点属于受信任域，privileged、设备暴露及当前共享 Secret 分发方式不适合敌对多租户。密钥轮换、完整后端审计、升级机制与长期稳定性尚未完成。[能力与证据](status_zh.md)

## 监控边界

`metrics.rs` 提供有界进程指标与独立 HTTP 服务，`kubernetes/monitoring.rs` 定期读取权威状态并发布完整缓存；抓取不获取 agent 锁或读取磁盘。采集失败保留上次快照，公开失败和最后成功时间；卷指标随完整快照消失，进程操作指标不携带自由文本错误标签。端口、告警和新恢复点时间字段见[监控指南](guides/monitoring_zh.md)。

多从节点共享每轮不可变复制清单，最多 4 个并发发送线程，至少一份已持久确认且全部发送线程退出后释放 pin；失败从节点下一轮追赶。每个接收节点只更新自己的状态条目，控制器通过 CAS 汇合观测并选择唯一接管目标。详见[副本配置](guides/replicas_zh.md)。
