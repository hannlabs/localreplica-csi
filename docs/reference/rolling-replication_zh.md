# 单 follower 的有界滚动生命周期

本文解释恢复点和引用的生命周期，并列出本地诊断命令。节点服务已提供后台周期复制，见[复制服务](replication-service_zh.md)。

```sh
# 停止 exporter 时：封存一次恢复点并固定传输引用，默认预算 8 个 qcow2 文件
localreplica-csi rolling-begin SOURCE
localreplica-csi rolling-begin SOURCE 8
# exporter 运行且文件系统保持挂载时，使用本地控制接口，当前预算固定为 8
localreplica-csi online-rolling-begin SOURCE
# 本地 rolling-sync 需要停止源 exporter；节点在线复制使用控制 socket 与 TLS 传输
localreplica-csi rolling-sync SOURCE FOLLOWER
```

## 生命周期

- 第一次 begin 创建恢复点并写入 pins/internal-rolling.json。
- 有在途 pin 时重复 begin 返回相同 manifest，不增加 qcow2 文件；活动卷继续写入。
- 此时独立 snapshot/compact 拒绝执行，避免绕过滚动策略扩张镜像链。
- rolling-sync 只发送固定的恢复点，不发送后续活动写入。
- 目标完整复制、校验、提交和 fsync 后，再核对目标的卷 ID、写入代数、恢复点及层清单。
- 源先持久化 rolling-ack.json，再释放传输 pin；接收失败保留 pin，重试/重启复用同一恢复点。
- 已发布后接收端清理失败只记录 deferred 警告，不把成功复制误报为数据丢失。
- 下一次 begin 无在途传输时，清理内部 history 和无引用文件；仅在已有至少两层且下一次封存将耗尽合并预算时合并；离线直接原子发布单基线检查点，不再额外封存空层。

文件预算包含合并的两个新文件和封存活动层的一个文件预留量。
默认预算 8；该受控流程在单 follower 无额外 pin 的稳定状态通常只保留 2–3 个镜像。
显式用户 pin 一直保护对应历史链。预算耗尽时不创建恢复点、不删除 pin；活动写入可以继续。
该预算是 qcow2 文件数限制，不是字节容量或磁盘空间上限。非 rolling 命令创建的层也计入预算，
但这些命令在无传输时仍可手动执行，不提供全局后台硬限制。

## 边界

- opt-in 调用 rolling-begin 会淘汰内部 history；需要保留的历史恢复点应提前使用 pin 固定。
- 只支持一个在途 follower 恢复点；没有多 follower 水位管理；后台调度已集成于节点服务；网络认证由 TLS 传输命令提供。
- 合并读取链上 L1/L2 分配簇的并集，跳过未分配区间；布局变化后仍需传输新基线。
- 在线 begin 达到预算阈值时，后台线程合并已封存的不可变链，NBD 继续处理 active 层 I/O；在请求之间刷盘并复制 active 到新文件，修改新文件的 backing 后通过 RollingIntent 原子切换。绝不原地修改旧 active 文件头。
- 最终切换仍需复制并哈希当前 active，停顿随 active 的实际文件大小变化，不能保证所有负载下毫秒级；手动 online-compact 仍同步执行。
- 工作线程检查 WriterLease，租约失效时放弃未发布结果；发布前后再次检查租约。卷锁释放前等待工作线程退出。
- 传输未完成时只复用已固定恢复点。
- 本地 `rolling-sync` 仍需停止 exporter；在线传输请使用 `online-network-push`。
- 进程在恢复点提交与 pin 创建之间退出，重试可能额外创建一个恢复点，但不会越过文件预算。
- 损坏/半写的内部 pin 会拒绝继续处理并保护相关数据，需要人工检查；尚不宣称完整断电任务恢复。
- rolling-ack.json 是确认记录，不是需要固定的旧磁盘备份；follower 保存自己的完整恢复点。

## 测试

- 8 轮写入/复制，每轮重复 begin 十次，不增加层；源/目标均不超过预算。
- 传输中断后运行 GC、重开源卷并重试，恢复点不变，接收成功后才释放引用。
- 用户 pin 导致预算耗尽，状态不改变且可以继续写入。
- 同一 NBD 连接在线 begin 后继续写入，重复请求返回相同 checkpoint。
- VM 保持 ext4 挂载及后台写入时反复 begin，恢复后数据校验、回滚、反向同步与重启检查。

## 网络传输

现已提供 `online-network-push` 与 `receive-once` 单 follower TLS 原型，可在 exporter 存活时传输固定恢复点。
本文中停止 exporter 的限制仅适用于本地 `rolling-sync`。操作、验收范围与限制见 [网络复制](transport_zh.md)。

## 空闲与增量行为

在线和离线守护进程复制预算均为 32 个文件，参数校验仍为 5..=64。
预算检查先于空闲判断；保留引用导致 `count + 3 > max_files` 时拒绝操作，不封存新层。
已有封存检查点且 active 的 L1/L2 无分配簇时，仅固定当前检查点，不推进序号、不产新层、不合并。
显式写零仍分配簇，必须进入下一检查点；全新卷仍封存首个基线。
协调器只在无传输 pin、active 干净且所有目标的 Synced 状态与本地卷身份、epoch、序号完全匹配时跳过任务。
落后或离线副本不会被空闲优化跳过。

网络传输信任接收端已发布清单中名称、摘要匹配且长度一致的不可变层，直接确认，无需可写打开或重算哈希。
未发布的已有层仍只读校验一次；确需发送的数据仍验证源摘要、断点前缀、64KiB chunk 摘要和持久进度。
这依赖已发布层保持不可变；运维时不得直接修改其内容。

同一次持锁操作中，新层已完成刷盘和摘要校验后，状态提交复用该校验结果，避免在通用持久化路径再次全盘哈希。
此优化不写入持久“已验证”标记；若进程在提交中断，重开卷仍完整校验恢复意图引用的镜像后才能重放。
空闲重新固定完全相同的状态时只写传输 pin，不重写 `state.json`。
