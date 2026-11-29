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
- 下一次 begin 无在途传输时，清理内部 history 和无引用文件；链较深则合并、回收，再封存一次。

文件预算包含合并的两个新文件和封存活动层的一个文件预留量。
默认预算 8；该受控流程在单 follower 无额外 pin 的稳定状态通常只保留 2–3 个镜像。
显式用户 pin 一直保护对应历史链。预算耗尽时不创建恢复点、不删除 pin；活动写入可以继续。
该预算是 qcow2 文件数限制，不是字节容量或磁盘空间上限。非 rolling 命令创建的层也计入预算，
但这些命令在无传输时仍可手动执行，不提供全局后台硬限制。

## 边界

- opt-in 调用 rolling-begin 会淘汰内部 history；需要保留的历史恢复点应提前使用 pin 固定。
- 只支持一个在途 follower 恢复点；没有多 follower 水位管理；后台调度已集成于节点服务；网络认证由 TLS 传输命令提供。
- 合并仍重建完整基线，布局变化时接收端需要接收新基线；还不是只合并已确认前缀的后台算法。
- 在线 begin 可能执行同步合并并暂停 I/O。传输未完成时只复用已固定恢复点。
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
