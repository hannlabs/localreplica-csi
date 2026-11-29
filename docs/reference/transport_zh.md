# 单 follower 网络复制原型

通过双向 TLS 发送已固定恢复点。传输进程不取得主卷锁，网络等待不占用 exporter 的块 I/O 循环。
源端只发送 `pins/internal-rolling.json` 中的封存文件；从端全量校验、fsync 和原子发布 state 后才发送 manifest SHA-256 确认。
在线确认通过权限 0600 的控制 socket 交给 exporter，逐字段匹配当前 pin 后持久化确认并释放引用。

## 操作

为此卷签发专用 CA 和客户端/服务端证书，服务端证书 SAN 必须匹配 SERVER_NAME。
接收端信任此 CA 下的所有客户端，因此原型应使用每卷专用 CA；没有证书主体到卷权限的映射。
证书、密钥和 CA 参数均为 PEM 文件路径。接收卷必须为空或是同身份的只读 follower，不能指向主卷。

```sh
# 主端已运行 localreplica-csi nbd DIR /dev/nbdN 时，固定一次恢复点。
localreplica-csi online-rolling-begin /vol/primary
# 从上一步 JSON 的 checkpoint.volume_id 取得身份，作为接收端的固定配置。
# 从端：一次接收一个连接；失败或成功后需重新启动此命令。
localreplica-csi receive-once /vol/follower 0.0.0.0:7443 VOLUME_ID server.pem server-key.pem volume-ca.pem
# 主端：保持 NBD exporter 和挂载，可继续本地写入。
localreplica-csi online-network-push /vol/primary follower:7443 follower.example client.pem client-key.pem volume-ca.pem
```

停止 exporter 时可使用 `rolling-begin DIR` 和 `network-push DIR ADDR SERVER_NAME CERT KEY CA`。
发送命令不隐式创建新恢复点；失败后重启接收命令，再运行同一个发送命令。
不要在传输期间手动移除 pin 或修改封存文件。

## 重试与边界

- 64 KiB 分块 SHA-256，完整文件 SHA-256，续传前核对已有前缀 SHA-256。
- 收到完整且校验正确的块才写入 partial 并 fsync；随后原子保存 `.partial.progress`（镜像摘要、总长度、已提交字节数），fsync 目录后推进续传位置。中途断开不发布 state。
- 重启续传时按 progress 截掉未提交尾部；临时 progress 文件不作为恢复依据。旧版无 progress 的 partial 从头传输。已提交数据短缺、progress 损坏或身份不匹配时拒绝续传，保留当前已发布恢复点。
- 完整镜像重命名后才原子发布恢复点，确认前校验 qcow2 backing 链与 manifest 一致。
- 未收到准确确认或提交确认失败时保留 pin。确认丢失可重发，已完成镜像无需重复传输。
- partial 的已有前缀如被外部破坏，拒绝续传。停止接收端后人工移除对应 `.partial` 及其 `.partial.progress`、`.partial.progress.tmp` 再重试；不会静默丢弃未知数据。
- 限制 manifest 为 64 KiB、链长 63；卷容量及单镜像长度按格式/文件偏移表示范围校验。接收与合并共享进程内文件系统空间预留，尚无限速。
- TCP 读写超时 30 秒。单连接接收器没有后台重连调度、多 follower 或自动证书轮换。
- 双 VM 断网重连、从端 ext4 低空间拒绝及源端写入 ENOSPC、VM 强制掉电后的挂载和 fsck 已验收，见 [故障验收](../testing/faults_zh.md)。所有提交边界的崩溃矩阵仍未完成，不能据此声明生产可用或通用 StorageClass 支持。

## 已验证

`cargo test --offline` 覆盖传输中断续传、完整点重试、校验失败、错误身份、不可信 TLS 客户端，
以及 NBD exporter 存活期间传输、拒绝错误确认、释放 pin 后继续块 I/O。
已使用真实 loopback TCP/TLS 验证传输中断、重连、重复发布和主卷后续写入；另有 Unix socket TLS 认证测试。
恢复测试模拟数据写入后、progress 提交前留下的尾部，以及损坏 progress 和已提交数据短缺。
另有双本地 VM 的私有 Ethernet、突然掉电与 ENOSPC 验收，范围见 [故障验收](../testing/faults_zh.md)。
每块 fsync 数据和 progress 的方案优先保证恢复边界，性能尚未优化。
