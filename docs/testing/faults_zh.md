# 双 VM 故障验收

两个本地 QEMU VM 使用独立 ext4 测试盘，通过私有虚拟 Ethernet 通信。主卷暴露 NBD，业务文件系统保持挂载，快照通过 TCP/mTLS 复制。测试不连接实际集群，不操作宿主机块设备。

## 运行

依赖见[VM 指南](vm_zh.md)，另外需要 OpenSSL 和测试内核网络模块。

```sh
cargo patch-crate
cargo build --release --locked
python3 tools/vm-e2e/run-faults.py \
  --packages /path/to/vm-packages \
  --binary "$PWD/target/release/localreplica-csi" \
  --output-dir /tmp/localreplica-faults-new
```

输出目录必须不存在。测试创建的 VM 在成功或失败退出时停止；磁盘、report.json、串口日志和命令保留在本次输出目录，不提交到源码树。

## 检查范围

1. 挂载中的主卷向第二台 VM 复制完整恢复点。
2. partial 进度出现后通过 QMP 断网，确认本地可写、pin 保留，重连后继续传输。
3. 填满接收端文件系统并保留少量余量，验证空间预检拒绝载荷写入，原状态和源 pin 不变；释放空间后重试。
4. exporter 与业务写入仍运行时 SIGKILL QEMU，不执行 guest sync 或卸载；使用原盘重启。
5. 原主重启后进行 journal 恢复、payload 校验和只读 fsck。
6. 停止原主后显式提升副本，检查数据、回滚范围和文件系统。
7. 独立原始 NBD 卷触发源端实际 ENOSPC，验证返回错误、exporter 停止及失败标记拒绝重开。
8. 显式回退至封存点，完成 pin 传输、提升并恢复 NBD 写入。

接收端低空间预检与源端写入期间 ENOSPC 是不同场景。源端失败恢复使用原始 NBD 卷，不承诺任意失败活动文件系统均可无损继续使用。[恢复步骤](../guides/recovery_zh.md)

QEMU `cache=none` 和 SIGKILL 模拟 guest 突然掉电，不模拟宿主机掉电、设备缓存损失或不遵守 fsync 的存储。完整提交边界、长期运行、多卷和自动 fencing 仍需各自验收。
