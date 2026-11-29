# NBD/ext4 VM 验收

使用独立 QEMU VM 验证真实 Linux NBD、ext4 挂载和恢复。宿主机不加载 NBD，不挂载测试卷，不启动 Kubernetes。

## 依赖

需要 Python 3、cpio、gzip、zstd、e2fsprogs，以及解包到同一目录的 QEMU、BIOS、BusyBox、Linux 内核和模块。运行目录通过 `--packages` 指定，不要求固定的宿主机路径。

测试内核需提供 ext4、ATA PIIX、SCSI disk，以及 `nbd.ko.zst`；网络场景还需 e1000、virtio-rng 和相应网络模块。使用 `ldd` 检查解包的 QEMU 及运行库，缺少的库应随测试工具解包，不修改宿主机内核。

## 运行

```sh
cargo patch-crate
cargo build --release --locked
python3 tools/vm-e2e/run-vm.py \
  --packages /path/to/vm-packages \
  --binary "$PWD/target/release/localreplica-csi" \
  --output-dir /tmp/localreplica-vm-new
```

输出目录必须不存在。脚本创建测试镜像、磁盘和串口日志，运行主卷/副本流程后，使用同一磁盘重启 VM 再校验。失败保留输出供检查；report.json 绑定被测二进制摘要。

## 场景

- 创建卷、连接 NBD、格式化和挂载 ext4，写入文件、链接和随机数据。
- 正常卸载、只读 fsck、快照、复制、显式提升和未同步写入回滚。
- 新主写入、反向同步、未提升副本拒绝可写导出。
- 重启后重新挂载并校验数据。
- 在线快照、合并和滚动复制机制由 guest 流程覆盖，具体调用以脚本为准。

单 VM 中的不同目录不是跨主机网络复制。正常关机后的重启不等于突然断电；后者见[故障验收](faults_zh.md)。在线机制见[快照](../reference/snapshots_zh.md)、[合并](../reference/compaction_zh.md)和[滚动恢复点](../reference/rolling-replication_zh.md)。

每次验收应审查实际 checks、日志及 fsck 结果；脚本存在不代表当前构建已通过。生成的磁盘、报告、日志和凭据不进入源码树。
