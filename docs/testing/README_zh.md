# 测试与验收

Rust 回归验证逻辑、提交故障及用户态协议；VM 验收验证真实 Linux NBD、ext4、Kubernetes 和故障恢复。两类证据不能互相替代。

CI 工作流、分支保护门禁和镜像发布见 [GitHub Actions CI](ci_zh.md)。CI 尽量复用下方 VM 工具，runner 适配与内核差异单独处理。

## 常规检查

```sh
cargo patch-crate
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
python3 tools/check-docs.py
```

测试需要可创建 Unix/TCP socket，但不需要宿主机 NBD 或 Kubernetes。故障子进程测试有意在提交边界退出，由父用例检查退出码和重开后数据。

## 隔离 VM 工具

| 入口 | 范围 |
| --- | --- |
| `tools/vm-e2e/build-initramfs.py` | 从解包的内核、模块、QEMU 等依赖构造测试启动镜像 |
| `tools/vm-e2e/run-vm.py` | 单卷 NBD/ext4 与机制验收，见 [VM 指南](vm_zh.md) |
| `tools/vm-e2e/run-faults.py` | 双 VM 断链、低空间、源端 ENOSPC、SIGKILL 和恢复，见 [故障指南](faults_zh.md) |
| `tools/k8s-e2e/build-image.py` | 构建离线 LocalReplica 测试镜像，宿主只使用 Docker 构建/导出 |
| `tools/k8s-e2e/run-vm.py` | 单节点真实 k3s/CSI；支持 `--mounted-restart --high-offset-check --pvc-size 3Gi` |
| `tools/k8s-e2e/run-two-vm.py` | 两节点 Flannel、复制、分区；`--recovery` 加入隔离后接管和旧节点返回 |
| `tools/k8s-e2e/vm-command.py` | 测试 VM 专用串口诊断，无 SSH |

VM 工具依赖 host Python、cpio、gzip、zstd、e2fsprogs、OpenSSL，另需解包的 QEMU/BIOS、Linux 内核与模块；Kubernetes 工具还需 k3s 二进制与离线镜像包。脚本通过 `--packages` 等参数指定路径；现有 `/tmp/localreplica-*` 路径是本地实验布局，不是安装包自动提供的依赖。详细参数使用各脚本 `--help`。

输出目录必须不存在，包含磁盘、report.json、串口日志及命令。运行和失败退出时脚本清理本次 VM。只归档报告和经检查的日志，不归档测试证书私钥或磁盘。使用新输出目录运行，不将生成的报告、日志、磁盘或凭据提交到源码树。

## 结果解释

报告 `binary_sha256` 绑定被测构建；`checks` 是实际执行项，`scope` 说明边界。后续源码重排或修改后，旧报告依然是旧构建证据。没有重新运行的 VM 场景不能在文档中写成本次已通过。

QEMU SIGKILL 模拟 guest 突然掉电，不模拟物理磁盘缓存失效。接收端低空间预检和写入期间 ENOSPC 是不同场景；实际源端写满检查不能解释为任意活动文件系统均可无损恢复。
