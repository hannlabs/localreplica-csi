# 原生 LXC 上运行 LocalReplica NBD

适用于 Linux、cgroup v2、原生 LXC 配置语法（等号，不是 Proxmox 的冒号）。
下面是配置模板，没有对宿主机执行任何命令。

## 1. 宿主机准备

在 Unraid 宿主机终端检查并加载系统自带模块：

```sh
uname -r
modinfo nbd
modinfo ext4
modprobe nbd nbds_max=16 max_part=0
modprobe ext4
ls -l /dev/nbd0
cat /sys/block/nbd0/pid  # 未连接设备通常没有该文件
```

如果模块已加载，不要为了修改参数卸载正在使用的模块。先选一台未连接、未挂载、
没有其他使用者的设备。示例只使用 /dev/nbd0，生产中应给每个容器分配不同设备。
若 modinfo 报模块不存在，需要先解决宿主机模块包问题，不能只靠 LXC 配置。

## 2. LXC 配置

停止容器后，在其配置文件（通常 /var/lib/lxc/容器名/config）追加：

```ini
# max_part=0 时 /dev/nbd0 通常为块设备 43:0，以 ls -l 实际结果为准
lxc.cgroup2.devices.allow = b 43:0 rw
lxc.mount.entry = /dev/nbd0 dev/nbd0 none bind,create=file 0 0
```

bind 只暴露宿主机已存在的节点，不需要把宿主机整个 /dev 暴露给容器。
cgroup v1 使用 lxc.cgroup.devices.allow，而非 lxc.cgroup2.devices.allow。

容器必须保留 NBD 配置 ioctl 所需的 CAP_SYS_ADMIN。仅仅容器内 UID=0 不代表拥有
宿主机初始 user namespace 的权限；此 MVP 的完整 ioctl + ext4 挂载路径以
**特权 LXC、由容器 root 启动**为前提。不要直接删除已有容器的 lxc.idmap 来转换类型。
非特权容器建议由宿主机运行 exporter 和挂载，再 bind 目录进入容器；当前版本不支持
将内核连接管理拆分给另一个 helper，不能宣称非特权容器只透传设备就可使用。

如果宿主机启用 AppArmor，可使用系统提供的允许 mounting 的 LXC profile，或定制
只允许 ext4、目标路径和必要 ioctl 的 profile。profile 名称和可用性取决于发行版：

```ini
# 仅在宿主机确实安装这个 profile 时使用
lxc.apparmor.profile = lxc-container-default-with-mounting
```

不要默认改成 unconfined，也不要清空所有 capability/seccomp 限制。
出现 EPERM 时检查宿主机审计日志和现有 profile 是否限制 mount/NBD ioctl。
本实现不依赖 io_uring，NBD 数据面使用 Unix socketpair。

## 3. 容器内运行

安装 Rust 构建依赖和 e2fsprogs（mkfs.ext4），构建 LocalReplica。
在容器 root shell 内执行：

```sh
localreplica-csi init /var/lib/localreplica/test-volume 67108864
localreplica-csi nbd /var/lib/localreplica/test-volume /dev/nbd0
```

LocalReplica 前台运行，不启动任何子进程；另开一个 root shell：

```sh
# 先确认 /sys/block/nbd0/pid 存在且容量为 67108864
blockdev --getsize64 /dev/nbd0
# 仅在刚创建、确认不含业务数据的新卷上执行一次！已有卷不要格式化。
mkfs.ext4 -E nodiscard /dev/nbd0
mkdir -p /mnt/localreplica-test
mount -t ext4 /dev/nbd0 /mnt/localreplica-test
printf 'hello localreplica-csi\n' > /mnt/localreplica-test/hello
sync
cat /mnt/localreplica-test/hello
umount /mnt/localreplica-test
```

卸载后向 LocalReplica 发送 SIGINT（Ctrl-C）或 SIGTERM，进程断开 NBD 并释放卷锁。
必须先卸载**所有命名空间**中的该设备，并关闭其其他使用者。
程序只检查自己命名空间的 mountinfo，无法证明外部命名空间没有挂载；不要在有
其他容器/Pod 使用设备时停止 exporter，也不要使用 SIGKILL 做正常停止。

## 4. 快照与恢复

挂载时可另开终端执行 `localreplica-csi online-snapshot /var/lib/localreplica/test-volume`。
当前复制仍需停止 exporter 后执行；也可继续离线拍快照：

```sh
localreplica-csi snapshot /var/lib/localreplica/test-volume
localreplica-csi sync /var/lib/localreplica/test-volume /var/lib/localreplica/follower
# 确认原主已停止服务后才能提升
localreplica-csi promote /var/lib/localreplica/follower --ack-fenced
localreplica-csi nbd /var/lib/localreplica/follower /dev/nbd0
```

再次 mount 同一设备即可看到快照内容；**不要再次 mkfs**。
以后 CSI 负责这些生命周期，当前由操作者显式执行。

## 验证边界

协议集成测试不需要 root：真实 qcow2 + socketpair，覆盖 read/write、FLUSH、FUA、
WRITE_ZEROES、错误请求、截断请求、重开持久化和快照复制恢复。
这些测试不能替代 Linux NBD ioctl、ext4 格式化和真实 mount 的端到端验收。
当前开发 LXC 未暴露 /dev/nbdN 且没有挂载权限；真实挂载已在独立测试 VM 验证；宿主机/LXC 直通路径尚未验证，见 [VM 验收](../testing/vm_zh.md)。

参考：
- https://github.com/NetworkBlockDevice/nbd/blob/master/doc/proto_zh.md
- https://linuxcontainers.org/lxc/manpages/man5/lxc.container.conf.5.html
- https://man7.org/linux/man-pages/man7/user_namespaces.7.html
