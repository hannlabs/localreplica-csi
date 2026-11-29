# CLI 参考

一个 `localreplica-csi` 二进制提供服务角色和维护入口。Kubernetes 用户先读[使用指南](../guides/kubernetes_zh.md)，普通 PVC 操作不需要逐条执行这些诊断命令。

## 服务角色

```text
localreplica-csi controller SOCKET
localreplica-csi agent ROOT NODE SOCKET KUBELET_ROOT
localreplica-csi crd
```

controller 和 agent 使用 Kubernetes 客户端配置；crd 输出 JSON，不连接集群。agent 的节点身份、副本监听和 TLS 配置见[后台复制参考](replication-service_zh.md)。

## 本地卷诊断

```sh
localreplica-csi demo /tmp/localreplica-demo-new
localreplica-csi init /tmp/localreplica-a 67108864
localreplica-csi write /tmp/localreplica-a 0 17 4096
localreplica-csi snapshot /tmp/localreplica-a
localreplica-csi sync /tmp/localreplica-a /tmp/localreplica-b
localreplica-csi status /tmp/localreplica-b
localreplica-csi read /tmp/localreplica-b 0 4096
```

demo 目录必须不存在。read/write 使用虚拟块偏移，偏移和长度须 512 字节对齐，单次 CLI 读写最多 8 MiB。离线命令需取得卷独占锁，不能与正在管理该卷的 exporter 竞争修改。

## 在线维护与引用

```text
localreplica-csi nbd DIR /dev/nbdN
localreplica-csi online-snapshot DIR
localreplica-csi online-compact DIR
localreplica-csi online-rolling-begin DIR
localreplica-csi snapshot DIR
localreplica-csi compact DIR
localreplica-csi rolling-begin DIR [MAX_FILES]
localreplica-csi rolling-sync SOURCE DEST
localreplica-csi gc DIR [--apply]
localreplica-csi pin DIR ID
localreplica-csi expire-history DIR --ack-discard
```

`online-*` 通过 exporter 的本地控制 socket 调用相同卷引擎；无 `online-` 的维护命令用于离线卷。GC 默认预览；应用删除和历史过期均为显式操作。[快照](snapshots_zh.md)、[合并](compaction_zh.md)、[滚动引用](rolling-replication_zh.md)

## 复制与恢复

```text
localreplica-csi receive-once DIR ADDR VOLUME_ID CERT KEY CA
localreplica-csi network-push DIR ADDR SERVER_NAME CERT KEY CA
localreplica-csi online-network-push DIR ADDR SERVER_NAME CERT KEY CA
localreplica-csi sync SOURCE DEST --reseed
localreplica-csi recover DIR --discard-active
localreplica-csi promote DIR --ack-fenced
localreplica-csi demote DIR --discard-uncheckpointed
```

receive-once 是单次诊断接收器；节点服务使用授权共享监听器。恢复和提升会丢弃或取代旧分支，参数标志只是操作者确认，不会实际隔离旧主。操作前阅读[恢复指南](../guides/recovery_zh.md)和[传输参考](transport_zh.md)，不要在受管卷上绕过 Kubernetes 的退休与恢复授权流程。
