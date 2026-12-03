# Kubernetes 安装与受控恢复

组件提供 CSI Identity/Controller/Node、节点常驻服务、LocalReplicaVolume 状态和异步副本。
仅支持单节点写者 ext4；卷容量遵循 PVC 请求和镜像格式表示范围，无 1 GiB 产品上限；不是通用生产 StorageClass，发布边界见[能力与限制](../status_zh.md)。
测试使用两台本地 QEMU VM，不在宿主机启动 k3s，也不操作宿主机 NBD。

## 准备节点

每个节点的内核需加载 NBD 并提供足够设备（例如 `nbds_max=64 max_part=0`）。
节点服务使用 privileged、/dev 和 kubelet 的双向挂载传播；节点数据目录默认 /var/lib/localreplica。
节点名和 InternalIP 必须稳定且互相可达；双副本要求 TCP 7443 可达。
部署清单通过 Downward API 的 `LOCALREPLICA_NAMESPACE` 指定卷声明所在 namespace；未配置时默认 `localreplica-system`。
默认部署单个 controller；provisioner 使用 leader election。可显式启用节点超时自动接管，见[接管指南](failover_zh.md)。

## 构建与渲染

```sh
cargo patch-crate
cargo build --release --locked
docker build -f deploy/Dockerfile -t YOUR_REGISTRY/localreplica-csi:VERSION .
# 渲染不连接集群。二进制需与镜像版本一致；下面显式演示无 TLS 的单份测试安装。
python3 deploy/render.py --binary target/release/localreplica-csi \
  --image YOUR_REGISTRY/localreplica-csi:VERSION --replicas 1 > install.json
```

在预期测试集群显式指定 kubeconfig/context 后 apply install.json。
渲染内容包含 CRD、Namespace、RBAC、CSI driver、controller、node DaemonSet 和 StorageClass。
不把本地试验输出直接应用到 hannkube。

双副本需要每节点独立的 mTLS 叶子证书：SAN 匹配节点名，同一受信 CA，允许 serverAuth/clientAuth。
输入目录包含 ca.pem、每节点 `<node>.pem` 和 `<node>.key`；不包含 CA 私钥。

```sh
python3 deploy/render.py --binary target/release/localreplica-csi \
  --image YOUR_REGISTRY/localreplica-csi:VERSION --tls-directory /secure/localreplica-node-certs \
  --replicas 2 > install-with-replicas.json
```

输出含私钥 Secret，需限制文件权限和可读范围。当前一个 Secret 向各服务分发节点密钥，
只适用于受信任节点的受限试用；节点最小权限密钥分发和轮换尚未完成。
主端证书摘要固定到卷声明，不能只更换 Secret 就宣称轮换成功。

正常业务只需创建 PVC 与 Pod；StorageClass 用 WaitForFirstConsumer。
卷状态在 localreplica-system 下的 LocalReplicaVolume；副本完整点可查询 status.replica。
replicaIntervalSeconds 是调度目标，不是实际数据丢失上限。

## 创建 PVC 和业务 Pod

以下命令在仓库根目录执行；`YOUR_CONTEXT` 替换为预期的测试集群。先按上面的渲染步骤准备 `install.json`，再安装组件。

```sh
kubectl --context YOUR_CONTEXT apply -f install.json
kubectl --context YOUR_CONTEXT -n localreplica-system rollout status deployment/localreplica-controller
kubectl --context YOUR_CONTEXT -n localreplica-system rollout status daemonset/localreplica-node
kubectl --context YOUR_CONTEXT apply -f deploy/examples/pvc.yaml
kubectl --context YOUR_CONTEXT apply -f deploy/examples/pod.yaml
kubectl --context YOUR_CONTEXT wait --for=condition=Ready pod/localreplica-example --timeout=180s
kubectl --context YOUR_CONTEXT exec localreplica-example -- cat /data/value
```

[PVC 示例](../../deploy/examples/pvc.yaml)请求 1 GiB，使用 `localreplica-csi` StorageClass；[Pod 示例](../../deploy/examples/pod.yaml)首次写入一个文件，后续启动保留其内容。WaitForFirstConsumer 下 PVC 在消费者出现前保持 Pending 是正常行为。默认副本总份数为 2，渲染时 `--replicas` 设置全局默认，每 PVC 可覆盖；它与请求容量无关。

## 状态与维护

```sh
kubectl --context YOUR_CONTEXT -n localreplica-system get localreplicavolumes -o yaml
kubectl --context YOUR_CONTEXT -n localreplica-system logs deployment/localreplica-controller -c controller
kubectl --context YOUR_CONTEXT -n localreplica-system logs daemonset/localreplica-node -c node
```

| 状态或现象 | 处理方向 |
| --- | --- |
| `NeedsRemount` | 节点服务丢失原 NBD 会话；按应用恢复策略重建 Pod，由 CSI 卸载/重挂载。无需手工清设备 |
| `RecoveryRequired` | 不确定活动层禁止重新导出；停止访问并按[后端恢复指南](recovery_zh.md)处理，接受回滚 |
| 副本 `Retrying` | 检查网络、7443、节点身份和剩余空间；保留在途 pin，不手工删除恢复依赖 |
| 删除持续等待 | 检查主端卸载和双端清理状态；离线节点不能被视作已经删除数据，不强拆 finalizer |

重建 Pod 不能代替隔离仍运行的旧主，也不等于授权接管。组件不会为所有业务自动删除 Pod。

卸载组件前先依业务策略删除或保留 PVC，确认挂载、主卷和副本清理结果。Retain 数据需要显式处置；不要先移除 node agent 或强制删除 Namespace/finalizer，再期待组件完成数据回收。

## 旧主隔离后的恢复

异步恢复会放弃最后完整副本之后的写入。先从外部确认旧主不可能继续 I/O，保留基础设施隔离证据。
Node NotReady、心跳或 Lease 不能作为隔离证明。下面描述默认人工恢复，标志只是操作者确认；显式启用的同 PVC 自动接管按节点连续异常超时和 writer Lease 交接，见[接管指南](failover_zh.md)。

在副本所在节点创建新的恢复 PVC；现有源 PVC 不原地改节点，以避免混淆旧写主权。
一次恢复使用专用 StorageClass，参数示意：

```yaml
parameters:
  replicas: "2"
  replicaIntervalSeconds: "30"
  recoverySource: vol-SOURCE_ID
  fenceAcknowledgement: old-writer-stopped
  dataLossAcknowledgement: rollback-to-complete-replica
```

消费者必须调度到已分配的副本节点。controller 先将源卷 retired_by 指向唯一恢复卷，
目标节点撤销旧复制权限、冻结完整点，校验恢复身份后生成新卷并提升 writer_epoch。
恢复卷沿用原数据但使用新的 CSI 卷 ID。重复请求不重新格式化、不重复递增 epoch。
源卷退休不可撤销，旧节点返回后不能用旧 PVC 重新 Stage；新卷可向该节点重新补副本。

不要在恢复完成前删除源卷或副本。清理先删除旧业务 Pod，再按原 Delete/Retain 策略处理旧 PVC，
新卷独立于源卷的镜像布局，完成恢复后才能安全清理源数据。
同一源卷只允许一个恢复目标；不要为重试更换恢复 PVC 身份。

## 已验证与未验证

已通过单节点 14 项和双节点 Kubernetes 12 项验收；具体构建、报告及限制统一记录在[能力与限制](../status_zh.md)。
尚不包含完整物理存储断电矩阵、在线扩容、应用一致性、72 小时长稳或自动基础设施 fencing。

全局默认现为 2 份（包含主卷），支持每个 PVC annotation 覆盖与多个从节点；provisioner 需启用 `--extra-create-metadata`。详见[副本数配置](replicas_zh.md)。
