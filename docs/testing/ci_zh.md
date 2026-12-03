# GitHub Actions CI 与发布

测试工作流位于 `.github/workflows/tests.yml`，镜像发布工作流位于 `.github/workflows/publish.yml`。测试 workflow 复用仓库现有的 VM 启动、安装清单渲染、PVC 生命周期及故障场景；发布 workflow 只在对应 Tests workflow 成功后构建并推镜像。

## 触发与门禁

- `pull_request`、`merge_group`：Rust fmt/clippy/test、文档链接、Prometheus 规则和三套 E2E。
- Tests workflow 在 `master` 与 `v*` tag 的 push 上运行完整验证。
- workflow 显示名称为 `Tests`；发布 workflow 通过 `workflow_run` 订阅此名称，只有成功结论才进入发布判断。
- 独立 Publish images workflow 监听 Tests 完成事件，只接受成功的 push run；master 发布 `master`，`vMAJOR.MINOR.PATCH` 发布版本 tag 与 `latest`。它 checkout 的是已通过测试的精确 commit SHA。
- Publish images 也支持手动触发：必须从 `master` 分支运行并勾选 `confirm_publish`。这会跳过 E2E 并发布手动运行所选的当前 master HEAD，仅用于用户明确接受快速发布的情况；其它分支或未勾选确认都会跳过发布。
- `workflow_dispatch`：手动验证，不发布镜像。

`PR required checks` 汇总 job 只有在所有检查与 E2E job 成功时才通过。仓库保护规则应把 workflow 的 **PR required checks** job 配为必需状态检查；具体 check 名称以 GitHub Actions 页面显示为准。

PR 和 merge queue 对每个提交并行运行：

1. `single`：真实 k3s/CSI，3 GiB PVC，挂载 agent 重启、高文件偏移、重挂载和 Retain。
2. `recovery`：两个 k3s 节点、Flannel、mTLS 异步复制、断网重试、隔离旧主及恢复接管。
3. `faults`：两个 Linux VM 的断链、低空间、源端 ENOSPC 和 QEMU SIGKILL 恢复。

各 E2E 使用独立输出目录，失败报告和受控日志作为 7 天 artifact 上传。测试私钥、磁盘镜像和完整 VM 目录不上传。

## GitHub runner 与本地差异

工作负载本身继续由仓库脚本在 QEMU TCG guest 里运行；CI 不要求 `/dev/kvm`，不使用 runner 的宿主 NBD，不连接生产集群。宿主 Ubuntu 24.04 动态获取当前 generic guest kernel/module 包，并下载固定版本 k3s 和固定版本测试容器镜像。当前 guest kernel 与本地可能不同；报告和日志记录实际结果，不能假设测试结果等同于本地内核。

工具同时识别内核模块的 zstd、xz、gzip 和未压缩格式。将来若 runner 包布局、guest kernel ABI、e1000/virtio-rng/nbd 模块依赖变化，环境准备或启动步骤可能需要更新。CI 固定 ubuntu-24.04 runner、Rust 1.94、k3s v1.32.5+k3s1 及测试镜像版本，以减少漂移；guest kernel 仍随 Ubuntu 仓库更新。临时失败可通过重跑 job 区分宿主资源抖动与代码问题，不应仅凭重跑成功忽略首次数据校验失败。

## 发布规则

- branch push：`ghcr.io/<owner>/localreplica-csi:master`
- SemVer tag `v1.2.3`：`ghcr.io/<owner>/localreplica-csi:v1.2.3` 和 `:latest`
- 非 SemVer `v*` tag 会拒绝发布。

发布 workflow 使用 `GITHUB_TOKEN` 与 `packages: write`，不需要长期 PAT。GHCR package 首次发布后的公开/私有可见性按组织设置处理；工作流不自动公开 package。镜像只构建 `linux/amd64`。

## 本地复用

在干净的 Ubuntu 24.04 runner 或同等 Linux 环境，可复用相同入口：

```sh
bash tools/ci/prepare-vm.sh /tmp/localreplica-vm-assets
cargo install patch-crate --version 0.1.13 --locked
cargo patch-crate
cargo build --release --locked

# 需要 k3s 和离线镜像包：使用 --k3s/--images 指定。
bash tools/ci/run-e2e.sh single /tmp/localreplica-vm-assets /tmp/localreplica-e2e
```

`prepare-vm.sh` 从 runner 的 apt 源解包 guest kernel/modules，使用 TCG，无需特权容器、host k3s 或宿主 NBD。测试输出目录必须全新。

在同一套工作流改动中，本地已对三条 suite 执行 VM 资产准备路径：单节点、双节点 `--prepare-only` 和 fault-initramfs 构建均通过。CI 上的实际 k3s 启动、GHCR 权限和镜像拉取结果只能由 GitHub Actions 首次运行确认；本地检查不会伪造这些远端执行结果。

新增 `failover` 双 QEMU 场景，与本地 `bash tools/ci/run-e2e.sh failover ASSETS OUTPUT` 共用入口。旧 VM 继续运行，仅断开网卡；短暂异常不接管，持续 NotReady/Unknown 达到配置超时且 Lease 过期后自动交接，再核对同 PVC/PV/volumeHandle、校验和和旧节点返回后的副本重建。Rust HTTP fixture 覆盖中途重启、CAS 竞态、超时取消及第二次接管。
