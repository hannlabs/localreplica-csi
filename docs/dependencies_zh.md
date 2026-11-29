# 依赖与本地补丁

应用依赖版本由 `Cargo.lock` 固定，构建和测试使用 `--locked`。协议代码来自 `proto/csi.proto`，由 build.rs 使用 tonic/prost 和系统 protoc 生成。

## qcow2-rs

项目依赖官方 `qcow2-rs = "=0.1.6"`，使用 Cargo `[patch.crates-io]` 将其替换为 `patch-crate` 生成的源码。仓库只保存[补丁文件](../patches/qcow2-rs+0.1.6.patch)，不保存完整第三方源码或依赖远端 fork。

```toml
[dependencies]
qcow2-rs = "=0.1.6"

[package.metadata.patch]
crates = ["qcow2-rs"]

[patch.crates-io]
qcow2-rs = { path = "target/patch/qcow2-rs-0.1.6" }
```

生成目录位于仓库根目录的 `target/patch/`，由 `.gitignore` 和 `.dockerignore` 排除。最终编译的是官方源码加本地补丁，并非未经修改的 crates.io 包。

## 构建准备

首次安装固定版本的工具：

```sh
cargo install patch-crate --version 0.1.13 --locked
```

工具使用 Git 应用补丁；编译工具本身需要 C 工具链、pkg-config，以及 OpenSSL/D-Bus 开发库。Debian 系环境通常对应 `git pkg-config libssl-dev libdbus-1-dev`。这属于构建准备依赖，不进入运行时镜像。

在仓库根目录运行：

```sh
cargo patch-crate
cargo build --locked
cargo test --locked
```

`patch-crate` 会从官方 crate 解析并生成 `target/patch/qcow2-rs-0.1.6`，再应用补丁。首次 checkout、生成目录被删除或执行 `cargo clean` 后，需要重新准备；`build.rs` 不负责生成依赖。工具自身可能访问 crates.io 索引，不保证与 Cargo 的 `--offline` 行为相同。准备完成且依赖已经缓存后，正常构建与测试可使用 `--offline`。

已有生成目录时工具会跳过应用补丁。修改 `.patch` 后需要显式重建：

```sh
cargo patch-crate --force
```

`--force` 会清理整个 `target/patch/` 再生成；不要在生成目录中保留未导出的手动修改。

## 补丁范围与维护

当前补丁只修改两个源文件，共 17 行新增：

- `src/cache.rs`：增加内部 `discard()`，清除缓存 dirty 标记并释放缓存项，不执行磁盘 I/O。
- `src/dev.rs`：增加消费式 `Qcow2Dev::abort()`，丢弃当前缓存并递归释放 backing 设备。

`src/engine/backend.rs` 独占后端实例，显式完成刷盘后或发生错误后通过消费式 abort 释放资源。该接口只能在没有在途 I/O 的条件下调用；它不修复磁盘，也不允许错误实例继续服务。

若需要更新补丁，在生成目录内修改，然后执行：

```sh
cargo patch-crate qcow2-rs
cargo patch-crate --force
cargo test --locked
```

第一个命令生成或更新 `patches/qcow2-rs+0.1.6.patch`，第二个命令验证从干净官方源码可以重建。提交 `.patch`、配置、必要的锁文件和测试，不提交生成的完整源码。版本升级时同步依赖版本、生成路径及补丁文件名，并重新审查 diff 和运行故障回归。

官方 crate 的 MIT/Apache-2.0 许可证随下载源码保留。补丁不是生产可靠性认证；升级需要审计 abort、短 I/O、元数据刷盘和析构行为，执行后端隔离、提交恢复、NBD 与必要的 VM 故障验收。

## Docker 与持续集成

[Dockerfile](../deploy/Dockerfile)安装固定工具，复制项目后先运行 `cargo patch-crate`，再运行 `cargo build --release --locked`；运行阶段只复制二进制并安装运行依赖。CI 使用同样顺序，不能只恢复 Cargo registry 缓存就假定补丁源码已存在。

## 其他关键依赖

- kube/k8s-openapi：Kubernetes API、CRD 生成和对象操作。
- tonic/prost：CSI gRPC；wire 类型与手写服务实现分离。
- rusqlite bundled：节点设备、挂载和复制任务清单。
- rustls：mTLS 传输；身份配置见[复制服务参考](reference/replication-service_zh.md)。

容器运行时还需要 e2fsprogs。Python、QEMU、内核包与 k3s 属于渲染或验收工具依赖，不是 LocalReplica 复制数据面的外部进程。
