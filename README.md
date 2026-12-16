# LocalReplica CSI

English | [简体中文](README_zh.md)

Kubernetes CSI storage with local I/O and asynchronous snapshot replication.

A storage component for Linux Kubernetes: workloads read and write a local qcow2 block device while complete snapshots are asynchronously replicated to other storage nodes. If the primary node fails, the volume can be recovered from the last complete replica through a controlled recovery process.

**Current stage: development and validation; unreleased and not production-ready.** Recovery may roll back acknowledged writes that have not yet been replicated, and requires the operator to confirm that the previous primary has been fenced. The replication interval is not a bound on potential data loss.

## Start here

**The linked documentation below is currently available in Chinese only.** This README is a translation of [README_zh.md](README_zh.md).

- [Installation and usage](docs/guides/kubernetes_zh.md): node requirements, deployment, two replicas, and failure recovery.
- [Monitoring and alerts](docs/guides/monitoring_zh.md): metrics, scrape configuration, dashboards, and essential fallback alerts.
- [Architecture](docs/architecture_zh.md): component responsibilities, state ownership, data flow, and failure semantics.
- [Capabilities and limitations](docs/status_zh.md): implemented features and validation evidence.
- [Development guide](CONTRIBUTING_zh.md): building, source navigation, and verification.
- [Documentation index](docs/README_zh.md): operational guides, protocol references, and test environments.
- [Changelog](CHANGELOG_zh.md): changes to project structure and behavior.

## How it works

```text
PVC → CSI Controller → LocalReplicaVolume (Kubernetes desired state)
                             ↓
                         Node agent
                             ↓
Pod → ext4 → Linux NBD → Local active qcow2 image
                             ↓ Periodic sealing
                     Immutable recovery point ──Async TLS──→ Complete replica on another node
```

A single `localreplica-csi` binary provides the controller, node agent, and diagnostic CLI. Kubernetes stores the desired volume placement, replica policy, and recovery authorization; nodes store images, commit records, and device inventories. Normal PVC usage does not require chaining internal CLI commands.

The component supports ext4, a single writer on one node, and 1–64 total data copies on distinct nodes. Volume capacity follows the PVC request and image format limits, without an artificial 1 GiB cap. The global default is two copies (one primary and one follower), with per-PVC annotation and StorageClass overrides; see [replica configuration](docs/guides/replicas_zh.md) (currently Chinese only). Multiple copies require node identity configuration.

## Build locally

Requires Linux, Rust 1.94+, a C compiler, Git, and `protoc`. Install the pinned preparation tool once with `cargo install patch-crate --version 0.1.13 --locked`. Building that tool may require pkg-config and OpenSSL/D-Bus development libraries. The Python deployment renderer requires PyYAML.

```sh
cargo patch-crate
cargo build --locked
cargo run --locked -- demo /tmp/localreplica-demo-new
```

The demo simulates two volumes in a new directory without mounting devices or starting Kubernetes. The directory must not already exist. Run `cargo patch-crate` again after `cargo clean`; see the dependency notes for patch maintenance. See the [development guide](CONTRIBUTING_zh.md) for tests and isolated VM validation.

## Project structure

```text
src/
  engine/          Volume layouts, backends, durable commits, references, and space budgets
  node/            NBD export and local online control interface
  replication/     Checkpoint transport, authorized reception, and background replication
  kubernetes/      CRDs, CSI, reconciliation, and node device inventories
  lib.rs           Library entry point and public types
  main.rs          Process roles and CLI dispatch
proto/             CSI protocol definitions
patches/           Local patches applied to official crate sources
deploy/            Container images and Kubernetes installation rendering
tests/             Cross-module regression tests
tools/             Isolated VM build and validation tools
docs/              Usage, design, reference, and validation documentation
```

## Validation scope

Regression tests cover volume commit recovery, replication, the NBD protocol, space budgets, and monitoring. Alerts are validated with promtool rule scenarios. Isolated VM tools reproduce real NBD/ext4, single-node CSI, and two-node failure scenarios; results are tied to a specific binary digest. [Testing entry point](docs/testing/README_zh.md)

Prometheus metrics, optional scrape configuration and alert rules, and a Grafana dashboard are provided. The full failure matrix, long-running tests, key rotation, and upgrade migration remain unfinished. Opt-in same-PVC failover, Kubernetes node-timeout handoff, post-failover replica rebuilding, bounded NBD I/O suspension across transient API blips (with zero disk I/O after lease expiry), closed-loop `NeedsRemount` recovery, and an optional fail-open Pod primary-placement Mutating Admission Webhook are implemented; see the [failover guide](docs/guides/failover_zh.md) (currently Chinese only). Synchronous replication, RWX, S3, and online expansion are not provided. [Roadmap](docs/roadmap_zh.md)

## GitHub Actions and image publishing

Testing and publishing are separate workflows: `tests.yml` validates pull requests and merge queue entries with Rust, documentation, Prometheus checks, and isolated VM E2E suites. The required-check gate passes only when all suites succeed. `publish.yml` listens for successful master/tag push test runs and checks out the exact tested commit before publishing. GitHub runners use QEMU TCG without KVM; their guest kernel comes from Ubuntu packages and may differ from local environments.

A confirmed manual run of the Publish images workflow from `master` can publish the current master image without E2E; regular pushes still wait for all test suites. The image build requires `libprotobuf-dev` for CSI `.proto` imports. Pushes to `master` publish `ghcr.io/<owner>/localreplica-csi:master`. A `vMAJOR.MINOR.PATCH` tag publishes both the matching version tag and `latest`, after the same E2E gate. Reports and serial logs are retained as seven-day Actions artifacts. See the [CI guide](docs/testing/ci_zh.md).

## License

LocalReplica is licensed under [Apache-2.0](LICENSE). See [dependency notes](docs/dependencies_zh.md) for third-party dependencies and local backend patches.
