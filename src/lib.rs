//! LocalReplica: local I/O with asynchronous checkpoint replication for Kubernetes.
//!
//! Modules are grouped by responsibility, with a shared public entry point.
pub mod engine;
pub mod kubernetes;
pub mod metrics;
pub mod node;
pub mod replication;

pub(crate) use engine::volume::{error, hash, open_image, open_qcow, valid_name};
pub use engine::{Layer, Result, State, Volume, demo};
pub(crate) use engine::{backend, durable, file_io};
pub use engine::{capacity, lifecycle, rolling};
pub use kubernetes::{agent, cluster, driver, store};
pub use node::{control, nbd};
pub use replication::{replica, replication_runtime, transport};

/// Generated CSI v1 wire types; service implementations live in `kubernetes`.
#[allow(clippy::doc_lazy_continuation, clippy::doc_overindented_list_items)]
pub mod csi {
    tonic::include_proto!("csi.v1");
}

#[cfg(test)]
pub(crate) use engine::volume::create_image;
