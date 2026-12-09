//! Agent-owned replication work; persistent pins and SQLite intents survive restart.
use crate::{
    Result, State,
    cluster::{LocalReplicaVolume, ReplicaStatus},
    error,
    replica::{Receiver, TlsFiles},
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub type Job = thread::JoinHandle<std::result::Result<State, String>>;
pub struct Runtime {
    pub directory: PathBuf,
    pub tls: TlsFiles,
    pub receiver: Receiver,
    pub jobs: HashMap<String, Job>,
    pub replica_root: PathBuf,
}
impl Runtime {
    pub fn start(directory: &Path, node: &str, root: &Path, address: &str) -> Result<Self> {
        let tls = TlsFiles::for_node(directory, node)?;
        crate::transport::credentials(&tls.cert, &tls.key, &tls.ca)?;
        let listener = std::net::TcpListener::bind(address)?;
        let receiver = Receiver::default();
        let service = receiver.clone();
        let server = tls.clone();
        thread::spawn(move || {
            loop {
                if let Err(e) = service.accept_once(&listener, &server) {
                    eprintln!("replica receive: {e}");
                }
            }
        });
        let replica_root = root.join("replicas");
        std::fs::create_dir_all(&replica_root)?;
        Ok(Self {
            directory: directory.into(),
            tls,
            receiver,
            jobs: HashMap::new(),
            replica_root,
        })
    }
    pub fn target(&self, id: &str) -> Result<PathBuf> {
        if !crate::cluster::valid_id(id) {
            return Err(error("invalid replica id"));
        }
        Ok(self.replica_root.join(id))
    }
    pub fn receive_state(&self, id: &str, volume: &LocalReplicaVolume) -> Result<ReplicaStatus> {
        let node = volume
            .spec
            .replica
            .as_ref()
            .ok_or_else(|| error("replica policy missing"))?
            .node_id
            .clone();
        self.receive_state_on(id, volume, &node)
    }
    pub fn receive_state_on(
        &self,
        id: &str,
        volume: &LocalReplicaVolume,
        node: &str,
    ) -> Result<ReplicaStatus> {
        let policy = volume
            .spec
            .followers()
            .find(|p| p.node_id == node)
            .ok_or_else(|| error("replica policy missing"))?;
        let root = if volume.spec.failover.is_some() {
            self.replica_root
                .join(format!("{id}-epoch-{}", volume.spec.writer_epoch))
        } else {
            self.target(id)?
        };
        let deleting = volume.spec.delete_requested || volume.metadata.deletion_timestamp.is_some();
        if deleting && volume.status.as_ref().is_none_or(|s| s.phase != "Deleted") {
            return Ok(ReplicaStatus {
                node_id: policy.node_id.clone(),
                phase: "DeletePending".into(),
                ..Default::default()
            });
        }
        if deleting {
            self.receiver.delete(id, &root)?;
            return Ok(ReplicaStatus {
                node_id: policy.node_id.clone(),
                phase: "Deleted".into(),
                observed_at: now(),
                ..Default::default()
            });
        }
        let frozen = volume.spec.retired_by.is_some()
            || volume
                .status
                .as_ref()
                .and_then(|s| s.failover.as_ref())
                .is_some_and(|f| {
                    f.phase == "Freezing" && f.source_epoch == volume.spec.writer_epoch
                });
        if frozen {
            self.receiver.freeze(id)?;
        } else {
            self.receiver
                .authorize_generation(id, &root, &policy.primary_certificate_sha256)?;
        }
        let path = root.join("state.json");
        if !path.exists() {
            return Ok(ReplicaStatus {
                node_id: policy.node_id.clone(),
                phase: "Waiting".into(),
                ..Default::default()
            });
        }
        // Taking the volume lock checks for a complete, quiescent on-disk state.
        // While not frozen, an active receiver legitimately holds LOCK; keep
        // the previously reported follower status instead of logging an error.
        let volume_handle = match crate::Volume::open(&root) {
            Ok(v) => v,
            Err(e) if !frozen && is_lock_contended(&*e) => {
                return Ok(volume.follower_status(node).cloned().unwrap_or_else(|| {
                    ReplicaStatus {
                        node_id: policy.node_id.clone(),
                        phase: "Waiting".into(),
                        ..Default::default()
                    }
                }));
            }
            Err(e) => return Err(e),
        };
        let state = volume_handle.state()?;
        if state.writer_epoch != volume.spec.writer_epoch {
            return Err(error(
                "replica writer epoch does not match desired generation",
            ));
        }
        Ok(ReplicaStatus {
            node_id: policy.node_id.clone(),
            phase: if frozen {
                "Frozen".into()
            } else {
                "Synced".into()
            },
            checkpoint_seq: state.checkpoint_seq,
            checkpoint_created_at: state.checkpoint_created_at,
            writer_epoch: state.writer_epoch,
            backend_volume_id: state.volume_id,
            observed_at: 0,
            reason: String::new(),
        })
    }
    pub fn spawn(&mut self, id: &str, root: PathBuf, policy: crate::cluster::ReplicaPolicy) {
        self.spawn_many(id, root, vec![policy]);
    }
    pub fn spawn_many(
        &mut self,
        id: &str,
        root: PathBuf,
        policies: Vec<crate::cluster::ReplicaPolicy>,
    ) {
        let tls = self.tls.clone();
        let key = id.to_string();
        let task = key.clone();
        self.jobs.insert(
            key,
            thread::spawn(move || {
                crate::replica::replicate_many(&root, &task, &policies, &tls)
                    .map_err(|e| e.to_string())
            }),
        );
    }
}
pub const RETRY_INTERVAL: Duration = Duration::from_secs(2);

fn is_lock_contended(err: &(dyn std::error::Error + 'static)) -> bool {
    matches!(
        err.downcast_ref::<std::fs::TryLockError>(),
        Some(std::fs::TryLockError::WouldBlock)
    ) || err
        .downcast_ref::<std::io::Error>()
        .is_some_and(|e| e.kind() == std::io::ErrorKind::WouldBlock)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        FailoverStatus, LocalReplicaVolume, ReplicaPolicy, VolumeSpec, VolumeStatus,
    };
    use std::collections::BTreeMap;

    #[test]
    fn receive_state_on_treats_active_receiver_lock_as_non_error_unless_frozen() -> Result<()> {
        let t = tempfile::tempdir()?;
        let replica_root = t.path().join("replicas");
        std::fs::create_dir_all(&replica_root)?;
        let id = "vol-lock-test";
        let vol_dir = replica_root.join(id);
        let locked = crate::Volume::init(&vol_dir, 8 << 20)?;
        let state = locked.state()?;
        let runtime = Runtime {
            directory: t.path().into(),
            tls: TlsFiles {
                cert: t.path().join("coal.pem"),
                key: t.path().join("coal.key"),
                ca: t.path().join("ca.pem"),
            },
            receiver: Receiver::default(),
            jobs: HashMap::new(),
            replica_root,
        };
        let existing = ReplicaStatus {
            node_id: "coal".into(),
            phase: "Synced".into(),
            checkpoint_seq: 42,
            checkpoint_created_at: 1700000000,
            writer_epoch: 1,
            backend_volume_id: state.volume_id.clone(),
            observed_at: 0,
            reason: String::new(),
        };
        let mut volume = LocalReplicaVolume::new(
            id,
            VolumeSpec {
                request_name: "pvc-lock".into(),
                size_bytes: 8 << 20,
                node_id: "nifty".into(),
                writer_epoch: 1,
                delete_requested: false,
                replica: Some(ReplicaPolicy {
                    node_id: "coal".into(),
                    address: "127.0.0.1:7443".into(),
                    server_name: "coal".into(),
                    primary_certificate_sha256: "a".repeat(64),
                    interval_seconds: 30,
                }),
                additional_replicas: vec![],
                failover: None,
                recovery: None,
                retired_by: None,
            },
        );
        volume.status = Some(VolumeStatus {
            phase: "Staged".into(),
            reason: String::new(),
            observed_node: "nifty".into(),
            replica: Some(existing.clone()),
            replica_statuses: BTreeMap::from([("coal".into(), existing.clone())]),
            failover: None,
        });

        // While LOCK is held by an active receive and not frozen, preserve existing status.
        assert_eq!(runtime.receive_state_on(id, &volume, "coal")?, existing);

        // Once freezing for failover, lock contention must still fail closed.
        volume.status.as_mut().unwrap().failover = Some(FailoverStatus {
            phase: "Freezing".into(),
            source_epoch: 1,
            ..Default::default()
        });
        assert!(runtime.receive_state_on(id, &volume, "coal").is_err());

        drop(locked);
        Ok(())
    }
}
