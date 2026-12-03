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
        let state = crate::Volume::open(&root)?.state()?;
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
