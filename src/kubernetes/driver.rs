#![allow(clippy::result_large_err)] // tonic requires Status by value.
use crate::{
    agent::Agent,
    cluster::{LocalReplicaVolume, NAMESPACE},
};
use kube::{Api, Client};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use tonic::{Response, Status};
#[derive(Clone)]
pub struct Driver {
    pub node: String,
    pub client: Client,
    pub volumes: Api<LocalReplicaVolume>,
    pub agent: Option<Arc<Mutex<Agent>>>,
    pub controller: bool,
}
pub fn response<T>(v: T) -> Result<Response<T>, Status> {
    Ok(Response::new(v))
}
pub fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}
impl Driver {
    pub fn controller(client: Client) -> Self {
        Self {
            node: String::new(),
            client: client.clone(),
            volumes: Api::namespaced(
                client,
                &std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into()),
            ),
            agent: None,
            controller: true,
        }
    }
    pub fn node(client: Client, agent: Agent) -> Self {
        Self {
            node: agent.node.clone(),
            client: client.clone(),
            volumes: Api::namespaced(
                client,
                &std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into()),
            ),
            agent: Some(Arc::new(Mutex::new(agent))),
            controller: false,
        }
    }
    pub async fn local<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Agent) -> Result<T, String> + Send + 'static,
    ) -> Result<T, Status> {
        let agent = self
            .agent
            .clone()
            .ok_or_else(|| Status::failed_precondition("not a node service"))?;
        tokio::task::spawn_blocking(move || {
            operation(
                &mut *agent
                    .lock()
                    .map_err(|_| "agent state poisoned".to_string())?,
            )
        })
        .await
        .map_err(internal)?
        .map_err(Status::failed_precondition)
    }
    pub async fn validate_recovery(&self, volume: &LocalReplicaVolume) -> Result<(), Status> {
        let Some(policy) = volume.spec.recovery.clone() else {
            return Ok(());
        };
        if !policy.operator_fenced || !policy.rollback_accepted {
            return Err(Status::failed_precondition(
                "explicit fencing and rollback acknowledgements are required",
            ));
        }
        let id = volume
            .metadata
            .name
            .clone()
            .ok_or_else(|| Status::invalid_argument("missing recovery id"))?;
        let local_id = id.clone();
        if self
            .local(move |a| {
                a.volume_path(&local_id)
                    .map(|p| p.join("state.json").exists())
                    .map_err(|e| e.to_string())
            })
            .await?
        {
            return Ok(());
        }
        let source = self
            .volumes
            .get(&policy.source_volume)
            .await
            .map_err(internal)?;
        let valid = source.metadata.uid.as_deref() == Some(&policy.source_uid)
            && source.spec.retired_by.as_deref() == Some(&id)
            && source
                .spec
                .replica
                .as_ref()
                .is_some_and(|p| p.node_id == self.node)
            && source
                .status
                .as_ref()
                .and_then(|s| s.replica.as_ref())
                .is_some_and(|s| {
                    s.phase == "Frozen"
                        && s.backend_volume_id == policy.backend_volume_id
                        && s.writer_epoch == policy.writer_epoch
                        && s.checkpoint_seq >= policy.minimum_checkpoint
                });
        if !valid {
            return Err(Status::failed_precondition(
                "source retirement and frozen recovery point are not confirmed",
            ));
        }
        Ok(())
    }
    pub async fn reconcile(self) {
        use kube::api::{ListParams, Patch, PatchParams};
        let mut replication = match std::env::var_os("LOCALREPLICA_TLS_DIR") {
            Some(directory) => {
                let root = self
                    .local(|a| Ok(a.root.clone()))
                    .await
                    .expect("local agent");
                match crate::replication_runtime::Runtime::start(
                    Path::new(&directory),
                    &self.node,
                    &root,
                    &std::env::var("LOCALREPLICA_REPLICA_LISTEN")
                        .unwrap_or_else(|_| "0.0.0.0:7443".into()),
                ) {
                    Ok(r) => Some(r),
                    Err(e) => {
                        eprintln!("replication initialization failed: {e}");
                        return;
                    }
                }
            }
            None => None,
        };
        loop {
            let mut reconcile_metric = crate::metrics::Operation::new("reconcile");
            match self.volumes.list(&ListParams::default()).await {
                Ok(volumes) => {
                    reconcile_metric.finish(true);
                    for volume in volumes {
                        let Some(id) = volume.metadata.name.clone() else {
                            continue;
                        };
                        if let Some(runtime) = replication.as_mut() {
                            if volume
                                .spec
                                .replica
                                .as_ref()
                                .is_some_and(|p| p.node_id == self.node)
                            {
                                let result = tokio::task::block_in_place(|| {
                                    runtime
                                        .receive_state(&id, &volume)
                                        .map_err(|e| e.to_string())
                                });
                                match result {
                                    Ok(state) => {
                                        if volume.status.as_ref().and_then(|s| s.replica.as_ref())
                                            != Some(&state)
                                            && let Err(e)=self.volumes.patch_status(&id,&PatchParams::default(),&Patch::Merge(serde_json::json!({"status":{"replica":state}}))).await {reconcile_metric.finish(false);eprintln!("replica {id} status: {e}");}
                                    }
                                    Err(e) => {
                                        reconcile_metric.finish(false);
                                        eprintln!("replica {id}: {e}");
                                    }
                                }
                                continue;
                            }
                            if volume.spec.node_id == self.node
                                && let Some(policy) = volume.spec.replica.clone()
                            {
                                if runtime.jobs.get(&id).is_some_and(|j| j.is_finished()) {
                                    let result =
                                        runtime.jobs.remove(&id).unwrap().join().unwrap_or_else(
                                            |_| Err("replication worker panic".into()),
                                        );
                                    let job = id.clone();
                                    let interval = policy.interval_seconds;
                                    if let Err(e) = self
                                        .local(move |a| {
                                            a.store
                                                .finish_replication(
                                                    &job,
                                                    crate::replication_runtime::now(),
                                                    interval,
                                                    &result,
                                                )
                                                .map_err(|e| e.to_string())
                                        })
                                        .await
                                    {
                                        reconcile_metric.finish(false);
                                        eprintln!("replica job completion {id}: {e}");
                                    }
                                }
                                let deleting = volume.spec.delete_requested
                                    || volume.metadata.deletion_timestamp.is_some()
                                    || volume.spec.retired_by.is_some();
                                if deleting && runtime.jobs.contains_key(&id) {
                                    continue;
                                }
                                if !deleting
                                    && !runtime.jobs.contains_key(&id)
                                    && runtime.jobs.len() < 2
                                {
                                    let job = id.clone();
                                    let due = self
                                        .local(move |a| {
                                            let Some(root) = a
                                                .replication_source(&job)
                                                .map_err(|e| e.to_string())?
                                            else {
                                                return Ok(None);
                                            };
                                            a.store
                                                .start_replication(
                                                    &job,
                                                    crate::replication_runtime::now(),
                                                )
                                                .map(|due| due.then_some(root))
                                                .map_err(|e| e.to_string())
                                        })
                                        .await;
                                    if let Ok(Some(root)) = due {
                                        runtime.spawn(&id, root, policy);
                                    } else if due.is_err() {
                                        reconcile_metric.finish(false);
                                    }
                                }
                            }
                        }
                        if volume.spec.node_id != self.node {
                            continue;
                        }
                        let Some(id) = volume.metadata.name.clone() else {
                            continue;
                        };
                        if let Err(e) = self.validate_recovery(&volume).await {
                            reconcile_metric.finish(false);
                            eprintln!("recovery {id}: {e}");
                            continue;
                        }
                        let task_id = id.clone();
                        let mut spec = volume.spec.clone();
                        spec.delete_requested |= volume.metadata.deletion_timestamp.is_some();
                        let phase = self
                            .local(move |agent| {
                                if spec.delete_requested {
                                    agent
                                        .delete(&task_id)
                                        .map(|_| "Deleted".to_string())
                                        .map_err(|e| e.to_string())
                                } else if spec.retired_by.is_some() {
                                    agent.retire(&task_id).map_err(|e| e.to_string())
                                } else if let Some(recovery) = spec.recovery.as_ref() {
                                    agent
                                        .prepare_recovery(&task_id, spec.size_bytes, recovery)
                                        .and_then(|_| {
                                            agent.reconcile_volume(&task_id, spec.size_bytes)
                                        })
                                        .map_err(|e| e.to_string())
                                } else {
                                    agent
                                        .reconcile_volume(&task_id, spec.size_bytes)
                                        .map_err(|e| e.to_string())
                                }
                            })
                            .await;
                        if phase.is_err() {
                            reconcile_metric.finish(false);
                        }
                        let (phase, reason) = match phase {
                            Ok(p) => (p, String::new()),
                            Err(e) => ("Degraded".into(), e.message().into()),
                        };
                        let desired = crate::cluster::VolumeStatus {
                            phase,
                            reason,
                            observed_node: self.node.clone(),
                            replica: volume.status.as_ref().and_then(|s| s.replica.clone()),
                        };
                        if desired.phase == "Deleted"
                            && volume.spec.replica.as_ref().is_none_or(|_| {
                                volume
                                    .status
                                    .as_ref()
                                    .and_then(|s| s.replica.as_ref())
                                    .is_some_and(|s| s.phase == "Deleted")
                            })
                            && volume.metadata.deletion_timestamp.is_some()
                        {
                            if let Err(e) =
                                crate::cluster::release_protection(&self.volumes, &id).await
                            {
                                reconcile_metric.finish(false);
                                eprintln!("volume {id} finalizer: {e}");
                            }
                            continue;
                        }
                        if volume.status.as_ref() != Some(&desired)
                            && let Err(e) = self
                                .volumes
                                .patch_status(
                                    &id,
                                    &PatchParams::default(),
                                    &Patch::Merge(serde_json::json!({"status":{"phase":desired.phase,"reason":desired.reason,"observed_node":desired.observed_node}})),
                                )
                                .await
                        {
                            reconcile_metric.finish(false);
                            eprintln!("volume {id} status reconcile: {e}");
                        }
                    }
                }
                Err(e) => eprintln!("volume watch/relist: {e}"),
            }
            drop(reconcile_metric);
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }
    pub async fn serve(self, path: &Path) -> crate::Result<()> {
        // Bind explicitly configured metrics before announcing the CSI service.
        // Default-off for diagnostic CLI; deployment templates enable it.
        struct MetricsTasks(Option<(tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>)>);
        impl Drop for MetricsTasks {
            fn drop(&mut self) {
                if let Some((a, b)) = &self.0 {
                    a.abort();
                    b.abort();
                }
            }
        }
        let _metrics_tasks = MetricsTasks(
            if let Ok(address) = std::env::var("LOCALREPLICA_METRICS_LISTEN") {
                let listener = tokio::net::TcpListener::bind(address).await?;
                let exporter = crate::metrics::Exporter::new(if self.controller {
                    "controller"
                } else {
                    "node"
                });
                let sampler =
                    tokio::spawn(super::monitoring::collect(self.clone(), exporter.clone()));
                let server = tokio::spawn(async move {
                    if let Err(e) = exporter.serve(listener).await {
                        eprintln!("metrics server: {e}");
                    }
                });
                Some((sampler, server))
            } else {
                None
            },
        );
        use crate::csi::{
            controller_server::ControllerServer, identity_server::IdentityServer,
            node_server::NodeServer,
        };
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};
        use tokio_stream::wrappers::UnixListenerStream;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if let Ok(m) = std::fs::symlink_metadata(path) {
            if !m.file_type().is_socket() {
                return Err(crate::error("CSI path is not a socket"));
            }
            std::fs::remove_file(path)?;
        }
        let listener = tokio::net::UnixListener::bind(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660))?;
        tonic::transport::Server::builder()
            .add_service(IdentityServer::new(self.clone()))
            .add_service(ControllerServer::new(self.clone()))
            .add_service(NodeServer::new(self))
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
                let mut term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("install SIGTERM handler");
                tokio::select! { _=term.recv()=>{}, _=tokio::signal::ctrl_c()=>{} }
            })
            .await?;
        Ok(())
    }
}
pub fn capability(c: &crate::csi::VolumeCapability) -> Result<(), Status> {
    use crate::csi::volume_capability::{AccessType, access_mode::Mode};
    if c.access_mode.as_ref().is_none_or(|m| {
        !matches!(
            Mode::try_from(m.mode),
            Ok(Mode::SingleNodeWriter | Mode::SingleNodeSingleWriter)
        )
    }) {
        return Err(Status::invalid_argument(
            "only single node writer is supported",
        ));
    }
    match c.access_type.as_ref() {
        Some(AccessType::Mount(m))
            if (m.fs_type.is_empty() || m.fs_type == "ext4")
                && m.mount_flags.is_empty()
                && m.volume_mount_group.is_empty() =>
        {
            Ok(())
        }
        _ => Err(Status::invalid_argument(
            "only ext4 without custom mount flags or mount group is supported",
        )),
    }
}
