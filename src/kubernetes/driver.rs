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
        let same_volume = volume.metadata.name.as_deref() == Some(policy.source_volume.as_str());
        if !(policy.operator_fenced || (same_volume && policy.node_abandonment_accepted))
            || !policy.rollback_accepted
        {
            return Err(Status::failed_precondition(
                "explicit fencing and rollback acknowledgements are required",
            ));
        }
        let id = volume
            .metadata
            .name
            .clone()
            .ok_or_else(|| Status::invalid_argument("missing recovery id"))?;
        if policy.source_volume == id {
            let valid = volume.metadata.uid.as_deref() == Some(&policy.source_uid)
                && policy.target_node == self.node
                && policy.target_epoch == volume.spec.writer_epoch
                && volume.spec.node_id == self.node
                && !policy.fence_lease_resource_version.is_empty();
            let initial_handoff_confirmed = volume
                .status
                .as_ref()
                .and_then(|s| s.failover.as_ref())
                .is_some_and(|s| {
                    s.source_epoch == policy.writer_epoch
                        && s.handoff_id == format!("{}:{}", policy.source_uid, policy.writer_epoch)
                        && s.to_node == self.node
                        && s.from_node != self.node
                        && matches!(
                            s.phase.as_str(),
                            "Freezing" | "Recovering" | "Rebuilding" | "Complete"
                        )
                });
            let namespace =
                std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into());
            let leases = Api::<k8s_openapi::api::coordination::v1::Lease>::namespaced(
                self.client.clone(),
                &namespace,
            );
            let lease = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                leases.get_opt(&crate::kubernetes::lease_api::name(&id)),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("writer Lease validation timed out"))?
            .map_err(internal)?;
            let holder = lease
                .as_ref()
                .and_then(crate::kubernetes::lease_api::holder);
            let allowed = (initial_handoff_confirmed
                && holder
                    == Some(crate::kubernetes::lease_api::fenced(policy.writer_epoch).as_str()))
                || holder
                    == Some(
                        crate::kubernetes::lease_api::identity(&self.node, policy.target_epoch)
                            .as_str(),
                    );
            return if valid && allowed {
                Ok(())
            } else if valid && holder.is_some() {
                Err(Status::failed_precondition(format!(
                    "same-volume recovery is not fenced or assigned to this node: {}",
                    crate::kubernetes::lease_api::FENCED_ERR
                )))
            } else {
                Err(Status::failed_precondition(
                    "same-volume recovery is not fenced or assigned to this node",
                ))
            };
        }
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
            && source.spec.followers().any(|p| p.node_id == self.node)
            && source.follower_status(&self.node).is_some_and(|s| {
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
    pub async fn renew_writer_lease(&self, volume: &LocalReplicaVolume) -> Result<(), Status> {
        let leases = Api::<k8s_openapi::api::coordination::v1::Lease>::namespaced(
            self.client.clone(),
            &std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into()),
        );
        let lease_registry = self.local(|a| Ok(a.writer_leases())).await?;
        self.renew_writer_lease_with_api(volume, &leases, &lease_registry)
            .await
    }
    pub async fn renew_writer_lease_into(
        &self,
        volume: &LocalReplicaVolume,
        lease_registry: &crate::kubernetes::writer_lease::WriterLeaseRegistry,
    ) -> Result<(), Status> {
        let leases = Api::<k8s_openapi::api::coordination::v1::Lease>::namespaced(
            self.client.clone(),
            &std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into()),
        );
        self.renew_writer_lease_with_api(volume, &leases, lease_registry)
            .await
    }
    async fn renew_writer_lease_with_api(
        &self,
        volume: &LocalReplicaVolume,
        leases: &Api<k8s_openapi::api::coordination::v1::Lease>,
        lease_registry: &crate::kubernetes::writer_lease::WriterLeaseRegistry,
    ) -> Result<(), Status> {
        let Some(policy) = volume
            .spec
            .failover
            .as_ref()
            .filter(|p| p.mode == "Automatic")
        else {
            return Ok(());
        };
        if volume.spec.node_id != self.node {
            return Ok(());
        }
        let id = volume
            .metadata
            .name
            .as_deref()
            .ok_or_else(|| Status::invalid_argument("volume name missing"))?;
        self.validate_recovery(volume).await?;
        let (_, deadline) = crate::kubernetes::lease_api::renew_with_deadline(
            leases,
            id,
            &self.node,
            volume.spec.writer_epoch,
            policy.lease_duration_seconds,
            volume
                .spec
                .recovery
                .as_ref()
                .filter(|r| r.source_volume == id)
                .map(|r| r.writer_epoch),
            volume.metadata.uid.as_deref(),
        )
        .await
        .map_err(Status::failed_precondition)?;
        if crate::kubernetes::writer_lease::boottime_ns() >= deadline {
            return Err(Status::unavailable(
                "writer renewal response arrived after deadline",
            ));
        }
        lease_registry
            .renew(id, volume.spec.writer_epoch, deadline)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        Ok(())
    }
    pub async fn reconcile(self) {
        use kube::api::{ListParams, Patch, PatchParams};
        use std::collections::HashMap;
        use std::time::Duration;
        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let writer_leases = self
            .local(|a| Ok(a.writer_leases()))
            .await
            .expect("local agent");
        let lease_targets: Arc<Mutex<HashMap<String, LocalReplicaVolume>>> = Default::default();
        let lease_notify = Arc::new(tokio::sync::Notify::new());
        let _lease_keeper = AbortOnDrop({
            let driver = self.clone();
            let targets = lease_targets.clone();
            let registry = writer_leases.clone();
            let notify = lease_notify.clone();
            tokio::spawn(async move {
                loop {
                    let snapshot: Vec<LocalReplicaVolume> = targets
                        .lock()
                        .map(|m| m.values().cloned().collect())
                        .unwrap_or_default();
                    if !snapshot.is_empty() {
                        let _ = futures::future::join_all(snapshot.into_iter().map(|vol| {
                            let driver = driver.clone();
                            let registry = registry.clone();
                            async move {
                                let Some(id) = vol.metadata.name.clone() else {
                                    return;
                                };
                                if let Err(e) =
                                    driver.renew_writer_lease_into(&vol, &registry).await
                                {
                                    if crate::kubernetes::lease_api::is_fenced_error(e.message()) {
                                        registry.fence_epoch(&id, vol.spec.writer_epoch);
                                    }
                                    eprintln!("writer lease {id}: {e}");
                                }
                            }
                        }))
                        .await;
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                        _ = notify.notified() => {}
                    }
                }
            })
        });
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
        const API_TIMEOUT: Duration = Duration::from_secs(15);
        loop {
            let mut reconcile_metric = crate::metrics::Operation::new("reconcile");
            let listed =
                match tokio::time::timeout(API_TIMEOUT, self.volumes.list(&ListParams::default()))
                    .await
                {
                    Ok(result) => result.map_err(|e| e.to_string()),
                    Err(_) => Err("volume list timed out".into()),
                };
            match listed {
                Ok(volumes) => {
                    reconcile_metric.finish(true);
                    let mut wake_leases = false;
                    if let Ok(mut targets) = lease_targets.lock() {
                        let mut desired = HashMap::new();
                        for volume in &volumes {
                            let Some(id) = volume.metadata.name.clone() else {
                                continue;
                            };
                            let deleting = volume.spec.delete_requested
                                || volume.metadata.deletion_timestamp.is_some();
                            if volume.spec.node_id == self.node
                                && !deleting
                                && volume.spec.retired_by.is_none()
                                && volume
                                    .spec
                                    .failover
                                    .as_ref()
                                    .is_some_and(|p| p.mode == "Automatic")
                            {
                                if targets.get(&id).is_none_or(|old| {
                                    old.spec.writer_epoch != volume.spec.writer_epoch
                                }) {
                                    wake_leases = true;
                                }
                                desired.insert(id, volume.clone());
                            }
                        }
                        *targets = desired;
                    }
                    if wake_leases {
                        lease_notify.notify_one();
                    }
                    for volume in volumes {
                        let Some(id) = volume.metadata.name.clone() else {
                            continue;
                        };
                        let owns_writer = volume.spec.node_id == self.node;
                        if !owns_writer {
                            let fenced_id = id.clone();
                            let _ = self
                                .local(move |agent| {
                                    agent.request_writer_fence(&fenced_id);
                                    Ok(())
                                })
                                .await;
                            if volume
                                .spec
                                .recovery
                                .as_ref()
                                .is_some_and(|r| r.source_volume == id)
                            {
                                let retire_id = id.clone();
                                if let Err(e) = self
                                    .local(move |agent| {
                                        agent
                                            .quarantine_writer(&retire_id)
                                            .map_err(|e| e.to_string())
                                    })
                                    .await
                                {
                                    eprintln!(
                                        "volume {id}: old local writer cleanup is waiting: {e}"
                                    );
                                    continue;
                                }
                            }
                        }
                        if let Some(runtime) = replication.as_mut() {
                            if owns_writer {
                                runtime.receiver.freeze(&id).unwrap_or_else(|e| {
                                    eprintln!("revoke former follower {id}: {e}")
                                });
                            }
                            if volume.spec.followers().any(|p| p.node_id == self.node) {
                                let result = tokio::task::block_in_place(|| {
                                    runtime
                                        .receive_state_on(&id, &volume, &self.node)
                                        .map_err(|e| e.to_string())
                                });
                                match result {
                                    Ok(state) => {
                                        if volume.follower_status(&self.node) != Some(&state) {
                                            let mut patch = serde_json::json!({"metadata":{"resourceVersion":volume.metadata.resource_version},"status":{"replica_statuses":{self.node.clone():state}}});
                                            if volume
                                                .spec
                                                .replica
                                                .as_ref()
                                                .is_some_and(|p| p.node_id == self.node)
                                            {
                                                patch["status"]["replica"] =
                                                    serde_json::to_value(&state).unwrap();
                                            }
                                            match tokio::time::timeout(
                                                API_TIMEOUT,
                                                self.volumes.patch_status(
                                                    &id,
                                                    &PatchParams::default(),
                                                    &Patch::Merge(patch),
                                                ),
                                            )
                                            .await
                                            {
                                                Ok(Ok(_)) => {}
                                                Ok(Err(e)) => {
                                                    reconcile_metric.finish(false);
                                                    eprintln!("replica {id} status: {e}");
                                                }
                                                Err(_) => {
                                                    reconcile_metric.finish(false);
                                                    eprintln!("replica {id} status: timed out");
                                                }
                                            }
                                        }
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
                                    let idle_volume = volume.clone();
                                    let due = self
                                        .local(move |a| {
                                            let Some(root) = a
                                                .replication_source(&job)
                                                .map_err(|e| e.to_string())?
                                            else {
                                                return Ok(None);
                                            };
                                            if idle_replicas_synced(&root, &idle_volume) {
                                                return Ok(None);
                                            }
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
                                        runtime.spawn_many(
                                            &id,
                                            root,
                                            volume.spec.followers().cloned().collect(),
                                        );
                                    } else if due.is_err() {
                                        reconcile_metric.finish(false);
                                    }
                                }
                            }
                        }
                        if !owns_writer {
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
                        let failover_recovery = spec.recovery.clone();
                        let phase = self
                            .local(move |agent| {
                                if spec.delete_requested {
                                    agent
                                        .delete(&task_id)
                                        .map(|_| "Deleted".to_string())
                                        .map_err(|e| e.to_string())
                                } else if spec.retired_by.is_some() {
                                    agent.retire(&task_id).map_err(|e| e.to_string())
                                } else if let Some(recovery) = failover_recovery.as_ref() {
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
                            replica_statuses: volume
                                .status
                                .as_ref()
                                .map(|s| s.replica_statuses.clone())
                                .unwrap_or_default(),
                            failover: volume.status.as_ref().and_then(|s| s.failover.clone()),
                        };
                        if desired.phase == "Deleted"
                            && volume.all_followers_deleted()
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
                        if volume.status.as_ref() != Some(&desired) {
                            match tokio::time::timeout(
                                API_TIMEOUT,
                                self.volumes.patch_status(
                                    &id,
                                    &PatchParams::default(),
                                    &Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":volume.metadata.resource_version},"status":{"phase":desired.phase,"reason":desired.reason,"observed_node":desired.observed_node}})),
                                ),
                            )
                            .await
                            {
                                Ok(Ok(_)) => {}
                                Ok(Err(e)) => {
                                    reconcile_metric.finish(false);
                                    eprintln!("volume {id} status reconcile: {e}");
                                }
                                Err(_) => {
                                    reconcile_metric.finish(false);
                                    eprintln!("volume {id} status reconcile: timed out");
                                }
                            }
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

fn idle_replicas_synced(
    root: &std::path::Path,
    volume: &super::cluster::LocalReplicaVolume,
) -> bool {
    let Ok(Some(checkpoint)) = crate::Volume::idle_checkpoint(root) else {
        return false;
    };
    volume.spec.followers().all(|follower| {
        volume
            .status
            .as_ref()
            .and_then(|s| s.replica_statuses.get(&follower.node_id))
            .is_some_and(|s| {
                s.phase == "Synced"
                    && s.backend_volume_id == checkpoint.volume_id
                    && s.writer_epoch == checkpoint.writer_epoch
                    && s.checkpoint_seq == checkpoint.checkpoint_seq
            })
    })
}

#[cfg(test)]
mod idle_tests {
    use super::*;
    #[tokio::test]
    async fn idle_requires_all_followers_exact_and_no_pending_pin() -> crate::Result<()> {
        let t = tempfile::tempdir()?;
        let root = t.path().join("v");
        let v = crate::Volume::init(&root, 8 << 20)?;
        let cp = v.snapshot()?;
        let mut volume: super::super::cluster::LocalReplicaVolume = serde_json::from_value(
            serde_json::json!({
                "apiVersion":"storage.localreplica.hann.in/v1alpha1", "kind":"LocalReplicaVolume",
                "metadata":{"name":"v"}, "spec":{"request_name":"v","size_bytes":8388608,"node_id":"a",
                "replica":{"node_id":"b","address":"b","server_name":"b","primary_certificate_sha256":"","interval_seconds":30},
                "additional_replicas":[{"node_id":"c","address":"c","server_name":"c","primary_certificate_sha256":"","interval_seconds":30}]}
            }),
        )?;
        assert!(!idle_replicas_synced(&root, &volume));
        let mut status = super::super::cluster::VolumeStatus::default();
        for node in ["b", "c"] {
            status.replica_statuses.insert(
                node.into(),
                super::super::cluster::ReplicaStatus {
                    node_id: node.into(),
                    phase: "Synced".into(),
                    backend_volume_id: cp.volume_id.clone(),
                    writer_epoch: cp.writer_epoch,
                    checkpoint_seq: cp.checkpoint_seq,
                    ..Default::default()
                },
            );
        }
        volume.status = Some(status);
        assert!(idle_replicas_synced(&root, &volume));
        for field in ["phase", "volume", "epoch", "sequence"] {
            let mut stale = volume.clone();
            let replica = stale
                .status
                .as_mut()
                .unwrap()
                .replica_statuses
                .get_mut("c")
                .unwrap();
            match field {
                "phase" => replica.phase = "Offline".into(),
                "volume" => replica.backend_volume_id.clear(),
                "epoch" => replica.writer_epoch += 1,
                _ => replica.checkpoint_seq += 1,
            }
            assert!(!idle_replicas_synced(&root, &stale));
        }
        let cp = v.rolling_begin(32).await?;
        assert!(!idle_replicas_synced(&root, &volume));
        v.rolling_ack(&cp)?;
        v.write(0, &[0; 512]).await?;
        assert!(!idle_replicas_synced(&root, &volume));
        Ok(())
    }
}
