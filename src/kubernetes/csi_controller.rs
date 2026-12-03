use super::driver::Driver;
use crate::csi::*;
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl controller_server::Controller for Driver {
    async fn create_volume(
        &self,
        request: Request<CreateVolumeRequest>,
    ) -> Result<Response<CreateVolumeResponse>, Status> {
        use crate::{
            cluster::{FailoverPolicy, LocalReplicaVolume, TOPOLOGY, VolumeSpec},
            driver::{capability, internal, response},
        };
        use kube::api::PostParams;
        use sha2::{Digest, Sha256};
        if !self.controller {
            return Err(Status::failed_precondition("controller role required"));
        }
        let mut r = request.into_inner();
        if r.name.is_empty()
            || r.volume_capabilities.is_empty()
            || r.volume_content_source.is_some()
        {
            return Err(Status::invalid_argument(
                "name and supported capabilities required; clone unsupported",
            ));
        }
        for c in &r.volume_capabilities {
            capability(c)?;
        }
        let range = r.capacity_range.unwrap_or_default();
        let bytes = crate::capacity::requested(range.required_bytes, range.limit_bytes)
            .map_err(|e| Status::out_of_range(e.to_string()))?;
        let id = format!("vol-{:x}", Sha256::digest(r.name.as_bytes()))[..52].to_string();
        if r.parameters
            .contains_key("csi.storage.k8s.io/pvc/namespace")
            != r.parameters.contains_key("csi.storage.k8s.io/pvc/name")
        {
            return Err(Status::invalid_argument(
                "PVC namespace and name metadata must be supplied together",
            ));
        }
        let pvc = if let (Some(ns), Some(name)) = (
            r.parameters.get("csi.storage.k8s.io/pvc/namespace"),
            r.parameters.get("csi.storage.k8s.io/pvc/name"),
        ) {
            let claim = kube::Api::<k8s_openapi::api::core::v1::PersistentVolumeClaim>::namespaced(
                self.client.clone(),
                ns,
            )
            .get(name)
            .await
            .map_err(internal)?;
            let expected_uid = r
                .parameters
                .get("csi.storage.k8s.io/pvc/uid")
                .map(String::as_str)
                .or_else(|| r.name.strip_prefix("pvc-"));
            if expected_uid.is_some_and(|uid| claim.metadata.uid.as_deref() != Some(uid)) {
                return Err(Status::failed_precondition("PVC identity changed"));
            }
            claim
                .metadata
                .annotations
                .and_then(|a| a.get("localreplica.hann.in/replicas").cloned())
        } else {
            None
        };
        if let Some(value) = pvc.as_ref() {
            r.parameters.insert("replicas".into(), value.clone());
        }
        let sorted_parameters: std::collections::BTreeMap<_, _> = r.parameters.iter().collect();
        let parameter_hash = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&sorted_parameters).map_err(internal)?)
        );
        if let Some(existing) = self.volumes.get_opt(&id).await.map_err(internal)? {
            if existing
                .metadata
                .annotations
                .as_ref()
                .and_then(|a| a.get("localreplica.hann.in/provisioning-parameters-sha256"))
                == Some(&parameter_hash)
            {
                if existing.spec.request_name != r.name
                    || existing.spec.delete_requested
                    || existing.spec.retired_by.is_some()
                    || existing.spec.size_bytes < range.required_bytes as u64
                    || (range.limit_bytes > 0
                        && existing.spec.size_bytes > range.limit_bytes as u64)
                {
                    return Err(Status::already_exists("incompatible existing volume"));
                }
                return response(created_volume(&existing));
            }
            return Err(Status::already_exists(
                "provisioning parameters or PVC replica annotation changed; replica count is fixed at creation",
            ));
        }

        let topology = r
            .accessibility_requirements
            .as_ref()
            .and_then(|t| {
                t.preferred
                    .iter()
                    .chain(t.requisite.iter())
                    .find_map(|v| v.segments.get(TOPOLOGY))
            })
            .cloned()
            .or_else(|| r.parameters.get("node").cloned())
            .ok_or_else(|| {
                Status::invalid_argument("node topology required; use WaitForFirstConsumer")
            })?;
        let count = super::replica_config::count(
            pvc.as_deref(),
            r.parameters.get("replicas").map(String::as_str),
            std::env::var("LOCALREPLICA_DEFAULT_REPLICAS")
                .ok()
                .as_deref(),
        )
        .map_err(Status::invalid_argument)?;
        let mut followers = Vec::new();
        if count > 1 {
            let directory = std::env::var_os("LOCALREPLICA_TLS_DIR").ok_or_else(|| {
                Status::failed_precondition("replication TLS directory is not configured")
            })?;
            let directory = std::path::Path::new(&directory);
            let fingerprint = crate::replica::TlsFiles::for_node(directory, &topology)
                .and_then(|f| f.fingerprint())
                .map_err(internal)?;
            let nodes = kube::Api::<k8s_openapi::api::core::v1::Node>::all(self.client.clone())
                .list(&kube::api::ListParams::default())
                .await
                .map_err(internal)?;
            let interval = r
                .parameters
                .get("replicaIntervalSeconds")
                .map(|v| v.parse::<u64>())
                .transpose()
                .map_err(internal)?
                .unwrap_or(30);
            if !(1..=3600).contains(&interval) {
                return Err(Status::invalid_argument(
                    "replica interval must be 1..3600 seconds",
                ));
            }
            followers = super::replica_config::place(
                &nodes.items,
                &topology,
                count,
                directory,
                r.accessibility_requirements.as_ref(),
                &fingerprint,
                interval,
            )
            .map_err(Status::resource_exhausted)?;
        }
        let replica = followers.first().cloned();
        let additional_replicas = followers.into_iter().skip(1).collect::<Vec<_>>();
        let recovery = if let Some(source_id) = r.parameters.get("recoverySource") {
            if !crate::cluster::valid_id(source_id)
                || r.parameters.get("fenceAcknowledgement").map(String::as_str)
                    != Some("old-writer-stopped")
                || r.parameters
                    .get("dataLossAcknowledgement")
                    .map(String::as_str)
                    != Some("rollback-to-complete-replica")
            {
                return Err(Status::failed_precondition(
                    "operator must fence the old writer and acknowledge asynchronous rollback",
                ));
            }
            let source = self.volumes.get(source_id).await.map_err(internal)?;
            if source.spec.delete_requested
                || source.metadata.deletion_timestamp.is_some()
                || source.spec.size_bytes != bytes
            {
                return Err(Status::failed_precondition(
                    "recovery source deleting or capacity mismatch",
                ));
            }
            if source.spec.followers().all(|p| p.node_id != topology) {
                return Err(Status::failed_precondition(
                    "recovery must be placed on the assigned replica node",
                ));
            }
            let state = source
                .follower_status(&topology)
                .filter(|s| matches!(s.phase.as_str(), "Synced" | "Frozen") && s.checkpoint_seq > 0)
                .ok_or_else(|| Status::failed_precondition("no complete replica is available"))?;
            if source
                .spec
                .retired_by
                .as_ref()
                .is_some_and(|owner| owner != &id)
            {
                return Err(Status::already_exists(
                    "source already recovered into another volume",
                ));
            }
            if let Some(existing) = self.volumes.get_opt(&id).await.map_err(internal)?
                && existing
                    .spec
                    .recovery
                    .as_ref()
                    .is_none_or(|p| p.source_volume != *source_id)
            {
                return Err(Status::already_exists("recovery request name conflicts"));
            }
            let policy = crate::cluster::RecoveryPolicy {
                source_volume: source_id.clone(),
                source_uid: source
                    .metadata
                    .uid
                    .clone()
                    .ok_or_else(|| Status::failed_precondition("source UID missing"))?,
                minimum_checkpoint: state.checkpoint_seq,
                writer_epoch: state.writer_epoch,
                backend_volume_id: state.backend_volume_id.clone(),
                operator_fenced: true,
                node_abandonment_accepted: false,
                rollback_accepted: true,
                target_node: topology.clone(),
                target_epoch: state.writer_epoch.saturating_add(1),
                fence_lease_resource_version: String::new(),
            };
            if source.spec.retired_by.is_none() {
                self.volumes.patch(source_id,&kube::api::PatchParams::default(),&kube::api::Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":source.metadata.resource_version},"spec":{"retired_by":id}}))).await.map_err(internal)?;
            }
            Some(policy)
        } else {
            None
        };
        let failover = match r.parameters.get("failover").map(String::as_str) {
            None | Some("manual") => None,
            Some("automatic") if replica.is_some() => {
                if r.parameters
                    .get("dataLossAcknowledgement")
                    .map(String::as_str)
                    != Some("rollback-to-complete-replica")
                    || recovery.is_some()
                {
                    return Err(Status::failed_precondition(
                        "automatic failover requires explicit asynchronous rollback acceptance and a fresh volume",
                    ));
                }
                let lease = r
                    .parameters
                    .get("writerLeaseSeconds")
                    .map(String::as_str)
                    .unwrap_or("30")
                    .parse::<u32>()
                    .map_err(internal)?;
                let skew = r
                    .parameters
                    .get("maxClockSkewSeconds")
                    .map(String::as_str)
                    .unwrap_or("5")
                    .parse::<u32>()
                    .map_err(internal)?;
                let node_timeout = r
                    .parameters
                    .get("nodeNotReadyTimeoutSeconds")
                    .map(String::as_str)
                    .unwrap_or("300")
                    .parse::<u32>()
                    .map_err(internal)?;
                let max_age = r
                    .parameters
                    .get("maxCheckpointAgeSeconds")
                    .map(String::as_str)
                    .unwrap_or("900")
                    .parse::<u32>()
                    .map_err(internal)?;
                if !(10..=120).contains(&lease)
                    || skew < 1
                    || skew >= lease
                    || max_age == 0
                    || !(10..=86400).contains(&node_timeout)
                {
                    return Err(Status::invalid_argument(
                        "invalid automatic failover lease, skew, or checkpoint-age policy",
                    ));
                }
                Some(FailoverPolicy {
                    mode: "Automatic".into(),
                    lease_duration_seconds: lease,
                    max_clock_skew_seconds: skew,
                    max_checkpoint_age_seconds: max_age,
                    node_not_ready_timeout_seconds: node_timeout,
                })
            }
            Some("automatic") => None, // A per-PVC single copy has no failover target.
            Some(_) => {
                return Err(Status::invalid_argument(
                    "failover must be manual or automatic",
                ));
            }
        };
        let mut desired = LocalReplicaVolume::new(
            &id,
            VolumeSpec {
                request_name: r.name.clone(),
                size_bytes: bytes,
                node_id: topology,
                writer_epoch: recovery.as_ref().map_or(1, |r| r.target_epoch),
                delete_requested: false,
                replica,
                additional_replicas,
                failover,
                recovery,
                retired_by: None,
            },
        );
        desired.metadata.annotations = Some(std::collections::BTreeMap::from([(
            "localreplica.hann.in/provisioning-parameters-sha256".into(),
            parameter_hash,
        )]));
        desired.metadata.finalizers = Some(vec![crate::cluster::FINALIZER.into()]);
        let v = match self.volumes.create(&PostParams::default(), &desired).await {
            Ok(v) => v,
            Err(kube::Error::Api(e)) if e.code == 409 => {
                self.volumes.get(&id).await.map_err(internal)?
            }
            Err(e) => return Err(internal(e)),
        };
        if v.spec.request_name != r.name
            || v.spec.size_bytes < range.required_bytes as u64
            || (range.limit_bytes > 0 && v.spec.size_bytes > range.limit_bytes as u64)
            || v.spec.node_id != desired.spec.node_id
            || v.spec.replica != desired.spec.replica
            || v.spec.additional_replicas != desired.spec.additional_replicas
            || v.spec.recovery.as_ref().map(|p| {
                (
                    &p.source_volume,
                    &p.source_uid,
                    p.writer_epoch,
                    &p.backend_volume_id,
                )
            }) != desired.spec.recovery.as_ref().map(|p| {
                (
                    &p.source_volume,
                    &p.source_uid,
                    p.writer_epoch,
                    &p.backend_volume_id,
                )
            })
            || v.spec.writer_epoch != desired.spec.writer_epoch
            || v.spec.failover != desired.spec.failover
            || v.spec.delete_requested
        {
            return Err(Status::already_exists(
                "name exists with incompatible request",
            ));
        }
        response(created_volume(&v))
    }

    async fn delete_volume(
        &self,
        request: Request<DeleteVolumeRequest>,
    ) -> Result<Response<DeleteVolumeResponse>, Status> {
        use crate::driver::{internal, response};
        use kube::api::{DeleteParams, Patch, PatchParams};
        if !self.controller {
            return Err(Status::failed_precondition("controller role required"));
        }
        let id = request.into_inner().volume_id;
        if !crate::cluster::valid_id(&id) {
            return Err(Status::invalid_argument("invalid volume id"));
        }
        let Some(v) = self.volumes.get_opt(&id).await.map_err(internal)? else {
            return response(DeleteVolumeResponse {});
        };
        if v.status
            .as_ref()
            .is_some_and(|s| s.phase == "Deleted" && v.all_followers_deleted())
        {
            crate::cluster::release_protection(&self.volumes, &id)
                .await
                .map_err(internal)?;
            self.volumes
                .delete(&id, &DeleteParams::default())
                .await
                .map_err(internal)?;
            return response(DeleteVolumeResponse {});
        }
        self.volumes
            .patch(
                &id,
                &PatchParams::default(),
                &Patch::Merge(serde_json::json!({"spec":{"delete_requested":true}})),
            )
            .await
            .map_err(internal)?;
        Err(Status::aborted(
            "waiting for owning node to confirm safe physical deletion",
        ))
    }
    async fn controller_publish_volume(
        &self,
        _request: Request<ControllerPublishVolumeRequest>,
    ) -> Result<Response<ControllerPublishVolumeResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn controller_unpublish_volume(
        &self,
        _request: Request<ControllerUnpublishVolumeRequest>,
    ) -> Result<Response<ControllerUnpublishVolumeResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn validate_volume_capabilities(
        &self,
        request: Request<ValidateVolumeCapabilitiesRequest>,
    ) -> Result<Response<ValidateVolumeCapabilitiesResponse>, Status> {
        let r = request.into_inner();
        if self
            .volumes
            .get_opt(&r.volume_id)
            .await
            .map_err(crate::driver::internal)?
            .is_none()
        {
            return Err(Status::not_found("unknown volume"));
        }
        if r.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument("missing capabilities"));
        }
        for c in &r.volume_capabilities {
            if let Err(e) = crate::driver::capability(c) {
                return crate::driver::response(ValidateVolumeCapabilitiesResponse {
                    confirmed: None,
                    message: e.message().into(),
                });
            }
        }
        crate::driver::response(ValidateVolumeCapabilitiesResponse {
            confirmed: Some(validate_volume_capabilities_response::Confirmed {
                volume_context: r.volume_context,
                volume_capabilities: r.volume_capabilities,
                parameters: r.parameters,
                mutable_parameters: Default::default(),
            }),
            message: String::new(),
        })
    }
    async fn list_volumes(
        &self,
        _request: Request<ListVolumesRequest>,
    ) -> Result<Response<ListVolumesResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn get_capacity(
        &self,
        _request: Request<GetCapacityRequest>,
    ) -> Result<Response<GetCapacityResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn controller_get_capabilities(
        &self,
        request: Request<ControllerGetCapabilitiesRequest>,
    ) -> Result<Response<ControllerGetCapabilitiesResponse>, Status> {
        let _ = request;
        use controller_service_capability::{Rpc, Type, rpc};
        crate::driver::response(ControllerGetCapabilitiesResponse {
            capabilities: if self.controller {
                vec![ControllerServiceCapability {
                    r#type: Some(Type::Rpc(Rpc {
                        r#type: rpc::Type::CreateDeleteVolume as i32,
                    })),
                }]
            } else {
                vec![]
            },
        })
    }
    async fn create_snapshot(
        &self,
        _request: Request<CreateSnapshotRequest>,
    ) -> Result<Response<CreateSnapshotResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn delete_snapshot(
        &self,
        _request: Request<DeleteSnapshotRequest>,
    ) -> Result<Response<DeleteSnapshotResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn list_snapshots(
        &self,
        _request: Request<ListSnapshotsRequest>,
    ) -> Result<Response<ListSnapshotsResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn controller_expand_volume(
        &self,
        _request: Request<ControllerExpandVolumeRequest>,
    ) -> Result<Response<ControllerExpandVolumeResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn controller_get_volume(
        &self,
        _request: Request<ControllerGetVolumeRequest>,
    ) -> Result<Response<ControllerGetVolumeResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn controller_modify_volume(
        &self,
        _request: Request<ControllerModifyVolumeRequest>,
    ) -> Result<Response<ControllerModifyVolumeResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
}

fn created_volume(v: &crate::cluster::LocalReplicaVolume) -> CreateVolumeResponse {
    let mut nodes = vec![v.spec.node_id.clone()];
    if v.spec.failover.is_some() {
        nodes.extend(v.spec.followers().map(|p| p.node_id.clone()));
    }
    CreateVolumeResponse {
        volume: Some(Volume {
            volume_id: v.metadata.name.clone().unwrap_or_default(),
            capacity_bytes: v.spec.size_bytes as i64,
            volume_context: std::collections::HashMap::from([(
                "replicas".into(),
                v.spec.replica_count().to_string(),
            )]),
            accessible_topology: nodes
                .into_iter()
                .map(|node| Topology {
                    segments: std::collections::HashMap::from([(
                        crate::cluster::TOPOLOGY.into(),
                        node,
                    )]),
                })
                .collect(),
            content_source: None,
        }),
    }
}
