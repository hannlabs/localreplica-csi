use super::driver::Driver;
use crate::csi::*;
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl node_server::Node for Driver {
    async fn node_stage_volume(
        &self,
        request: Request<NodeStageVolumeRequest>,
    ) -> Result<Response<NodeStageVolumeResponse>, Status> {
        let r = request.into_inner();
        crate::driver::capability(
            r.volume_capability
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing capability"))?,
        )?;
        if !crate::cluster::valid_id(&r.volume_id) {
            return Err(Status::invalid_argument("invalid volume id"));
        }
        let v = self
            .volumes
            .get(&r.volume_id)
            .await
            .map_err(crate::driver::internal)?;
        if v.spec.retired_by.is_some() {
            return Err(Status::failed_precondition(
                "retired volume cannot be staged",
            ));
        }
        if v.spec.node_id != self.node || v.spec.delete_requested {
            return Err(Status::failed_precondition("wrong node or deleting volume"));
        }
        self.validate_recovery(&v).await?;
        self.renew_writer_lease(&v).await?;
        let id = r.volume_id.clone();
        let stage_result = self
            .local(move |a| {
                if let Some(recovery) = v.spec.recovery.as_ref() {
                    a.prepare_recovery(&id, v.spec.size_bytes, recovery)
                        .map_err(|e| e.to_string())?;
                }

                match a.stage(&id, v.spec.size_bytes, &r.staging_target_path) {
                    Ok(()) => Ok((None, None)),
                    Err(e) => {
                        let local_phase = a
                            .store
                            .get(&id)
                            .ok()
                            .flatten()
                            .map(|vol| vol.phase)
                            .filter(|phase| {
                                matches!(phase.as_str(), "NeedsRemount" | "RecoveryRequired")
                            });
                        Ok((local_phase, Some(e.to_string())))
                    }
                }
            })
            .await?;
        if let (local_phase, Some(err)) = stage_result {
            if let Some(phase) = local_phase {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    self.volumes.patch_status(
                        &r.volume_id,
                        &kube::api::PatchParams::default(),
                        &kube::api::Patch::Merge(serde_json::json!({
                            "status": {
                                "phase": phase,
                                "reason": err,
                                "observed_node": self.node,
                            }
                        })),
                    ),
                )
                .await;
            }
            return Err(Status::failed_precondition(err));
        }
        self.volumes.patch_status(&r.volume_id,&kube::api::PatchParams::default(),&kube::api::Patch::Merge(serde_json::json!({"status":{"phase":"Staged","reason":"","observed_node":self.node}}))).await.map_err(crate::driver::internal)?;
        crate::driver::response(NodeStageVolumeResponse {})
    }
    async fn node_unstage_volume(
        &self,
        request: Request<NodeUnstageVolumeRequest>,
    ) -> Result<Response<NodeUnstageVolumeResponse>, Status> {
        let r = request.into_inner();
        if !crate::cluster::valid_id(&r.volume_id) {
            return Err(Status::invalid_argument("invalid volume id"));
        }
        let id = r.volume_id.clone();
        let phase = self
            .local(move |a| {
                a.unstage(&id, &r.staging_target_path)
                    .map_err(|e| e.to_string())?;
                Ok(a.store.get(&id).ok().flatten().map(|vol| vol.phase))
            })
            .await?;
        if let Some(phase) = phase.filter(|p| matches!(p.as_str(), "Detached" | "RecoveryRequired"))
        {
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                self.volumes.patch_status(
                    &r.volume_id,
                    &kube::api::PatchParams::default(),
                    &kube::api::Patch::Merge(serde_json::json!({
                        "status": {
                            "phase": phase,
                            "reason": "",
                            "observed_node": self.node,
                        }
                    })),
                ),
            )
            .await;
        }
        crate::driver::response(NodeUnstageVolumeResponse {})
    }
    async fn node_publish_volume(
        &self,
        request: Request<NodePublishVolumeRequest>,
    ) -> Result<Response<NodePublishVolumeResponse>, Status> {
        let r = request.into_inner();
        crate::driver::capability(
            r.volume_capability
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing capability"))?,
        )?;
        if !crate::cluster::valid_id(&r.volume_id) {
            return Err(Status::invalid_argument("invalid volume id"));
        }
        let v = self
            .volumes
            .get(&r.volume_id)
            .await
            .map_err(crate::driver::internal)?;
        if v.spec.node_id != self.node || v.spec.delete_requested || v.spec.retired_by.is_some() {
            return Err(Status::failed_precondition("writer ownership changed"));
        }
        self.validate_recovery(&v).await?;
        self.renew_writer_lease(&v).await?;
        let id = r.volume_id.clone();
        let staging = r.staging_target_path.clone();
        let target = r.target_path.clone();
        let readonly = r.readonly;
        let size_bytes = v.spec.size_bytes;
        let allow_remount = v.spec.recovery.is_none();
        let (phase_update, publish_err) = self
            .local(move |a| {
                // When kubelet keeps a stale global mount across same-node Pod
                // recreation, it skips both NodeUnstageVolume and NodeStageVolume
                // and calls NodePublishVolume directly. Reuse stage()'s guarded
                // in-place remount path once all old publications are gone.
                let mut restaged = false;
                if allow_remount
                    && a.needs_in_place_remount(&id, &staging)
                        .map_err(|e| e.to_string())?
                {
                    match a.stage(&id, size_bytes, &staging) {
                        Ok(()) => restaged = true,
                        Err(e) => {
                            let local_phase = a
                                .store
                                .get(&id)
                                .ok()
                                .flatten()
                                .map(|vol| vol.phase)
                                .filter(|phase| {
                                    matches!(phase.as_str(), "NeedsRemount" | "RecoveryRequired")
                                });
                            return Ok((local_phase, Some(e.to_string())));
                        }
                    }
                }
                match a.publish(&id, &staging, &target, readonly) {
                    Ok(()) => Ok((restaged.then(|| "Staged".to_owned()), None)),
                    Err(e) => Ok((restaged.then(|| "Staged".to_owned()), Some(e.to_string()))),
                }
            })
            .await?;
        if let Some(phase) = phase_update {
            let reason = if phase == "Staged" {
                ""
            } else {
                publish_err.as_deref().unwrap_or("")
            };
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                self.volumes.patch_status(
                    &r.volume_id,
                    &kube::api::PatchParams::default(),
                    &kube::api::Patch::Merge(serde_json::json!({
                        "status": {
                            "phase": phase,
                            "reason": reason,
                            "observed_node": self.node,
                        }
                    })),
                ),
            )
            .await;
        }
        if let Some(err) = publish_err {
            return Err(Status::failed_precondition(err));
        }
        crate::driver::response(NodePublishVolumeResponse {})
    }
    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let r = request.into_inner();
        if !crate::cluster::valid_id(&r.volume_id) {
            return Err(Status::invalid_argument("invalid volume id"));
        }
        self.local(move |a| {
            a.unpublish(&r.volume_id, &r.target_path)
                .map_err(|e| e.to_string())
        })
        .await?;
        crate::driver::response(NodeUnpublishVolumeResponse {})
    }
    async fn node_get_volume_stats(
        &self,
        _request: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn node_expand_volume(
        &self,
        _request: Request<NodeExpandVolumeRequest>,
    ) -> Result<Response<NodeExpandVolumeResponse>, Status> {
        Err(Status::unimplemented("capability not supported"))
    }
    async fn node_get_capabilities(
        &self,
        request: Request<NodeGetCapabilitiesRequest>,
    ) -> Result<Response<NodeGetCapabilitiesResponse>, Status> {
        let _ = request;
        use node_service_capability::{Rpc, Type, rpc};
        crate::driver::response(NodeGetCapabilitiesResponse {
            capabilities: vec![NodeServiceCapability {
                r#type: Some(Type::Rpc(Rpc {
                    r#type: rpc::Type::StageUnstageVolume as i32,
                })),
            }],
        })
    }
    async fn node_get_info(
        &self,
        request: Request<NodeGetInfoRequest>,
    ) -> Result<Response<NodeGetInfoResponse>, Status> {
        let _ = request;
        if self.agent.is_none() {
            return Err(Status::failed_precondition("node role required"));
        }
        crate::driver::response(NodeGetInfoResponse {
            node_id: self.node.clone(),
            max_volumes_per_node: 64,
            accessible_topology: Some(Topology {
                segments: std::collections::HashMap::from([(
                    crate::cluster::TOPOLOGY.into(),
                    self.node.clone(),
                )]),
            }),
        })
    }
}
