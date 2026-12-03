//! Re-entrant, CAS-protected same-handle recovery. All controller replicas may
//! reconcile: node abandonment is coordinated with Lease and CR RV preconditions.
use super::{
    driver::{Driver, internal},
    failover::{self, Decision, Observation},
    lease_api, topology,
};
use crate::cluster::{
    DRIVER, FailoverStatus, LocalReplicaVolume, NAMESPACE, RecoveryPolicy, ReplicaPolicy,
};
use k8s_openapi::api::core::v1::{Node, PersistentVolume, PersistentVolumeClaim, Pod};
use kube::{
    Api,
    api::{DeleteParams, ListParams, Patch, PatchParams, Preconditions},
};
use std::{path::PathBuf, time::Duration};

fn ready(node: &Node) -> bool {
    node.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|cs| cs.iter().find(|c| c.type_ == "Ready"))
        .is_some_and(|c| c.status == "True")
}
/// Kubernetes timestamps are authoritative for the current unhealthy interval.
/// Missing/future timestamps never authorize immediate abandonment.
pub fn node_not_ready_since(node: &Node) -> Option<u64> {
    let condition = node
        .status
        .as_ref()?
        .conditions
        .as_ref()?
        .iter()
        .find(|c| c.type_ == "Ready")?;
    if !matches!(condition.status.as_str(), "False" | "Unknown") {
        return None;
    }
    u64::try_from(condition.last_transition_time.as_ref()?.0.timestamp()).ok()
}
fn volume_pv(pv: &PersistentVolume, id: &str) -> bool {
    pv.spec
        .as_ref()
        .and_then(|s| s.csi.as_ref())
        .is_some_and(|c| c.driver == DRIVER && c.volume_handle == id)
}
/// Limit automatic workload recovery to one-PVC Pods recreated by a workload
/// controller. Reject multi-volume applications rather than recover one member.
pub fn recoverable_pod(pod: &Pod, claim: &str) -> bool {
    let pvcs: Vec<_> = pod
        .spec
        .as_ref()
        .and_then(|s| s.volumes.as_ref())
        .into_iter()
        .flatten()
        .filter_map(|v| v.persistent_volume_claim.as_ref())
        .collect();
    pvcs.len() == 1
        && pvcs[0].claim_name == claim
        && pod.metadata.owner_references.as_ref().is_some_and(|refs| {
            refs.iter().any(|r| {
                r.controller == Some(true)
                    && matches!(r.kind.as_str(), "ReplicaSet" | "StatefulSet")
            })
        })
}
pub fn pod_allows_node(pod: &Pod, node: &Node) -> bool {
    let Some(spec) = pod.spec.as_ref() else {
        return false;
    };
    if spec.node_selector.as_ref().is_some_and(|selector| {
        selector
            .iter()
            .any(|(k, v)| node.metadata.labels.as_ref().and_then(|l| l.get(k)) != Some(v))
    }) {
        return false;
    }
    if let Some(required) = spec
        .affinity
        .as_ref()
        .and_then(|a| a.node_affinity.as_ref())
        .and_then(|a| {
            a.required_during_scheduling_ignored_during_execution
                .as_ref()
        })
    {
        let pv = PersistentVolume {
            spec: Some(k8s_openapi::api::core::v1::PersistentVolumeSpec {
                node_affinity: Some(k8s_openapi::api::core::v1::VolumeNodeAffinity {
                    required: Some(required.clone()),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        if !topology::admits(&pv, node) {
            return false;
        }
    }
    true
}
/// Pick the newest usable complete follower. Once a handoff has been prepared,
/// keep its selected target stable across freeze/status races and restarts.
pub fn select_follower<'a>(
    v: &'a LocalReplicaVolume,
    nodes: &[Node],
    pv: &PersistentVolume,
    now: u64,
) -> Option<&'a ReplicaPolicy> {
    if let Some(f) = v
        .status
        .as_ref()
        .and_then(|s| s.failover.as_ref())
        .filter(|f| f.source_epoch == v.spec.writer_epoch && !f.handoff_id.is_empty())
    {
        return v.spec.followers().find(|p| p.node_id == f.to_node);
    }
    let max_age = v
        .spec
        .failover
        .as_ref()
        .map_or(u64::MAX, |p| p.max_checkpoint_age_seconds as u64);
    let mut candidates = v
        .spec
        .followers()
        .filter(|p| {
            nodes
                .iter()
                .find(|n| n.metadata.name.as_deref() == Some(p.node_id.as_str()))
                .is_some_and(|n| ready(n) && topology::admits(pv, n))
                && v.follower_status(&p.node_id).is_some_and(|s| {
                    matches!(s.phase.as_str(), "Synced" | "Frozen")
                        && s.writer_epoch == v.spec.writer_epoch
                        && s.checkpoint_seq > 0
                        && s.checkpoint_created_at > 0
                        && now >= s.checkpoint_created_at
                        && now - s.checkpoint_created_at <= max_age
                })
        })
        .collect::<Vec<_>>();
    candidates.sort_by(|a, b| {
        let sa = v.follower_status(&a.node_id).unwrap();
        let sb = v.follower_status(&b.node_id).unwrap();
        sb.checkpoint_seq
            .cmp(&sa.checkpoint_seq)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    candidates
        .first()
        .copied()
        .or_else(|| v.spec.followers().next())
}
impl Driver {
    async fn failover_status(
        &self,
        v: &LocalReplicaVolume,
        status: &FailoverStatus,
    ) -> Result<(), String> {
        let id = v.metadata.name.as_deref().ok_or("missing volume name")?;
        if v.status.as_ref().and_then(|s| s.failover.as_ref()) == Some(status) {
            return Ok(());
        }
        self.volumes.patch_status(id,&PatchParams::default(),&Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":v.metadata.resource_version},"status":{"failover":status}}))).await.map_err(|e| e.to_string())?;
        Ok(())
    }
    async fn affected_pods(
        &self,
        pv: &PersistentVolume,
        old_node: &str,
        target: &Node,
    ) -> Result<Vec<Pod>, String> {
        let claim = pv
            .spec
            .as_ref()
            .and_then(|s| s.claim_ref.as_ref())
            .ok_or("PV claim missing")?;
        let name = claim.name.as_deref().ok_or("claim name missing")?;
        let ns = claim
            .namespace
            .as_deref()
            .ok_or("claim namespace missing")?;
        let pods = Api::<Pod>::namespaced(self.client.clone(), ns)
            .list(&ListParams::default())
            .await
            .map_err(|_| "workload observation failed")?;
        let mut affected = Vec::new();
        let mut owners = std::collections::BTreeSet::new();
        for p in pods {
            let uses = p
                .spec
                .as_ref()
                .and_then(|s| s.volumes.as_ref())
                .is_some_and(|vs| {
                    vs.iter().any(|v| {
                        v.persistent_volume_claim
                            .as_ref()
                            .is_some_and(|c| c.claim_name == name)
                    })
                });
            if !uses {
                continue;
            }
            if !pod_allows_node(&p, target) {
                return Err("workload_topology_blocks_replica".into());
            }
            if !recoverable_pod(&p, name) {
                return Err("workload_requires_manual_recovery".into());
            }
            if let Some(owner) = p
                .metadata
                .owner_references
                .as_ref()
                .and_then(|r| r.iter().find(|r| r.controller == Some(true)))
            {
                owners.insert(owner.uid.clone());
            }
            if owners.len() > 1 {
                return Err("claim_shared_across_workload_controllers".into());
            }
            if p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(old_node) {
                affected.push(p);
            }
        }
        Ok(affected)
    }
    async fn evict_fenced_pods(
        &self,
        v: &LocalReplicaVolume,
        pv: &PersistentVolume,
        nodes: &[Node],
    ) -> Result<(), String> {
        if v.spec.recovery.is_none() {
            return Err("recovery transaction missing".into());
        }
        let f = v
            .status
            .as_ref()
            .and_then(|s| s.failover.as_ref())
            .ok_or("fence evidence missing")?;
        let target = nodes
            .iter()
            .find(|n| n.metadata.name.as_deref() == Some(&v.spec.node_id))
            .ok_or("promoted node missing")?;
        let pods = self.affected_pods(pv, &f.from_node, target).await?;
        if pods.is_empty() {
            return Ok(());
        }
        let old = nodes
            .iter()
            .find(|n| n.metadata.name.as_deref() == Some(&f.from_node))
            .ok_or("old node missing")?;
        if old.metadata.uid.as_deref() != Some(&f.abandoned_node_uid) {
            return Err("abandoned node UID changed".into());
        }
        // This is logical abandonment, not proof the old Pod stopped executing.
        // The committed epoch and UID preconditions constrain which objects move.
        let fresh = self
            .volumes
            .get(v.metadata.name.as_deref().unwrap())
            .await
            .map_err(|e| e.to_string())?;
        if fresh.spec.writer_epoch != v.spec.writer_epoch || fresh.spec.node_id != v.spec.node_id {
            return Err("writer changed before eviction".into());
        }
        for pod in pods {
            let api = Api::<Pod>::namespaced(
                self.client.clone(),
                pod.metadata
                    .namespace
                    .as_deref()
                    .ok_or("pod namespace missing")?,
            );
            let params = DeleteParams {
                grace_period_seconds: Some(0),
                preconditions: Some(Preconditions {
                    uid: pod.metadata.uid.clone(),
                    resource_version: pod.metadata.resource_version.clone(),
                }),
                ..Default::default()
            };
            match api
                .delete(
                    pod.metadata.name.as_deref().ok_or("pod name missing")?,
                    &params,
                )
                .await
            {
                Ok(_) => {}
                Err(kube::Error::Api(e)) if e.code == 404 => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(())
    }
    async fn publish_location(
        &self,
        v: &LocalReplicaVolume,
        pv: &PersistentVolume,
    ) -> Result<(), String> {
        let replica = v
            .spec
            .replica
            .as_ref()
            .and_then(|p| v.follower_status(&p.node_id));
        let details=serde_json::to_string(&v.spec.followers().map(|p|serde_json::json!({"node":p.node_id,"status":v.follower_status(&p.node_id)})).collect::<Vec<_>>()).map_err(|e|e.to_string())?;
        let names = v
            .spec
            .followers()
            .map(|p| p.node_id.as_str())
            .collect::<Vec<_>>()
            .join(",");
        let annotations = serde_json::json!({"localreplica.hann.in/primary-node":v.spec.node_id,"localreplica.hann.in/replica-node":v.spec.replica.as_ref().map_or("",|p|p.node_id.as_str()),"localreplica.hann.in/replica-nodes":names,"localreplica.hann.in/replica-statuses":details,"localreplica.hann.in/replica-count":v.spec.replica_count().to_string(),"localreplica.hann.in/replica-phase":replica.map_or("Waiting",|r|r.phase.as_str()),"localreplica.hann.in/checkpoint-sequence":replica.map_or(0,|r|r.checkpoint_seq).to_string(),"localreplica.hann.in/writer-epoch":v.spec.writer_epoch.to_string(),"localreplica.hann.in/failover-phase":v.status.as_ref().and_then(|s|s.failover.as_ref()).map_or("Idle",|f|f.phase.as_str())});
        let api = Api::<PersistentVolume>::all(self.client.clone());
        // Re-read/CAS so an old controller cannot overwrite newer location data.
        let current = api
            .get(pv.metadata.name.as_deref().ok_or("PV name missing")?)
            .await
            .map_err(|e| e.to_string())?;
        if current
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get("localreplica.hann.in/writer-epoch"))
            .and_then(|e| e.parse::<u64>().ok())
            .is_some_and(|epoch| epoch > v.spec.writer_epoch)
        {
            return Ok(());
        }
        if current.metadata.annotations.as_ref().is_none_or(|a| {
            annotations
                .as_object()
                .unwrap()
                .iter()
                .any(|(k, val)| a.get(k).map(String::as_str) != val.as_str())
        }) {
            api.patch(current.metadata.name.as_deref().unwrap(),&PatchParams::default(),&Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":current.metadata.resource_version,"annotations":annotations}}))).await.map_err(|e| e.to_string())?;
        }
        if let Some(c) = pv.spec.as_ref().and_then(|s| s.claim_ref.as_ref()) {
            let api = Api::<PersistentVolumeClaim>::namespaced(
                self.client.clone(),
                c.namespace.as_deref().ok_or("PVC namespace missing")?,
            );
            let current = api
                .get(c.name.as_deref().ok_or("PVC name missing")?)
                .await
                .map_err(|e| e.to_string())?;
            if current.metadata.uid != c.uid {
                return Err("PVC binding identity changed".into());
            }
            if current.metadata.annotations.as_ref().is_none_or(|a| {
                annotations
                    .as_object()
                    .unwrap()
                    .iter()
                    .any(|(k, val)| a.get(k).map(String::as_str) != val.as_str())
            }) {
                api.patch(c.name.as_deref().unwrap(),&PatchParams::default(),&Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":current.metadata.resource_version,"annotations":annotations}}))).await.map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }
    pub async fn reconcile_failover_volume(
        &self,
        v: &LocalReplicaVolume,
        nodes: &[Node],
        pv: &PersistentVolume,
    ) -> Result<(), String> {
        let Some(policy) = v.spec.failover.as_ref().filter(|p| p.mode == "Automatic") else {
            return Ok(());
        };
        if v.spec.delete_requested
            || v.metadata.deletion_timestamp.is_some()
            || v.spec.retired_by.is_some()
        {
            return Ok(());
        }
        let id = v.metadata.name.as_deref().ok_or("volume name missing")?;
        let now = crate::replication_runtime::now();
        let mut f = v
            .status
            .as_ref()
            .and_then(|s| s.failover.clone())
            .unwrap_or_default();
        // The assignment CAS is the commit record. Resume from it even if the
        // controller died before publishing Recovering status or deleting Pods.
        if let Some(r) = v
            .spec
            .recovery
            .as_ref()
            .filter(|r| r.source_volume == id && r.target_epoch == v.spec.writer_epoch)
            && f.source_epoch == r.writer_epoch
            && f.phase != "Complete"
            && !nodes
                .iter()
                .find(|n| n.metadata.name.as_deref() == Some(v.spec.node_id.as_str()))
                .is_some_and(|n| {
                    node_not_ready_since(n).is_some_and(|since| {
                        since > 0
                            && now >= since
                            && now - since >= policy.node_not_ready_timeout_seconds as u64
                    })
                })
        {
            self.evict_fenced_pods(v, pv, nodes).await?;
            let staged = v
                .status
                .as_ref()
                .is_some_and(|s| s.observed_node == v.spec.node_id && s.phase == "Staged");
            let synced = v.spec.followers().all(|p| {
                v.follower_status(&p.node_id).is_some_and(|s| {
                    s.phase == "Synced"
                        && s.writer_epoch == v.spec.writer_epoch
                        && s.checkpoint_seq > 0
                        && s.backend_volume_id == r.backend_volume_id
                })
            });
            f.phase = if staged && synced {
                "Complete"
            } else if staged {
                "Rebuilding"
            } else {
                "Recovering"
            }
            .into();
            f.reason = if staged && synced {
                "same PVC recovered; replacement replica synced"
            } else if staged {
                "workload recovered; waiting for replacement replica"
            } else {
                "waiting for promoted writer and workload"
            }
            .into();
            return self.failover_status(v, &f).await;
        }
        let primary = nodes
            .iter()
            .find(|n| n.metadata.name.as_deref() == Some(&v.spec.node_id))
            .ok_or("primary node missing")?;
        let selected = select_follower(v, nodes, pv, now);
        let target = selected.and_then(|p| {
            nodes
                .iter()
                .find(|n| n.metadata.name.as_deref() == Some(p.node_id.as_str()))
        });
        if f.source_epoch != v.spec.writer_epoch {
            f = FailoverStatus {
                from_node: v.spec.node_id.clone(),
                to_node: v
                    .spec
                    .replica
                    .as_ref()
                    .map_or_else(String::new, |r| r.node_id.clone()),
                started_at: now,
                source_epoch: v.spec.writer_epoch,
                ..Default::default()
            };
        }
        let namespace =
            std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into());
        let leases = Api::namespaced(self.client.clone(), &namespace);
        let lease = leases
            .get_opt(&lease_api::name(id))
            .await
            .map_err(|e| e.to_string())?;
        let holder = lease.as_ref().and_then(lease_api::holder);
        let expected_handoff = format!(
            "{}:{}",
            v.metadata.uid.as_deref().ok_or("volume UID missing")?,
            v.spec.writer_epoch
        );
        let lease_revoked = holder == Some(lease_api::fenced(v.spec.writer_epoch).as_str());
        let committed = lease_revoked
            && f.handoff_id == expected_handoff
            && f.source_epoch == v.spec.writer_epoch
            && primary.metadata.uid.as_deref() == Some(&f.abandoned_node_uid);
        if lease_revoked && !committed {
            return Err("lease_abandonment_identity_mismatch".into());
        }
        if ready(primary) && !committed {
            if f.source_epoch == v.spec.writer_epoch && !f.phase.is_empty() && f.phase != "Idle" {
                f.phase = "Idle".into();
                f.reason = "node recovered before abandonment".into();
                f.handoff_id.clear();
                return self.failover_status(v, &f).await;
            }
            return Ok(());
        }
        let not_ready_since = node_not_ready_since(primary);
        if !committed {
            f.node_not_ready_since = not_ready_since.unwrap_or_default();
        }

        let replica = selected.and_then(|p| v.follower_status(&p.node_id));
        let decision = failover::decide(Observation {
            policy: Some(policy),
            current_node: &v.spec.node_id,
            current_epoch: v.spec.writer_epoch,
            replica_node: selected.map(|r| r.node_id.as_str()),
            replica,
            replica_node_ready: target.is_some_and(ready),
            pv_allows_replica: target.is_some_and(|n| topology::admits(pv, n)),
            primary_node_failed: !ready(primary),
            lease_holder: holder,
            lease_resource_version: lease
                .as_ref()
                .and_then(|l| l.metadata.resource_version.as_deref()),
            lease_renewed_at: lease.as_ref().and_then(lease_api::renew_time),
            lease_fenced: holder == Some(lease_api::fenced(v.spec.writer_epoch).as_str()),
            primary_not_ready_since: not_ready_since,
            abandonment_committed: committed,
            now,
        });
        match decision {
            Decision::Disabled => return Ok(()),
            Decision::Wait(reason) => {
                f.phase = "WaitingForNode".into();
                f.reason = reason.into();
            }
            Decision::FenceExpiredLease {
                holder,
                resource_version,
            } => {
                self.affected_pods(pv, &v.spec.node_id, target.ok_or("target missing")?)
                    .await?;
                if f.handoff_id != expected_handoff
                    || primary.metadata.uid.as_deref() != Some(&f.abandoned_node_uid)
                {
                    f.phase = "Abandoning".into();
                    f.to_node = selected.ok_or("target missing")?.node_id.clone();
                    f.handoff_id = expected_handoff;
                    f.abandoned_node_uid =
                        primary.metadata.uid.clone().ok_or("node UID missing")?;
                    f.node_not_ready_since =
                        not_ready_since.ok_or("node failure timestamp missing")?;
                    f.reason = "node timeout reached; recording cooperative lease handoff".into();
                    return self.failover_status(v, &f).await;
                }
                lease_api::fence_expired(
                    &leases,
                    id,
                    &holder,
                    v.spec.writer_epoch,
                    &resource_version,
                )
                .await?;
                f.phase = "Freezing".into();
                f.reason = "node timeout reached; writer Lease revoked; freezing replica".into();
                f.checkpoint_seq = replica.map_or(0, |r| r.checkpoint_seq);
            }
            Decision::Promote {
                target,
                checkpoint_seq,
                next_epoch,
            } => {
                if replica.is_none_or(|r| r.phase != "Frozen") || f.phase != "Freezing" {
                    f.phase = "Freezing".into();
                    f.reason = "waiting for replica receiver to drain and freeze".into();
                } else {
                    self.affected_pods(
                        pv,
                        &v.spec.node_id,
                        nodes
                            .iter()
                            .find(|n| n.metadata.name.as_deref() == Some(target.as_str()))
                            .ok_or("target missing")?,
                    )
                    .await?;
                    if !committed {
                        return Err("writer abandonment is not committed".into());
                    }
                    let directory = std::env::var_os("LOCALREPLICA_TLS_DIR")
                        .map(PathBuf::from)
                        .ok_or("TLS directory missing")?;
                    let fingerprint = crate::replica::TlsFiles::for_node(&directory, &target)
                        .and_then(|f| f.fingerprint())
                        .map_err(|_| "target certificate missing")?;
                    let ip = primary
                        .status
                        .as_ref()
                        .and_then(|s| s.addresses.as_ref())
                        .and_then(|a| a.iter().find(|a| a.type_ == "InternalIP"))
                        .ok_or("old node InternalIP missing")?
                        .address
                        .parse::<std::net::IpAddr>()
                        .map_err(|_| "invalid node address")?;
                    let replica = replica.unwrap();
                    if replica.backend_volume_id.is_empty() {
                        return Err("replica backend identity missing".into());
                    }
                    let recovery = RecoveryPolicy {
                        source_volume: id.into(),
                        source_uid: v.metadata.uid.clone().ok_or("volume UID missing")?,
                        minimum_checkpoint: checkpoint_seq,
                        writer_epoch: v.spec.writer_epoch,
                        backend_volume_id: replica.backend_volume_id.clone(),
                        operator_fenced: false,
                        node_abandonment_accepted: true,
                        rollback_accepted: true,
                        target_node: target.clone(),
                        target_epoch: next_epoch,
                        fence_lease_resource_version: lease
                            .as_ref()
                            .and_then(|l| l.metadata.resource_version.clone())
                            .ok_or("fenced lease RV missing")?,
                    };
                    let replica = ReplicaPolicy {
                        node_id: v.spec.node_id.clone(),
                        address: std::net::SocketAddr::new(ip, 7443).to_string(),
                        server_name: v.spec.node_id.clone(),
                        primary_certificate_sha256: fingerprint,
                        interval_seconds: selected.ok_or("target missing")?.interval_seconds,
                    };
                    let mut additional = v
                        .spec
                        .followers()
                        .filter(|p| p.node_id != target)
                        .cloned()
                        .collect::<Vec<_>>();
                    for peer in &mut additional {
                        peer.primary_certificate_sha256 =
                            replica.primary_certificate_sha256.clone();
                    }
                    self.volumes.patch(id,&PatchParams::default(),&Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":v.metadata.resource_version},"spec":{"node_id":target,"writer_epoch":next_epoch,"recovery":recovery,"replica":replica,"additional_replicas":additional}}))).await.map_err(|e|e.to_string())?;
                    return Ok(()); // next reconcile resumes from committed assignment
                }
            }
        }
        self.failover_status(v, &f).await
    }
    pub async fn reconcile_failovers(self) {
        loop {
            let result = async {
                let volumes = self
                    .volumes
                    .list(&ListParams::default())
                    .await
                    .map_err(internal)?;
                let nodes = Api::<Node>::all(self.client.clone())
                    .list(&ListParams::default())
                    .await
                    .map_err(internal)?;
                let pvs = Api::<PersistentVolume>::all(self.client.clone())
                    .list(&ListParams::default())
                    .await
                    .map_err(internal)?;
                for v in volumes {
                    let Some(pv) = pvs
                        .items
                        .iter()
                        .find(|p| volume_pv(p, v.metadata.name.as_deref().unwrap_or("")))
                    else {
                        continue;
                    };
                    // No stale annotation write after a transition: publish from a fresh CR.
                    if let Err(e) = self.reconcile_failover_volume(&v, &nodes.items, pv).await {
                        eprintln!("failover {}: {e}", v.metadata.name.as_deref().unwrap_or(""));
                        if v.spec.failover.is_some() {
                            let mut f = v
                                .status
                                .as_ref()
                                .and_then(|s| s.failover.clone())
                                .unwrap_or_default();
                            if f.phase.is_empty() || f.phase == "Complete" {
                                f = FailoverStatus {
                                    phase: "Blocked".into(),
                                    from_node: v.spec.node_id.clone(),
                                    to_node: v
                                        .spec
                                        .replica
                                        .as_ref()
                                        .map_or_else(String::new, |r| r.node_id.clone()),
                                    source_epoch: v.spec.writer_epoch,
                                    started_at: crate::replication_runtime::now(),
                                    ..Default::default()
                                };
                            }
                            f.reason = e;
                            let _ = self.failover_status(&v, &f).await;
                        }
                    }
                    if let Ok(fresh) = self.volumes.get(v.metadata.name.as_deref().unwrap()).await {
                        let _ = self.publish_location(&fresh, pv).await;
                    }
                }
                Ok::<(), tonic::Status>(())
            }
            .await;
            if let Err(e) = result {
                eprintln!("failover observation unavailable: {e}");
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn false_and_unknown_use_ready_transition_time_but_missing_time_never_authorizes() {
        for status in ["False", "Unknown"] {
            let mut node:Node=serde_json::from_value(serde_json::json!({"status":{"conditions":[{"type":"Ready","status":status,"lastTransitionTime":"2026-01-01T00:00:00Z"}]}})).unwrap();
            assert_eq!(node_not_ready_since(&node), Some(1767225600));
            node.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].last_transition_time =
                None;
            assert_eq!(node_not_ready_since(&node), None);
        }
        let node:Node=serde_json::from_value(serde_json::json!({"status":{"conditions":[{"type":"Ready","status":"True","lastTransitionTime":"2026-01-01T00:00:00Z"}]}})).unwrap();
        assert_eq!(node_not_ready_since(&node), None);
    }
    #[test]
    fn only_single_claim_controller_managed_pods_are_recreated() {
        let mut p:Pod=serde_json::from_value(serde_json::json!({"metadata":{"ownerReferences":[{"apiVersion":"apps/v1","kind":"StatefulSet","name":"db","uid":"owner","controller":true}]},"spec":{"containers":[],"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"data"}}]}})).unwrap();
        assert!(recoverable_pod(&p, "data"));
        p.spec.as_mut().unwrap().volumes.as_mut().unwrap().push(
            serde_json::from_value(
                serde_json::json!({"name":"second","persistentVolumeClaim":{"claimName":"other"}}),
            )
            .unwrap(),
        );
        assert!(!recoverable_pod(&p, "data"));
        p.spec.as_mut().unwrap().volumes.as_mut().unwrap().pop();
        p.metadata.owner_references = None;
        assert!(!recoverable_pod(&p, "data"));
    }
}
