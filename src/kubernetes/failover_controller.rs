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
use std::{collections::HashMap, path::PathBuf, time::Duration};

/// Annotation recorded on a Pod instance when the LocalReplica admission webhook
/// injects primary-node pinning into `spec.affinity.nodeAffinity`.
/// `pod_allows_node` strips only this webhook-injected expression so real
/// failover is never blocked by a prior primary's instance-level pin.
pub const PINNED_PRIMARY_ANNOTATION: &str = "localreplica.hann.in/pinned-primary-node";

const DEFAULT_EVICTION_BASE_COOLDOWN_SECONDS: u64 = 30;
const DEFAULT_EVICTION_MAX_COOLDOWN_SECONDS: u64 = 120;
const NEEDS_REMOUNT_PENDING_GRACE_SECONDS: u64 = 15;

#[derive(Clone, Debug)]
struct EvictionRecord {
    last_evicted_at: u64,
    last_pod_uid: String,
    attempts: u32,
}

/// Per-volume cooldown and deduplication tracker for controlled graceful Pod
/// evictions (`NeedsRemount` recovery and misplaced-Pod fallback).
#[derive(Clone, Debug)]
pub struct EvictionTracker {
    records: HashMap<String, EvictionRecord>,
    base_cooldown_seconds: u64,
    max_cooldown_seconds: u64,
}

impl Default for EvictionTracker {
    fn default() -> Self {
        Self {
            records: HashMap::new(),
            base_cooldown_seconds: DEFAULT_EVICTION_BASE_COOLDOWN_SECONDS,
            max_cooldown_seconds: DEFAULT_EVICTION_MAX_COOLDOWN_SECONDS,
        }
    }
}

impl EvictionTracker {
    pub fn with_cooldown(base_cooldown_seconds: u64, max_cooldown_seconds: u64) -> Self {
        Self {
            records: HashMap::new(),
            base_cooldown_seconds,
            max_cooldown_seconds: max_cooldown_seconds.max(base_cooldown_seconds),
        }
    }

    fn key(kind: &str, volume_id: &str) -> String {
        format!("{kind}:{volume_id}")
    }

    pub fn clear(&mut self, kind: &str, volume_id: &str) {
        self.records.remove(&Self::key(kind, volume_id));
    }

    pub fn should_evict(&self, kind: &str, volume_id: &str, _pod_uid: &str, now: u64) -> bool {
        let Some(rec) = self.records.get(&Self::key(kind, volume_id)) else {
            return true;
        };
        let shift = rec.attempts.saturating_sub(1).min(4);
        let cooldown = self
            .base_cooldown_seconds
            .saturating_mul(1u64 << shift)
            .min(self.max_cooldown_seconds);
        now.saturating_sub(rec.last_evicted_at) >= cooldown
    }

    pub fn record_eviction(&mut self, kind: &str, volume_id: &str, pod_uid: &str, now: u64) {
        let key = Self::key(kind, volume_id);
        let entry = self.records.entry(key).or_insert(EvictionRecord {
            last_evicted_at: 0,
            last_pod_uid: String::new(),
            attempts: 0,
        });
        entry.last_evicted_at = now;
        entry.last_pod_uid = pod_uid.into();
        entry.attempts = entry.attempts.saturating_add(1).min(16);
    }
}

pub fn ready(node: &Node) -> bool {
    node.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|cs| cs.iter().find(|c| c.type_ == "Ready"))
        .is_some_and(|c| c.status == "True")
}

pub fn node_schedulable_and_ready(node: &Node) -> bool {
    ready(node) && node.spec.as_ref().and_then(|s| s.unschedulable) != Some(true)
}

fn pod_ready(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|cs| cs.iter().find(|c| c.type_ == "Ready"))
        .is_some_and(|c| c.status == "True")
}

fn pod_uses_claim(pod: &Pod, claim: &str) -> bool {
    pod.spec
        .as_ref()
        .and_then(|s| s.volumes.as_ref())
        .is_some_and(|vs| {
            vs.iter().any(|v| {
                v.persistent_volume_claim
                    .as_ref()
                    .is_some_and(|c| c.claim_name == claim)
            })
        })
}

fn pod_created_at(pod: &Pod) -> Option<u64> {
    u64::try_from(pod.metadata.creation_timestamp.as_ref()?.0.timestamp()).ok()
}

fn pv_allows_multiple_nodes(pv: &PersistentVolume) -> bool {
    let Some(required) = pv
        .spec
        .as_ref()
        .and_then(|s| s.node_affinity.as_ref())
        .and_then(|a| a.required.as_ref())
    else {
        return true;
    };
    if required.node_selector_terms.len() > 1 {
        return true;
    }
    required.node_selector_terms.iter().any(|term| {
        term.match_expressions.as_ref().is_some_and(|exprs| {
            exprs.iter().any(|e| {
                e.key == crate::cluster::TOPOLOGY
                    && e.operator == "In"
                    && e.values.as_ref().is_some_and(|vs| vs.len() > 1)
            })
        })
    })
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
        let pinned_primary = pod
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get(PINNED_PRIMARY_ANNOTATION))
            .map(String::as_str);
        let effective = if let Some(pinned) = pinned_primary {
            let mut stripped_terms = Vec::with_capacity(required.node_selector_terms.len());
            for term in &required.node_selector_terms {
                let mut cloned = term.clone();
                if let Some(exprs) = cloned.match_expressions.as_mut() {
                    exprs.retain(|e| {
                        !(e.key == crate::cluster::TOPOLOGY
                            && e.operator == "In"
                            && e.values.as_deref().is_some_and(|vs| vs == [pinned]))
                    });
                    if exprs.is_empty() {
                        cloned.match_expressions = None;
                    }
                }
                let has_exprs = cloned
                    .match_expressions
                    .as_ref()
                    .is_some_and(|e| !e.is_empty());
                let has_fields = cloned.match_fields.as_ref().is_some_and(|f| !f.is_empty());
                if !has_exprs && !has_fields {
                    // This term was solely the webhook-injected primary pin, so the
                    // workload template itself imposes no nodeAffinity restriction here.
                    return true;
                }
                stripped_terms.push(cloned);
            }
            k8s_openapi::api::core::v1::NodeSelector {
                node_selector_terms: stripped_terms,
            }
        } else {
            required.clone()
        };
        let pv = PersistentVolume {
            spec: Some(k8s_openapi::api::core::v1::PersistentVolumeSpec {
                node_affinity: Some(k8s_openapi::api::core::v1::VolumeNodeAffinity {
                    required: Some(effective),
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
    async fn graceful_delete_pod(&self, pod: &Pod) -> Result<(), String> {
        let api = Api::<Pod>::namespaced(
            self.client.clone(),
            pod.metadata
                .namespace
                .as_deref()
                .ok_or("pod namespace missing")?,
        );
        // On healthy Ready nodes, always use graceful deletion (never grace_period_seconds=0)
        // so kubelet completes container shutdown and NodeUnpublishVolume cleanly.
        let params = DeleteParams {
            grace_period_seconds: None,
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
            Ok(_) => Ok(()),
            Err(kube::Error::Api(e)) if matches!(e.code, 404 | 409 | 412) => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }
    /// Closed-loop pod recovery while the volume's current primary node is healthy:
    /// 1. When the primary node reports `NeedsRemount`, gracefully evict stuck
    ///    `recoverable_pod`s on `spec.node_id` so kubelet runs `NodeUnpublishVolume`
    ///    and `NodeStageVolume` remounts the intact local filesystem.
    /// 2. When a `recoverable_pod` landed on a non-primary node (e.g. during a
    ///    controller/webhook restart window) and is stuck unmounted/unready while
    ///    the primary node is Ready and schedulable, gracefully evict it so the
    ///    workload controller recreates it onto the primary node.
    pub async fn reconcile_healthy_primary_pods(
        &self,
        v: &LocalReplicaVolume,
        nodes: &[Node],
        pv: &PersistentVolume,
        tracker: &mut EvictionTracker,
        now: u64,
    ) -> Result<(), String> {
        if v.spec.delete_requested
            || v.metadata.deletion_timestamp.is_some()
            || v.spec.retired_by.is_some()
        {
            return Ok(());
        }
        let id = v.metadata.name.as_deref().ok_or("volume name missing")?;
        let Some(primary) = nodes
            .iter()
            .find(|n| n.metadata.name.as_deref() == Some(v.spec.node_id.as_str()))
        else {
            return Ok(());
        };
        if !ready(primary) {
            return Ok(());
        }
        if v.status
            .as_ref()
            .and_then(|s| s.failover.as_ref())
            .is_some_and(|f| {
                f.source_epoch == v.spec.writer_epoch
                    && matches!(
                        f.phase.as_str(),
                        "WaitingForNode" | "Abandoning" | "Freezing"
                    )
            })
        {
            return Ok(());
        }
        let volume_phase = v
            .status
            .as_ref()
            .filter(|s| s.observed_node == v.spec.node_id)
            .map(|s| s.phase.as_str());
        let needs_remount = volume_phase == Some("NeedsRemount");
        if !needs_remount {
            tracker.clear("needs-remount", id);
        }
        let check_wrong_node = node_schedulable_and_ready(primary)
            && topology::admits(pv, primary)
            && (v.spec.failover.is_some() || pv_allows_multiple_nodes(pv));
        if !needs_remount && !check_wrong_node {
            tracker.clear("wrong-node", id);
            return Ok(());
        }
        let Some(claim) = pv.spec.as_ref().and_then(|s| s.claim_ref.as_ref()) else {
            return Ok(());
        };
        let (Some(claim_name), Some(ns)) = (claim.name.as_deref(), claim.namespace.as_deref())
        else {
            return Ok(());
        };
        let pods = Api::<Pod>::namespaced(self.client.clone(), ns)
            .list(&ListParams::default())
            .await
            .map_err(|_| "workload observation failed")?;
        let claim_pods: Vec<&Pod> = pods
            .items
            .iter()
            .filter(|p| pod_uses_claim(p, claim_name))
            .collect();

        if needs_remount {
            let primary_pods: Vec<&Pod> = claim_pods
                .iter()
                .copied()
                .filter(|p| {
                    p.spec.as_ref().and_then(|s| s.node_name.as_deref())
                        == Some(v.spec.node_id.as_str())
                })
                .collect();
            let has_non_recoverable = primary_pods.iter().any(|p| !recoverable_pod(p, claim_name));
            if !has_non_recoverable {
                for pod in primary_pods {
                    if pod.metadata.deletion_timestamp.is_some() {
                        continue;
                    }
                    let phase = pod.status.as_ref().and_then(|s| s.phase.as_deref());
                    if matches!(phase, Some("Succeeded" | "Failed")) {
                        continue;
                    }
                    if phase == Some("Pending") {
                        let old_enough = pod_created_at(pod).is_some_and(|created| {
                            created > 0
                                && now.saturating_sub(created)
                                    >= NEEDS_REMOUNT_PENDING_GRACE_SECONDS
                        });
                        if !old_enough {
                            continue;
                        }
                    }
                    let Some(uid) = pod.metadata.uid.as_deref() else {
                        continue;
                    };
                    if !tracker.should_evict("needs-remount", id, uid, now) {
                        continue;
                    }
                    self.graceful_delete_pod(pod).await?;
                    tracker.record_eviction("needs-remount", id, uid, now);
                    break;
                }
            }
        }

        if check_wrong_node {
            let mut found_misplaced = false;
            for pod in &claim_pods {
                let Some(assigned) = pod.spec.as_ref().and_then(|s| s.node_name.as_deref()) else {
                    continue;
                };
                if assigned == v.spec.node_id {
                    continue;
                }
                if pod_ready(pod)
                    || !matches!(
                        pod.status.as_ref().and_then(|s| s.phase.as_deref()),
                        None | Some("Pending")
                    )
                {
                    continue;
                }
                if !recoverable_pod(pod, claim_name) || !pod_allows_node(pod, primary) {
                    continue;
                }
                found_misplaced = true;
                if pod.metadata.deletion_timestamp.is_some() {
                    continue;
                }
                let Some(uid) = pod.metadata.uid.as_deref() else {
                    continue;
                };
                if !tracker.should_evict("wrong-node", id, uid, now) {
                    continue;
                }
                self.graceful_delete_pod(pod).await?;
                tracker.record_eviction("wrong-node", id, uid, now);
                break;
            }
            if !found_misplaced {
                tracker.clear("wrong-node", id);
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
        let mut tracker = EvictionTracker::default();
        self.reconcile_failover_volume_with_tracker(
            v,
            nodes,
            pv,
            &mut tracker,
            crate::replication_runtime::now(),
        )
        .await
    }
    pub async fn reconcile_failover_volume_with_tracker(
        &self,
        v: &LocalReplicaVolume,
        nodes: &[Node],
        pv: &PersistentVolume,
        tracker: &mut EvictionTracker,
        now: u64,
    ) -> Result<(), String> {
        if v.spec.delete_requested
            || v.metadata.deletion_timestamp.is_some()
            || v.spec.retired_by.is_some()
        {
            return Ok(());
        }
        let Some(policy) = v.spec.failover.as_ref().filter(|p| p.mode == "Automatic") else {
            return self
                .reconcile_healthy_primary_pods(v, nodes, pv, tracker, now)
                .await;
        };
        let id = v.metadata.name.as_deref().ok_or("volume name missing")?;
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
            self.reconcile_healthy_primary_pods(v, nodes, pv, tracker, now)
                .await?;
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
                self.failover_status(v, &f).await?;
            }
            return self
                .reconcile_healthy_primary_pods(v, nodes, pv, tracker, now)
                .await;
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
        let mut tracker = EvictionTracker::default();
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
                let now = crate::replication_runtime::now();
                for v in volumes {
                    let Some(pv) = pvs
                        .items
                        .iter()
                        .find(|p| volume_pv(p, v.metadata.name.as_deref().unwrap_or("")))
                    else {
                        continue;
                    };
                    // No stale annotation write after a transition: publish from a fresh CR.
                    if let Err(e) = self
                        .reconcile_failover_volume_with_tracker(
                            &v,
                            &nodes.items,
                            pv,
                            &mut tracker,
                            now,
                        )
                        .await
                    {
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
