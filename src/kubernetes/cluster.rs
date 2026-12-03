//! Kubernetes is authoritative for desired volume identity and placement.
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
pub const DRIVER: &str = "localreplica.csi.hann.in";
pub const TOPOLOGY: &str = "localreplica.csi.hann.in/node";
pub const NAMESPACE: &str = "localreplica-system";
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[kube(
    group = "storage.localreplica.hann.in",
    version = "v1alpha1",
    kind = "LocalReplicaVolume",
    namespaced,
    status = "VolumeStatus"
)]
pub struct VolumeSpec {
    pub request_name: String,
    pub size_bytes: u64,
    pub node_id: String,
    #[serde(default = "initial_epoch")]
    pub writer_epoch: u64,
    #[serde(default)]
    pub delete_requested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<ReplicaPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failover: Option<FailoverPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<RecoveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_by: Option<String>,
}
fn default_not_ready_timeout() -> u32 {
    300
}
fn initial_epoch() -> u64 {
    1
}
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
pub struct FailoverPolicy {
    pub mode: String,
    pub lease_duration_seconds: u32,
    pub max_clock_skew_seconds: u32,
    pub max_checkpoint_age_seconds: u32,
    #[serde(default = "default_not_ready_timeout")]
    pub node_not_ready_timeout_seconds: u32,
}
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
pub struct RecoveryPolicy {
    pub source_volume: String,
    pub source_uid: String,
    pub minimum_checkpoint: u64,
    pub writer_epoch: u64,
    pub backend_volume_id: String,
    pub operator_fenced: bool,
    #[serde(default)]
    pub node_abandonment_accepted: bool,
    pub rollback_accepted: bool,
    #[serde(default)]
    pub target_node: String,
    #[serde(default)]
    pub target_epoch: u64,
    #[serde(default)]
    pub fence_lease_resource_version: String,
}
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
pub struct ReplicaPolicy {
    pub node_id: String,
    pub address: String,
    pub server_name: String,
    pub primary_certificate_sha256: String,
    pub interval_seconds: u64,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default, JsonSchema, PartialEq)]
pub struct ReplicaStatus {
    pub node_id: String,
    pub phase: String,
    pub checkpoint_seq: u64,
    pub checkpoint_created_at: u64,
    pub writer_epoch: u64,
    pub backend_volume_id: String,
    pub observed_at: u64,
    pub reason: String,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default, JsonSchema, PartialEq)]
pub struct VolumeStatus {
    pub phase: String,
    pub reason: String,
    pub observed_node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<ReplicaStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failover: Option<FailoverStatus>,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default, JsonSchema, PartialEq)]
pub struct FailoverStatus {
    pub phase: String,
    pub from_node: String,
    pub to_node: String,
    pub checkpoint_seq: u64,
    pub started_at: u64,
    pub reason: String,
    #[serde(default)]
    pub handoff_id: String,
    #[serde(default)]
    pub abandoned_node_uid: String,
    #[serde(default)]
    pub source_epoch: u64,
    #[serde(default)]
    pub node_not_ready_since: u64,
}
pub fn valid_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Admission prevents accidental re-placement or resize from creating a second writer.
pub fn crd() -> serde_json::Value {
    use kube::CustomResourceExt;
    let mut crd = serde_json::to_value(LocalReplicaVolume::crd()).expect("serialize CRD");
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["x-kubernetes-validations"] = serde_json::json!([
        {"rule":"!has(self.failover) || (self.failover.mode == 'Automatic' && has(self.replica) && self.failover.lease_duration_seconds >= 10 && self.failover.lease_duration_seconds <= 120 && self.failover.max_clock_skew_seconds >= 1 && self.failover.max_clock_skew_seconds < self.failover.lease_duration_seconds && self.failover.max_checkpoint_age_seconds > 0 && self.failover.node_not_ready_timeout_seconds >= 10 && self.failover.node_not_ready_timeout_seconds <= 86400)","message":"automatic failover requires two replicas and bounded lease parameters"},
        {"rule":"!has(self.replica) || self.replica.node_id != self.node_id","message":"replica must be on a distinct node"},
        {"rule":"self.node_id == oldSelf.node_id || (has(self.recovery) && self.writer_epoch == oldSelf.writer_epoch + 1 && self.node_id == self.recovery.target_node && self.recovery.target_epoch == self.writer_epoch)","message":"writer placement may change only in a single-epoch lease handoff"},
        {"rule":"self.writer_epoch == oldSelf.writer_epoch || (has(self.failover) && self.failover.mode == 'Automatic' && has(oldSelf.replica) && has(self.replica) && has(self.recovery) && self.writer_epoch == oldSelf.writer_epoch + 1 && self.node_id == oldSelf.replica.node_id && self.replica.node_id == oldSelf.node_id && self.recovery.writer_epoch == oldSelf.writer_epoch && self.recovery.target_epoch == self.writer_epoch && self.recovery.target_node == self.node_id && self.recovery.node_abandonment_accepted && self.recovery.rollback_accepted && size(self.recovery.fence_lease_resource_version) > 0)","message":"writer epoch must advance exactly once during lease handoff"},
        {"rule":"self.size_bytes == oldSelf.size_bytes","message":"resize is not supported"},
        {"rule":"self.request_name == oldSelf.request_name","message":"volume request identity is immutable"},
        {"rule":"has(self.replica) == has(oldSelf.replica) && (!has(self.replica) || self.replica == oldSelf.replica || (self.writer_epoch == oldSelf.writer_epoch + 1 && self.replica.node_id == oldSelf.node_id && has(self.recovery) && self.recovery.target_epoch == self.writer_epoch))","message":"replica identity may change only during a single-epoch recovery"},
        {"rule":"has(self.recovery) == has(oldSelf.recovery) || (!has(oldSelf.recovery) && has(self.recovery) && self.writer_epoch == oldSelf.writer_epoch + 1 && self.recovery.target_node == self.node_id && self.recovery.target_epoch == self.writer_epoch && size(self.recovery.fence_lease_resource_version) > 0)","message":"recovery may be added only during a fenced single-epoch transition"},
        {"rule":"!has(oldSelf.recovery) || (has(self.recovery) && (self.recovery == oldSelf.recovery || (self.writer_epoch == oldSelf.writer_epoch + 1 && self.recovery.writer_epoch == oldSelf.writer_epoch && self.recovery.target_epoch == self.writer_epoch)))","message":"recovery transaction may change only for the next epoch"},
        {"rule":"has(self.failover) == has(oldSelf.failover) && (!has(self.failover) || self.failover == oldSelf.failover)","message":"automatic failover policy is immutable"},
        {"rule":"!has(oldSelf.retired_by) || (has(self.retired_by) && self.retired_by == oldSelf.retired_by)","message":"retired ownership cannot be reverted or reassigned"},
        {"rule":"!oldSelf.delete_requested || self.delete_requested","message":"deletion cannot be cancelled after acceptance"}
    ]);
    crd
}

pub const FINALIZER: &str = "storage.localreplica.hann.in/protect";
/// Remove only our protection, with a resourceVersion precondition so a
/// concurrent finalizer update cannot be lost by a merge patch.
pub async fn release_protection(api: &kube::Api<LocalReplicaVolume>, id: &str) -> kube::Result<()> {
    use kube::api::{Patch, PatchParams};
    let Some(current) = api.get_opt(id).await? else {
        return Ok(());
    };
    let finals = current.metadata.finalizers.unwrap_or_default();
    if !finals.iter().any(|f| f == FINALIZER) {
        return Ok(());
    }
    let keep: Vec<_> = finals.into_iter().filter(|f| f != FINALIZER).collect();
    api.patch(id,&PatchParams::default(),&Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":current.metadata.resource_version,"finalizers":keep}}))).await?;
    Ok(())
}
