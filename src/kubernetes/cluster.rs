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
    #[serde(default)]
    pub delete_requested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<ReplicaPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<RecoveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_by: Option<String>,
}
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
pub struct RecoveryPolicy {
    pub source_volume: String,
    pub source_uid: String,
    pub minimum_checkpoint: u64,
    pub writer_epoch: u64,
    pub backend_volume_id: String,
    pub operator_fenced: bool,
    pub rollback_accepted: bool,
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
}
pub fn valid_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Admission prevents accidental re-placement or resize from creating a second writer.
pub fn crd() -> serde_json::Value {
    use kube::CustomResourceExt;
    let mut crd = serde_json::to_value(LocalReplicaVolume::crd()).expect("serialize CRD");
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["x-kubernetes-validations"] = serde_json::json!([
        {"rule":"self.node_id == oldSelf.node_id","message":"node placement is immutable; fenced recovery requires a separate protocol"},
        {"rule":"self.size_bytes == oldSelf.size_bytes","message":"resize is not supported"},
        {"rule":"self.request_name == oldSelf.request_name","message":"volume request identity is immutable"},
        {"rule":"has(self.replica) == has(oldSelf.replica) && (!has(self.replica) || self.replica == oldSelf.replica)","message":"replica placement and identity are immutable"},
        {"rule":"has(self.recovery) == has(oldSelf.recovery) && (!has(self.recovery) || self.recovery == oldSelf.recovery)","message":"recovery identity is immutable"},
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
