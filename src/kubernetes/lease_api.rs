//! ResourceVersion-CAS leases for writer self-fencing and failover handoff.
use k8s_openapi::{
    api::coordination::v1::{Lease, LeaseSpec},
    apimachinery::pkg::apis::meta::v1::MicroTime,
};
use kube::{
    Api,
    api::{Patch, PatchParams, PostParams},
};

pub fn name(volume: &str) -> String {
    format!("writer-{volume}")
}
pub fn identity(node: &str, epoch: u64) -> String {
    format!("{node}:{epoch}")
}
pub fn fenced(epoch: u64) -> String {
    format!("fenced:{epoch}")
}

pub async fn renew(
    api: &Api<Lease>,
    volume: &str,
    node: &str,
    epoch: u64,
    seconds: u32,
    previous_fenced_epoch: Option<u64>,
    owner_uid: Option<&str>,
) -> Result<Lease, String> {
    let name = name(volume);
    let holder = identity(node, epoch);
    let now = MicroTime(k8s_openapi::chrono::Utc::now());
    if api
        .get_opt(&name)
        .await
        .map_err(|e| e.to_string())?
        .is_none()
    {
        let lease = Lease {
            metadata: k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta {
                name: Some(name.clone()),
                owner_references: owner_uid.map(|uid| {
                    vec![
                        k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference {
                            api_version: "storage.localreplica.hann.in/v1alpha1".into(),
                            kind: "LocalReplicaVolume".into(),
                            name: volume.into(),
                            uid: uid.into(),
                            controller: Some(true),
                            block_owner_deletion: Some(false),
                        },
                    ]
                }),
                ..Default::default()
            },
            spec: Some(LeaseSpec {
                holder_identity: Some(holder.clone()),
                lease_duration_seconds: Some(seconds as i32),
                lease_transitions: Some(0),
                acquire_time: Some(now.clone()),
                renew_time: Some(now.clone()),
                ..Default::default()
            }),
        };
        match api.create(&PostParams::default(), &lease).await {
            Ok(created) => return Ok(created),
            Err(kube::Error::Api(e)) if e.code == 409 => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    let current = api.get(&name).await.map_err(|e| e.to_string())?;
    let current_holder = holder_of(&current);
    let handoff = previous_fenced_epoch.is_some_and(|old| {
        old.checked_add(1) == Some(epoch) && current_holder == Some(fenced(old).as_str())
    });
    if current_holder != Some(&holder) && !handoff {
        return Err("writer Lease is held or fenced by another epoch".into());
    }
    let spec = LeaseSpec {
        holder_identity: Some(holder),
        lease_duration_seconds: Some(seconds as i32),
        renew_time: Some(now),
        ..current.spec.clone().unwrap_or_default()
    };
    api.patch(&name, &PatchParams::default(), &Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":current.metadata.resource_version},"spec":spec})))
        .await.map_err(|e| e.to_string())
}

/// CAS the lease away from the old holder. A racing renewal either wins first
/// and forces this caller to re-evaluate, or observes the fencing token and
/// cannot extend the old writer's local deadline.
pub async fn fence_expired(
    api: &Api<Lease>,
    volume: &str,
    expected: &str,
    epoch: u64,
    expected_resource_version: &str,
) -> Result<Lease, String> {
    let name = name(volume);
    let current = api.get(&name).await.map_err(|e| e.to_string())?;
    if current.metadata.resource_version.as_deref() != Some(expected_resource_version) {
        return Err("writer Lease changed; re-evaluate expiry".into());
    }
    let mut spec = current.spec.clone().ok_or("writer Lease has no spec")?;
    if spec.holder_identity.as_deref() == Some(fenced(epoch).as_str()) {
        return Ok(current);
    }
    if spec.holder_identity.as_deref() != Some(expected) {
        return Err("writer Lease holder changed; failover must re-evaluate".into());
    }
    spec.holder_identity = Some(fenced(epoch));
    spec.lease_transitions = Some(spec.lease_transitions.unwrap_or_default().saturating_add(1));
    api.patch(&name, &PatchParams::default(), &Patch::Merge(serde_json::json!({"metadata":{"resourceVersion":current.metadata.resource_version},"spec":spec})))
        .await.map_err(|e| e.to_string())
}

pub fn holder_of(lease: &Lease) -> Option<&str> {
    lease.spec.as_ref()?.holder_identity.as_deref()
}
pub fn renew_time(lease: &Lease) -> Option<u64> {
    Some(lease.spec.as_ref()?.renew_time.as_ref()?.0.timestamp() as u64)
}

pub use holder_of as holder;
