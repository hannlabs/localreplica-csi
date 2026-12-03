//! Pure eligibility and transition rules for automatic failover.
//! Kubernetes readiness timeout plus cooperative writer Lease revocation.
//! This policy abandons a node; it does not prove physical isolation.
use crate::cluster::{FailoverPolicy, ReplicaStatus};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Disabled,
    Wait(&'static str),
    FenceExpiredLease {
        holder: String,
        resource_version: String,
    },
    Promote {
        target: String,
        checkpoint_seq: u64,
        next_epoch: u64,
    },
}

pub struct Observation<'a> {
    pub policy: Option<&'a FailoverPolicy>,
    pub current_node: &'a str,
    pub current_epoch: u64,
    pub replica_node: Option<&'a str>,
    pub replica: Option<&'a ReplicaStatus>,
    pub replica_node_ready: bool,
    pub pv_allows_replica: bool,
    pub primary_node_failed: bool,
    pub lease_holder: Option<&'a str>,
    pub lease_resource_version: Option<&'a str>,
    pub lease_renewed_at: Option<u64>,
    pub lease_fenced: bool,
    pub primary_not_ready_since: Option<u64>,
    pub abandonment_committed: bool,
    pub now: u64,
}

/// Fail closed on stale checkpoints, unavailable targets, ambiguous leases,
/// or clock values. `Wait` reasons are stable bounded labels suitable for status.
pub fn decide(o: Observation<'_>) -> Decision {
    let Some(policy) = o.policy.filter(|p| p.mode == "Automatic") else {
        return Decision::Disabled;
    };
    if !o.abandonment_committed {
        if !o.primary_node_failed {
            return Decision::Wait("primary_not_failed");
        }
        let Some(since) = o.primary_not_ready_since else {
            return Decision::Wait("node_failure_timestamp_missing");
        };
        if since == 0 || since > o.now {
            return Decision::Wait("node_failure_timestamp_invalid");
        }
        if o.now - since < policy.node_not_ready_timeout_seconds as u64 {
            return Decision::Wait("node_not_ready_timeout_pending");
        }
    }
    let (Some(target), Some(replica)) = (o.replica_node, o.replica) else {
        return Decision::Wait("replica_missing");
    };
    if target == o.current_node || !o.replica_node_ready {
        return Decision::Wait("replica_node_unavailable");
    }
    if !o.pv_allows_replica {
        return Decision::Wait("pv_topology_blocks_replica");
    }
    if replica.phase != "Synced" && replica.phase != "Frozen" {
        return Decision::Wait("replica_not_complete");
    }
    if replica.node_id != target
        || replica.writer_epoch != o.current_epoch
        || replica.checkpoint_seq == 0
    {
        return Decision::Wait("replica_identity_mismatch");
    }
    if replica.checkpoint_created_at == 0
        || o.now < replica.checkpoint_created_at
        || o.now - replica.checkpoint_created_at > policy.max_checkpoint_age_seconds as u64
    {
        return Decision::Wait("checkpoint_too_old");
    }
    let (Some(holder), Some(rv), Some(renewed)) =
        (o.lease_holder, o.lease_resource_version, o.lease_renewed_at)
    else {
        return Decision::Wait("writer_lease_missing");
    };
    let expiry = renewed
        .saturating_add(policy.lease_duration_seconds as u64)
        .saturating_add(policy.max_clock_skew_seconds as u64);
    if o.now <= expiry {
        return Decision::Wait("writer_lease_not_expired");
    }
    let is_fenced = holder == super::lease_api::fenced(o.current_epoch);
    if !is_fenced && holder != format!("{}:{}", o.current_node, o.current_epoch) {
        return Decision::Wait("writer_lease_holder_mismatch");
    }
    let Some(next_epoch) = o.current_epoch.checked_add(1) else {
        return Decision::Wait("writer_epoch_overflow");
    };
    if !o.lease_fenced || !is_fenced {
        return Decision::FenceExpiredLease {
            holder: holder.to_owned(),
            resource_version: rv.to_owned(),
        };
    }
    // The fenced token prevents cooperative agents from renewing the old epoch.
    // It cannot stop a paused kernel or independently fence a physical host.
    Decision::Promote {
        target: target.to_owned(),
        checkpoint_seq: replica.checkpoint_seq,
        next_epoch,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn observation<'a>(policy: &'a FailoverPolicy, replica: &'a ReplicaStatus) -> Observation<'a> {
        Observation {
            policy: Some(policy),
            current_node: "coal",
            current_epoch: 4,
            replica_node: Some("nifty"),
            replica: Some(replica),
            replica_node_ready: true,
            pv_allows_replica: true,
            primary_node_failed: true,
            lease_holder: Some("fenced:4"),
            lease_resource_version: Some("12"),
            lease_renewed_at: Some(100),
            now: 150,
            lease_fenced: true,
            primary_not_ready_since: Some(50),
            abandonment_committed: false,
        }
    }
    #[test]
    fn promotes_only_fresh_complete_replica_after_expiry_and_fence_cas() {
        let policy = FailoverPolicy {
            mode: "Automatic".into(),
            lease_duration_seconds: 30,
            max_clock_skew_seconds: 5,
            max_checkpoint_age_seconds: 120,
            node_not_ready_timeout_seconds: 60,
        };
        let replica = ReplicaStatus {
            phase: "Synced".into(),
            node_id: "nifty".into(),
            writer_epoch: 4,
            checkpoint_seq: 8,
            checkpoint_created_at: 140,
            ..Default::default()
        };
        let mut observed = observation(&policy, &replica);
        observed.lease_fenced = false;
        observed.lease_holder = Some("coal:4");
        assert_eq!(
            decide(observed),
            Decision::FenceExpiredLease {
                holder: "coal:4".into(),
                resource_version: "12".into()
            }
        );
        assert_eq!(
            decide(observation(&policy, &replica)),
            Decision::Promote {
                target: "nifty".into(),
                checkpoint_seq: 8,
                next_epoch: 5
            }
        );
        let mut topology_blocked = observation(&policy, &replica);
        topology_blocked.pv_allows_replica = false;
        assert_eq!(
            decide(topology_blocked),
            Decision::Wait("pv_topology_blocks_replica")
        );
        let mut stale = observation(&policy, &replica);
        stale.lease_renewed_at = Some(120);
        assert_eq!(decide(stale), Decision::Wait("writer_lease_not_expired"));
        let mut pending = observation(&policy, &replica);
        pending.primary_not_ready_since = Some(100);
        assert_eq!(
            decide(pending),
            Decision::Wait("node_not_ready_timeout_pending")
        );
        let mut recovered = observation(&policy, &replica);
        recovered.primary_node_failed = false;
        assert_eq!(decide(recovered), Decision::Wait("primary_not_failed"));
        let mut missing = observation(&policy, &replica);
        missing.primary_not_ready_since = None;
        assert_eq!(
            decide(missing),
            Decision::Wait("node_failure_timestamp_missing")
        );
        let mut committed = observation(&policy, &replica);
        committed.abandonment_committed = true;
        committed.primary_node_failed = false;
        committed.primary_not_ready_since = None;
        assert!(matches!(decide(committed), Decision::Promote { .. }));
        let mut boundary = observation(&policy, &replica);
        boundary.primary_not_ready_since = Some(91);
        assert_eq!(
            decide(boundary),
            Decision::Wait("node_not_ready_timeout_pending")
        );
        let mut boundary = observation(&policy, &replica);
        boundary.primary_not_ready_since = Some(90);
        assert!(matches!(decide(boundary), Decision::Promote { .. }));
        let mut future = observation(&policy, &replica);
        future.primary_not_ready_since = Some(151);
        assert_eq!(
            decide(future),
            Decision::Wait("node_failure_timestamp_invalid")
        );
        let mut incomplete = replica;
        incomplete.phase = "Retrying".into();
        assert_eq!(
            decide(observation(&policy, &incomplete)),
            Decision::Wait("replica_not_complete")
        );
        let mut blocked = observation(&policy, &incomplete);
        blocked.pv_allows_replica = false;
        assert_eq!(
            decide(blocked),
            Decision::Wait("pv_topology_blocks_replica")
        );
    }
}
