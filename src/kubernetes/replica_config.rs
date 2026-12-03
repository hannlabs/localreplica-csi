//! Per-claim replica policy and deterministic placement on distinct healthy nodes.
use crate::{
    cluster::{ReplicaPolicy, TOPOLOGY},
    csi::TopologyRequirement,
    replica::TlsFiles,
};
use k8s_openapi::api::core::v1::Node;
use std::path::Path;
pub fn count(
    pvc: Option<&str>,
    storage_class: Option<&str>,
    global: Option<&str>,
) -> Result<usize, String> {
    let value = pvc.or(storage_class).or(global).unwrap_or("2");
    let n = value
        .parse::<usize>()
        .map_err(|_| "replicas must be an integer in 1..64")?;
    if !(1..=64).contains(&n) {
        return Err("replicas must be in 1..64 (including the primary)".into());
    }
    Ok(n)
}
pub fn place(
    nodes: &[Node],
    primary: &str,
    count: usize,
    directory: &Path,
    requirements: Option<&TopologyRequirement>,
    fingerprint: &str,
    interval: u64,
) -> Result<Vec<ReplicaPolicy>, String> {
    let mut candidates = nodes
        .iter()
        .filter(|n| n.metadata.name.as_deref() != Some(primary))
        .collect::<Vec<_>>();
    candidates.sort_by_key(|n| n.metadata.name.clone());
    let peers = candidates
        .into_iter()
        .filter_map(|n| {
            let name = n.metadata.name.as_ref()?;
            if n.metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("hann.in/localreplica"))
                .is_some_and(|v| v != "true")
            {
                return None;
            }
            if !n
                .status
                .as_ref()?
                .conditions
                .as_ref()?
                .iter()
                .any(|c| c.type_ == "Ready" && c.status == "True")
            {
                return None;
            }
            if requirements
                .filter(|r| !r.requisite.is_empty())
                .is_some_and(|r| {
                    !r.requisite
                        .iter()
                        .any(|t| t.segments.get(TOPOLOGY) == Some(name))
                })
            {
                return None;
            }
            if !TlsFiles::for_node(directory, name).ok()?.cert.is_file() {
                return None;
            }
            let ip = n
                .status
                .as_ref()?
                .addresses
                .as_ref()?
                .iter()
                .find(|a| a.type_ == "InternalIP")?
                .address
                .parse::<std::net::IpAddr>()
                .ok()?;
            Some(ReplicaPolicy {
                node_id: name.clone(),
                address: std::net::SocketAddr::new(ip, 7443).to_string(),
                server_name: name.clone(),
                primary_certificate_sha256: fingerprint.into(),
                interval_seconds: interval,
            })
        })
        .take(count - 1)
        .collect::<Vec<_>>();
    if peers.len() + 1 != count {
        return Err(format!(
            "requested {count} copies but only {} eligible distinct storage nodes are available",
            peers.len() + 1
        ));
    }
    Ok(peers)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn precedence_defaults_and_invalid_values() {
        assert_eq!(count(None, None, None).unwrap(), 2);
        assert_eq!(count(None, None, Some("4")).unwrap(), 4);
        assert_eq!(count(None, Some("3"), Some("4")).unwrap(), 3);
        assert_eq!(count(Some("1"), Some("3"), Some("4")).unwrap(), 1);
        for n in ["0", "65", "-1", "bad", ""] {
            assert!(count(Some(n), None, None).is_err());
        }
    }
}
