//! Independent inventory sampler. HTTP only reads a completed cached snapshot.
use crate::{
    Result,
    driver::Driver,
    metrics::{Exporter, Text},
};
use std::path::Path;

pub fn volumes(text: &mut Text, volumes: &[crate::cluster::LocalReplicaVolume]) {
    let mut nodes = std::collections::BTreeSet::new();
    for volume in volumes {
        nodes.insert(volume.spec.node_id.as_str());
        for policy in volume.spec.followers() {
            nodes.insert(policy.node_id.as_str());
        }
        let Some(id) = volume.metadata.name.as_deref() else {
            continue;
        };
        let labels = [("volume", id), ("node", volume.spec.node_id.as_str())];
        let phase = volume
            .status
            .as_ref()
            .map_or("Unknown", |s| s.phase.as_str());
        text.sample(
            "localreplica_volume_state",
            &[
                ("volume", id),
                ("node", &volume.spec.node_id),
                ("phase", phase),
            ],
            1,
        );
        text.sample(
            "localreplica_volume_capacity_bytes",
            &labels,
            volume.spec.size_bytes,
        );
        text.sample(
            "localreplica_volume_created_timestamp_seconds",
            &labels,
            volume
                .metadata
                .creation_timestamp
                .as_ref()
                .map_or(0, |t| t.0.timestamp()),
        );
        let deleting = volume.spec.delete_requested || volume.metadata.deletion_timestamp.is_some();
        text.sample(
            "localreplica_volume_delete_requested",
            &labels,
            u8::from(deleting),
        );
        text.sample(
            "localreplica_volume_retired",
            &labels,
            u8::from(volume.spec.retired_by.is_some()),
        );
        text.sample(
            "localreplica_volume_replica_required",
            &labels,
            u8::from(
                volume.spec.replica.is_some() && !deleting && volume.spec.retired_by.is_none(),
            ),
        );
        let ready_followers = volume
            .spec
            .followers()
            .filter(|p| {
                volume.follower_status(&p.node_id).is_some_and(|s| {
                    s.phase == "Synced"
                        && s.writer_epoch == volume.spec.writer_epoch
                        && s.checkpoint_seq > 0
                })
            })
            .count();
        text.sample(
            "localreplica_volume_replica_count_desired",
            &labels,
            volume.spec.replica_count() as u64,
        );
        text.sample(
            "localreplica_volume_replica_count_synced",
            &labels,
            ready_followers as u64,
        );
        for peer in volume.spec.followers() {
            let status = volume.follower_status(&peer.node_id);
            let labels = [
                ("volume", id),
                ("node", volume.spec.node_id.as_str()),
                ("replica_node", peer.node_id.as_str()),
            ];
            text.sample(
                "localreplica_follower_checkpoint_timestamp_seconds",
                &labels,
                status.map_or(0, |s| s.checkpoint_created_at),
            );
            text.sample(
                "localreplica_follower_checkpoint_sequence",
                &labels,
                status.map_or(0, |s| s.checkpoint_seq),
            );
            text.sample(
                "localreplica_follower_writer_epoch",
                &labels,
                status.map_or(0, |s| s.writer_epoch),
            );
            text.sample(
                "localreplica_follower_state",
                &[
                    ("volume", id),
                    ("node", volume.spec.node_id.as_str()),
                    ("replica_node", peer.node_id.as_str()),
                    ("phase", status.map_or("Unknown", |s| s.phase.as_str())),
                ],
                1,
            );
        }
        // Aggregate freshness conservatively: an absent follower contributes 0.
        let replica = volume
            .spec
            .followers()
            .min_by_key(|p| {
                volume
                    .follower_status(&p.node_id)
                    .map_or(0, |s| s.checkpoint_created_at)
            })
            .and_then(|p| volume.follower_status(&p.node_id));

        text.sample(
            "localreplica_volume_writer_epoch",
            &labels,
            volume.spec.writer_epoch,
        );
        if let Some(failover) = volume.status.as_ref().and_then(|s| s.failover.as_ref()) {
            text.sample(
                "localreplica_volume_failover_state",
                &[
                    ("volume", id),
                    ("node", &volume.spec.node_id),
                    ("phase", failover.phase.as_str()),
                ],
                1,
            );
            text.sample(
                "localreplica_volume_failover_checkpoint_sequence",
                &labels,
                failover.checkpoint_seq,
            );
            text.sample(
                "localreplica_volume_failover_started_timestamp_seconds",
                &labels,
                failover.started_at,
            );
        } else {
            text.sample(
                "localreplica_volume_failover_state",
                &[
                    ("volume", id),
                    ("node", &volume.spec.node_id),
                    ("phase", "Idle"),
                ],
                1,
            );
        }
        text.sample(
            "localreplica_volume_replica_checkpoint_timestamp_seconds",
            &labels,
            replica.map_or(0, |s| s.checkpoint_created_at),
        );
        text.sample(
            "localreplica_volume_replica_checkpoint_sequence",
            &labels,
            replica.map_or(0, |s| s.checkpoint_seq),
        );
    }
    for node in nodes {
        text.sample("localreplica_node_metrics_expected", &[("node", node)], 1);
    }
}
fn layers(text: &mut Text, root: &Path, id: &str, node: &str) -> Result<()> {
    use std::{collections::BTreeSet, fs};
    let labels = [("volume", id), ("node", node)];
    let state: crate::State = serde_json::from_slice(&fs::read(root.join("state.json"))?)?;
    let mut referenced = BTreeSet::new();
    let mut states = vec![state];
    for directory in ["pins", "history"] {
        let d = root.join(directory);
        if !d.exists() {
            continue;
        }
        for entry in fs::read_dir(d)? {
            let p = entry?.path();
            if p.extension().is_some_and(|x| x == "json") {
                states.push(serde_json::from_slice::<crate::State>(&fs::read(p)?)?);
            }
        }
    }
    for s in states {
        for l in s.layers {
            referenced.insert(l.name);
        }
        if let Some(a) = s.active {
            referenced.insert(a);
        }
    }
    let (mut files, mut garbage) = (0, 0);
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if crate::valid_name(name) && entry.file_type()?.is_file() {
            files += 1;
            if !referenced.contains(name) {
                garbage += entry.metadata()?.len();
            }
        }
    }
    text.sample("localreplica_local_volume_layer_files", &labels, files);
    text.sample(
        "localreplica_local_volume_unreferenced_layer_bytes",
        &labels,
        garbage,
    );
    text.sample(
        "localreplica_local_volume_transfer_pending",
        &labels,
        u8::from(root.join("pins/internal-rolling.json").exists()),
    );
    Ok(())
}
fn node_snapshot(driver: &Driver) -> std::result::Result<String, String> {
    let agent = driver.agent.as_ref().ok_or("node role required")?;
    // Never queue behind stalled CSI operations. Inventory freshness then alerts.
    let (root, local, jobs) = {
        let a = agent.try_lock().map_err(|_| "agent busy")?;
        let mut statement = a
            .store
            .0
            .prepare("SELECT id,phase,attempts FROM replication_jobs")
            .map_err(|e| e.to_string())?;
        let jobs = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, u64>(2)?,
                ))
            })
            .map_err(|e| e.to_string())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        (
            a.root.clone(),
            a.store.list().map_err(|e| e.to_string())?,
            jobs,
        )
    };
    let mut text = Text::default();
    let (available, total, free_inodes, total_inodes) =
        crate::capacity::filesystem(&root).map_err(|e| e.to_string())?;
    let reserved = crate::capacity::reserved(&root).map_err(|e| e.to_string())?;
    for (name, value) in [
        ("localreplica_filesystem_available_bytes", available),
        ("localreplica_filesystem_size_bytes", total),
        ("localreplica_filesystem_reserved_bytes", reserved),
        ("localreplica_filesystem_free_inodes", free_inodes),
        ("localreplica_filesystem_inodes", total_inodes),
    ] {
        text.sample(name, &[("node", &driver.node)], value);
    }
    for (id, phase, attempts) in jobs {
        text.sample(
            "localreplica_replication_job_state",
            &[("volume", &id), ("node", &driver.node), ("phase", &phase)],
            1,
        );
        text.sample(
            "localreplica_replication_retry_attempts",
            &[("volume", &id), ("node", &driver.node)],
            attempts,
        );
    }
    for v in local {
        text.sample(
            "localreplica_local_volume_state",
            &[
                ("volume", &v.id),
                ("node", &driver.node),
                ("phase", &v.phase),
            ],
            1,
        );
        let path = root.join("volumes").join(&v.id);
        if !path.exists() {
            continue;
        }
        let success = layers(&mut text, &path, &v.id, &driver.node).is_ok();
        text.sample(
            "localreplica_local_volume_collection_success",
            &[("volume", &v.id), ("node", &driver.node)],
            u8::from(success),
        );
    }
    Ok(text.render())
}
pub async fn collect(driver: Driver, exporter: Exporter) {
    loop {
        let result = if driver.controller {
            driver
                .volumes
                .list(&kube::api::ListParams::default())
                .await
                .map(|list| {
                    let mut t = Text::default();
                    volumes(&mut t, &list.items);
                    t.render()
                })
                .map_err(|e| e.to_string())
        } else {
            let driver = driver.clone();
            tokio::task::spawn_blocking(move || node_snapshot(&driver))
                .await
                .map_err(|e| e.to_string())
                .and_then(|v| v)
        };
        match result {
            Ok(snapshot) => exporter.publish(snapshot),
            Err(e) => {
                exporter.failed();
                eprintln!("metrics collection: {e}");
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recovery_point_uses_checkpoint_time_not_observation_and_excludes_retired_volumes() {
        let mut volume=crate::cluster::LocalReplicaVolume::new("vol-test",serde_json::from_value(serde_json::json!({"request_name":"test","size_bytes":8388608,"node_id":"node-a","replica":{"node_id":"node-b","address":"node-b:7443","server_name":"node-b","primary_certificate_sha256":"test","interval_seconds":30}})).unwrap());
        volume.status = Some(crate::cluster::VolumeStatus {
            replica: Some(crate::cluster::ReplicaStatus {
                node_id: "node-b".into(),
                checkpoint_created_at: 123,
                observed_at: 99999,
                ..Default::default()
            }),
            ..Default::default()
        });
        let mut text = Text::default();
        volumes(&mut text, &[volume.clone()]);
        let text = text.render();
        assert!(text.contains("localreplica_volume_replica_checkpoint_timestamp_seconds{volume=\"vol-test\",node=\"node-a\"} 123\n"));
        assert!(!text.contains("99999"));
        volume.spec.retired_by = Some("vol-new".into());
        let mut text = Text::default();
        volumes(&mut text, &[volume.clone()]);
        assert!(text.render().contains(
            "localreplica_volume_replica_required{volume=\"vol-test\",node=\"node-a\"} 0\n"
        ));
        volume.spec.retired_by = None;
        volume.spec.delete_requested = true;
        let mut text = Text::default();
        volumes(&mut text, &[volume]);
        assert!(text.render().contains(
            "localreplica_volume_replica_required{volume=\"vol-test\",node=\"node-a\"} 0\n"
        ));
    }
    #[tokio::test]
    async fn node_inventory_survives_failed_layout_and_never_waits_for_agent_lock() -> Result<()> {
        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        std::fs::create_dir(&kubelet)?;
        let root = t.path().join("agent");
        let agent = crate::agent::Agent::open(&root, "node-a", &kubelet)?;
        agent.store.reserve(&crate::store::LocalVolume {
            id: "vol-broken".into(),
            bytes: 8388608,
            device: 0,
            phase: "RecoveryRequired".into(),
            staging: String::new(),
        })?;
        std::fs::create_dir_all(root.join("volumes/vol-broken"))?;
        std::fs::write(root.join("volumes/vol-broken/state.json"), b"{")?;
        let client = kube::Client::try_from(kube::Config::new("http://127.0.0.1:9".parse()?))?;
        let driver = Driver::node(client, agent);
        let text = node_snapshot(&driver).unwrap();
        assert!(text.contains(
            "localreplica_local_volume_collection_success{volume=\"vol-broken\",node=\"node-a\"} 0"
        ));
        assert!(text.contains("localreplica_filesystem_available_bytes"));
        let _guard = driver.agent.as_ref().unwrap().lock().unwrap();
        assert!(node_snapshot(&driver).is_err());
        Ok(())
    }
}

#[cfg(test)]
mod multi_replica_tests {
    use super::*;
    #[test]
    fn every_follower_has_metrics_and_missing_follower_cannot_look_fully_redundant() {
        let volume:crate::cluster::LocalReplicaVolume=serde_json::from_value(serde_json::json!({"apiVersion":"storage.localreplica.hann.in/v1alpha1","kind":"LocalReplicaVolume","metadata":{"name":"multi"},"spec":{"request_name":"claim","size_bytes":8388608,"node_id":"a","replica":{"node_id":"b","address":"b:7443","server_name":"b","primary_certificate_sha256":"f","interval_seconds":30},"additional_replicas":[{"node_id":"c","address":"c:7443","server_name":"c","primary_certificate_sha256":"f","interval_seconds":30}]},"status":{"phase":"Staged","reason":"","observed_node":"a","replica_statuses":{"b":{"node_id":"b","phase":"Synced","checkpoint_seq":8,"checkpoint_created_at":123,"writer_epoch":1,"backend_volume_id":"backend","observed_at":0,"reason":""}}}})).unwrap();
        let mut text = Text::default();
        volumes(&mut text, &[volume]);
        let text = text.render();
        assert!(text.contains(
            "localreplica_volume_replica_count_desired{volume=\"multi\",node=\"a\"} 3\n"
        ));
        assert!(
            text.contains(
                "localreplica_volume_replica_count_synced{volume=\"multi\",node=\"a\"} 1\n"
            )
        );
        assert!(text.contains("localreplica_volume_replica_checkpoint_timestamp_seconds{volume=\"multi\",node=\"a\"} 0\n"));
        assert!(text.contains("replica_node=\"c\",phase=\"Unknown\""));
        assert!(text.contains("localreplica_node_metrics_expected{node=\"c\"} 1\n"));
    }
}
