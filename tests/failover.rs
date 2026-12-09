//! Integration tests execute the real coordinator/Lease API against a small
//! Kubernetes HTTP fixture. No cloud resources or host block devices are used.
use localreplica_csi::{cluster::LocalReplicaVolume, driver::Driver, kubernetes::lease_api};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
const NS: &str = "localreplica-system";
const CR: &str = "/apis/storage.localreplica.hann.in/v1alpha1/namespaces/localreplica-system/localreplicavolumes/vol-test";
const LEASE: &str =
    "/apis/coordination.k8s.io/v1/namespaces/localreplica-system/leases/writer-vol-test";
const PODS: &str = "/api/v1/namespaces/app/pods";
fn merge(dst: &mut Value, patch: &Value) {
    if let Some(fields) = patch.as_object() {
        if !dst.is_object() {
            *dst = json!({});
        }
        for (k, v) in fields {
            if v.is_null() {
                dst.as_object_mut().unwrap().remove(k);
            } else {
                merge(&mut dst[k], v);
            }
        }
    } else {
        *dst = patch.clone();
    }
}
struct ApiServer {
    address: String,
    objects: Arc<Mutex<BTreeMap<String, Value>>>,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}
impl ApiServer {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let objects = Arc::new(Mutex::new(BTreeMap::<String, Value>::new()));
        let data = objects.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = stop.clone();
        let worker = thread::spawn(move || {
            for incoming in listener.incoming() {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let mut stream = incoming.unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let words: Vec<_> = line.split_whitespace().collect();
                if words.len() < 2 {
                    continue;
                }
                let method = words[0].to_owned();
                let path = words[1].split('?').next().unwrap().to_owned();
                let mut size = 0;
                loop {
                    let mut h = String::new();
                    reader.read_line(&mut h).unwrap();
                    if h == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = h.split_once(':')
                        && k.eq_ignore_ascii_case("content-length")
                    {
                        size = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; size];
                reader.read_exact(&mut body).unwrap();
                let patch: Value = if size > 0 {
                    serde_json::from_slice(&body).unwrap()
                } else {
                    Value::Null
                };
                let mut objects = data.lock().unwrap();
                let mut code = 200;
                let response = if method == "GET" && path == PODS {
                    json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":objects.iter().filter(|(k,_)|k.starts_with(&format!("{PODS}/"))).map(|(_,v)|v).collect::<Vec<_>>()})
                } else if method == "GET" {
                    objects.get(&path).cloned().unwrap_or_else(||{code=404;json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","message":"not found","code":404})})
                } else if method == "POST" {
                    let name = patch["metadata"]["name"].as_str().unwrap();
                    let key = format!("{path}/{name}");
                    assert!(!objects.contains_key(&key));
                    let mut object = patch.clone();
                    object["metadata"]["resourceVersion"] = "1".into();
                    object["metadata"]["uid"] = format!("uid-{name}").into();
                    objects.insert(key, object.clone());
                    object
                } else if method == "PATCH" {
                    let key = path.strip_suffix("/status").unwrap_or(&path).to_owned();
                    let object = objects.get_mut(&key).unwrap();
                    if patch["metadata"]["resourceVersion"] != object["metadata"]["resourceVersion"]
                    {
                        code = 409;
                        json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","message":"RV changed","code":409})
                    } else {
                        let next = object["metadata"]["resourceVersion"]
                            .as_str()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap()
                            + 1;
                        merge(object, &patch);
                        object["metadata"]["resourceVersion"] = next.to_string().into();
                        object.clone()
                    }
                } else if method == "DELETE" {
                    let object = objects.get(&path).unwrap();
                    assert_eq!(patch["preconditions"]["uid"], object["metadata"]["uid"]);
                    objects.remove(&path);
                    json!({"apiVersion":"v1","kind":"Status","status":"Success","code":200})
                } else {
                    panic!("unexpected HTTP request {method} {path}")
                };
                let body = serde_json::to_vec(&response).unwrap();
                write!(stream,"HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).unwrap();
                stream.write_all(&body).unwrap();
            }
        });
        Self {
            address,
            objects,
            stop,
            worker: Some(worker),
        }
    }
    fn set(&self, path: &str, v: Value) {
        self.objects.lock().unwrap().insert(path.into(), v);
    }
    fn get(&self, path: &str) -> Value {
        self.objects.lock().unwrap()[path].clone()
    }
    fn edit(&self, path: &str, patch: Value) {
        let mut objects = self.objects.lock().unwrap();
        let v = objects.get_mut(path).unwrap();
        let rv = v["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            + 1;
        merge(v, &patch);
        v["metadata"]["resourceVersion"] = rv.to_string().into();
    }
    fn volume(&self) -> LocalReplicaVolume {
        serde_json::from_value(self.get(CR)).unwrap()
    }
    fn client(&self) -> kube::Client {
        kube::Client::try_from(kube::Config::new(
            format!("http://{}", self.address).parse().unwrap(),
        ))
        .unwrap()
    }
}
impl Drop for ApiServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(&self.address);
        self.worker.take().unwrap().join().unwrap();
    }
}
struct Environment(Vec<(&'static str, Option<std::ffi::OsString>)>);
impl Environment {
    fn new() -> Self {
        Self(
            [
                "LOCALREPLICA_TLS_DIR",
                "LOCALREPLICA_NAMESPACE",
                "LOCALREPLICA_DEFAULT_REPLICAS",
            ]
            .into_iter()
            .map(|k| (k, std::env::var_os(k)))
            .collect(),
        )
    }
    fn set(&self, key: &str, value: impl AsRef<std::ffi::OsStr>) {
        unsafe {
            std::env::set_var(key, value);
        }
    }
}
impl Drop for Environment {
    fn drop(&mut self) {
        for (k, v) in &self.0 {
            unsafe {
                match v {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }
    }
}
fn node(name: &str, ready: bool) -> k8s_openapi::api::core::v1::Node {
    serde_json::from_value(json!({"metadata":{"name":name,"uid":format!("uid-{name}"),"labels":{"localreplica.csi.hann.in/node":name}},"spec":{"providerID":format!("cloud://{name}")},"status":{"conditions":[{"type":"Ready","status":if ready{"True"}else{"False"},"lastTransitionTime":"2000-01-01T00:00:00Z"}],"addresses":[{"type":"InternalIP","address":if name=="a"{"10.0.0.1"}else{"10.0.0.2"}}]}})).unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_pvc_recovery_is_reentrant_rebuilds_and_can_fail_over_twice() {
    let env = Environment::new();
    env.set("LOCALREPLICA_NAMESPACE", NS);
    let t = tempfile::tempdir().unwrap();
    env.set("LOCALREPLICA_TLS_DIR", t.path());
    for name in ["a", "b"] {
        let cert = rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
        std::fs::write(
            t.path().join(format!("{name}.pem")),
            cert.serialize_pem().unwrap(),
        )
        .unwrap();
    }
    let server = ApiServer::new();
    let driver = Driver::controller(server.client());
    server.set(CR,json!({"apiVersion":"storage.localreplica.hann.in/v1alpha1","kind":"LocalReplicaVolume","metadata":{"name":"vol-test","namespace":NS,"uid":"volume-uid","resourceVersion":"1"},"spec":{"request_name":"pvc-stable","size_bytes":8388608,"node_id":"a","writer_epoch":1,"replica":{"node_id":"b","address":"10.0.0.2:7443","server_name":"b","primary_certificate_sha256":"f".repeat(64),"interval_seconds":5},"failover":{"mode":"Automatic","lease_duration_seconds":30,"max_clock_skew_seconds":5,"max_checkpoint_age_seconds":3600,"node_not_ready_timeout_seconds":60}},"status":{"phase":"Staged","observed_node":"a","reason":"","replica":{"phase":"Synced","node_id":"b","checkpoint_seq":8,"checkpoint_created_at":localreplica_csi::replication_runtime::now()-20,"writer_epoch":1,"backend_volume_id":"backend","observed_at":0,"reason":""}}}));
    server.set(LEASE,json!({"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"writer-vol-test","namespace":NS,"resourceVersion":"1"},"spec":{"holderIdentity":"a:1","leaseDurationSeconds":30,"renewTime":"2000-01-01T00:00:00.000000Z"}}));
    let pv:k8s_openapi::api::core::v1::PersistentVolume=serde_json::from_value(json!({"metadata":{"name":"pv-stable","uid":"pv-uid"},"spec":{"csi":{"driver":"localreplica.csi.hann.in","volumeHandle":"vol-test"},"claimRef":{"name":"data","namespace":"app","uid":"pvc-uid"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"localreplica.csi.hann.in/node","operator":"In","values":["a","b"]}]}]}}}})).unwrap();
    let pod = json!({"metadata":{"name":"db-0","namespace":"app","uid":"old-pod","resourceVersion":"1","ownerReferences":[{"apiVersion":"apps/v1","kind":"StatefulSet","name":"db","uid":"db-uid","controller":true}]},"spec":{"nodeName":"a","containers":[],"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"data"}}]}});
    server.set(&format!("{PODS}/db-0"), pod.clone());
    let mut nodes = vec![node("a", false), node("b", true)];
    nodes[0]
        .status
        .as_mut()
        .unwrap()
        .conditions
        .as_mut()
        .unwrap()[0]
        .last_transition_time = Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
        k8s_openapi::chrono::Utc::now(),
    ));
    driver
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(
        server.get(LEASE)["spec"]["holderIdentity"],
        "a:1",
        "short NotReady must not revoke the old writer"
    );
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().reason,
        "node_not_ready_timeout_pending"
    );
    // Recovery resets the continuous failure interval before any handoff.
    let healthy = vec![node("a", true), node("b", true)];
    driver
        .reconcile_failover_volume(&server.volume(), &healthy, &pv)
        .await
        .unwrap();
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Idle"
    );
    driver
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(server.get(LEASE)["spec"]["holderIdentity"], "a:1");
    nodes[0] = node("a", false);
    driver
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Abandoning"
    );
    // A simultaneous controller's stale RV must lose rather than overwrite state.
    let stale = server.volume();
    driver
        .reconcile_failover_volume(&stale, &nodes, &pv)
        .await
        .unwrap();
    assert!(
        driver
            .reconcile_failover_volume(&stale, &nodes, &pv)
            .await
            .is_err()
    );
    assert_eq!(server.get(LEASE)["spec"]["holderIdentity"], "fenced:1");
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Freezing"
    );
    // Crash after Lease revocation but before publishing Freezing. A recovered
    // old Node does not undo the already committed software handoff.
    server.edit(CR, json!({"status":{"failover":{"phase":"Abandoning"}}}));
    Driver::controller(server.client())
        .reconcile_failover_volume(&server.volume(), &healthy, &pv)
        .await
        .unwrap();
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Freezing"
    );
    assert_eq!(
        server.volume().spec.node_id,
        "a",
        "must await actual receiver freeze"
    );
    server.edit(CR, json!({"status":{"replica":{"phase":"Frozen"}}}));
    driver
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    let assigned = server.volume();
    assert_eq!(assigned.spec.node_id, "b");
    assert_eq!(assigned.spec.writer_epoch, 2);
    assert_eq!(assigned.metadata.uid.as_deref(), Some("volume-uid"));
    assert_eq!(
        assigned.spec.recovery.as_ref().unwrap().source_volume,
        "vol-test"
    );
    // Restart the coordinator after assignment commit but before status/Pod cleanup.
    let restarted = Driver::controller(server.client());
    restarted
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert!(
        server
            .objects
            .lock()
            .unwrap()
            .get(&format!("{PODS}/db-0"))
            .is_none()
    );
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Recovering"
    );
    let leases = kube::Api::namespaced(server.client(), NS);
    lease_api::renew(&leases, "vol-test", "b", 2, 30, Some(1), Some("volume-uid"))
        .await
        .unwrap();
    assert_eq!(server.get(LEASE)["spec"]["holderIdentity"], "b:2");
    server.edit(CR, json!({"status":{"phase":"Staged","observed_node":"b"}}));
    restarted
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Rebuilding"
    );
    server.edit(CR,json!({"status":{"replica":{"phase":"Synced","node_id":"a","writer_epoch":2,"checkpoint_seq":12}}}));
    restarted
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(
        server.volume().status.unwrap().failover.unwrap().phase,
        "Complete"
    );
    // Second independent failover uses a new transaction and exact next epoch.
    server.edit(
        LEASE,
        json!({"spec":{"renewTime":"2000-01-01T00:00:00.000000Z"}}),
    );
    let nodes = vec![node("a", true), node("b", false)];
    restarted
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    restarted
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    server.edit(CR, json!({"status":{"replica":{"phase":"Frozen"}}}));
    restarted
        .reconcile_failover_volume(&server.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(server.volume().spec.writer_epoch, 3);
    assert_eq!(server.volume().spec.node_id, "a");
    assert_eq!(server.volume().metadata.name.as_deref(), Some("vol-test"));
    // Old-node kubelet retries must fail before any local mount operation.
    let wrong = Driver {
        node: "b".into(),
        client: server.client(),
        volumes: kube::Api::namespaced(server.client(), NS),
        agent: None,
        controller: false,
    };
    use localreplica_csi::csi::{
        NodePublishVolumeRequest, NodeStageVolumeRequest, VolumeCapability, node_server::Node,
        volume_capability,
    };
    let capability = VolumeCapability {
        access_type: Some(volume_capability::AccessType::Mount(
            volume_capability::MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            },
        )),
        access_mode: Some(volume_capability::AccessMode {
            mode: volume_capability::access_mode::Mode::SingleNodeWriter as i32,
        }),
    };
    let error = wrong
        .node_stage_volume(tonic::Request::new(NodeStageVolumeRequest {
            volume_id: "vol-test".into(),
            volume_capability: Some(capability.clone()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("wrong node"));
    let error = wrong
        .node_publish_volume(tonic::Request::new(NodePublishVolumeRequest {
            volume_id: "vol-test".into(),
            volume_capability: Some(capability),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("ownership changed"));
    // Original provisioning retries retain the logical identity after two moves.
    use localreplica_csi::csi::{
        CapacityRange, CreateVolumeRequest, controller_server::Controller,
    };
    use sha2::{Digest, Sha256};
    let empty_hash = format!("{:x}", Sha256::digest(b"{}"));
    server.edit(CR,json!({"metadata":{"annotations":{"localreplica.hann.in/provisioning-parameters-sha256":empty_hash}}}));
    let retry_capability = VolumeCapability {
        access_type: Some(volume_capability::AccessType::Mount(Default::default())),
        access_mode: Some(volume_capability::AccessMode {
            mode: volume_capability::access_mode::Mode::SingleNodeWriter as i32,
        }),
    };
    // CreateVolume hashes request_name, so this fixture tests the production
    // request at its derived id as well as preserving the same stored UID.
    let retry_id = format!("vol-{:x}", Sha256::digest(b"pvc-stable"))[..52].to_owned();
    let mut retry_object = server.get(CR);
    retry_object["metadata"]["name"] = retry_id.clone().into();
    let retry_path = CR.replace("vol-test", &retry_id);
    server.set(&retry_path, retry_object);
    let retry = driver
        .create_volume(tonic::Request::new(CreateVolumeRequest {
            name: "pvc-stable".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 8388608,
                limit_bytes: 8388608,
            }),
            volume_capabilities: vec![retry_capability],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(retry.volume_id, retry_id);
    assert_eq!(retry.accessible_topology.len(), 2);
    // A renewal between observation and fencing invalidates the old observed RV.
    server.edit(LEASE, json!({"spec":{"holderIdentity":"a:3"}}));
    let old_rv = server.get(LEASE)["metadata"]["resourceVersion"]
        .as_str()
        .unwrap()
        .to_owned();
    server.edit(
        LEASE,
        json!({"spec":{"renewTime":"2099-01-01T00:00:00.000000Z"}}),
    );
    assert!(
        lease_api::fence_expired(&leases, "vol-test", "a:3", 3, &old_rv)
            .await
            .is_err()
    );
    assert_eq!(server.get(LEASE)["spec"]["holderIdentity"], "a:3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_claim_overrides_storage_class_and_global_default_without_changing_existing_volumes() {
    use localreplica_csi::csi::{
        CapacityRange, CreateVolumeRequest, Topology, TopologyRequirement, VolumeCapability,
        controller_server::Controller, volume_capability,
    };
    let env = Environment::new();
    env.set("LOCALREPLICA_NAMESPACE", NS);
    env.set("LOCALREPLICA_DEFAULT_REPLICAS", "2");
    let t = tempfile::tempdir().unwrap();
    env.set("LOCALREPLICA_TLS_DIR", t.path());
    for name in ["a", "b", "c"] {
        let cert = rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
        std::fs::write(
            t.path().join(format!("{name}.pem")),
            cert.serialize_pem().unwrap(),
        )
        .unwrap();
    }
    let api = ApiServer::new();
    let driver = Driver::controller(api.client());
    api.set("/api/v1/nodes",json!({"apiVersion":"v1","kind":"NodeList","metadata":{},"items":[node("a",true),node("b",true),node("c",true)]}));
    let base = CreateVolumeRequest {
        capacity_range: Some(CapacityRange {
            required_bytes: 8388608,
            limit_bytes: 8388608,
        }),
        volume_capabilities: vec![VolumeCapability {
            access_type: Some(volume_capability::AccessType::Mount(Default::default())),
            access_mode: Some(volume_capability::AccessMode {
                mode: volume_capability::access_mode::Mode::SingleNodeWriter as i32,
            }),
        }],
        accessibility_requirements: Some(TopologyRequirement {
            preferred: vec![Topology {
                segments: std::collections::HashMap::from([(
                    "localreplica.csi.hann.in/node".into(),
                    "a".into(),
                )]),
            }],
            requisite: ["a", "b", "c"]
                .into_iter()
                .map(|n| Topology {
                    segments: std::collections::HashMap::from([(
                        "localreplica.csi.hann.in/node".into(),
                        n.into(),
                    )]),
                })
                .collect(),
        }),
        ..Default::default()
    };
    let mut request = base.clone();
    request.name = "default-two".into();
    let two = driver
        .create_volume(tonic::Request::new(request.clone()))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(two.volume_context["replicas"], "2");
    // Changing the global default affects new claims only; retry is idempotent.
    env.set("LOCALREPLICA_DEFAULT_REPLICAS", "3");
    assert_eq!(
        driver
            .create_volume(tonic::Request::new(request))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap()
            .volume_context["replicas"],
        "2"
    );
    let mut request = base.clone();
    request.name = "default-three".into();
    let three = driver
        .create_volume(tonic::Request::new(request))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(three.volume_context["replicas"], "3");
    let volume: LocalReplicaVolume =
        serde_json::from_value(api.get(&CR.replace("vol-test", &three.volume_id))).unwrap();
    assert_eq!(
        volume
            .spec
            .followers()
            .map(|p| p.node_id.as_str())
            .collect::<Vec<_>>(),
        vec!["b", "c"]
    );
    let mut request = base.clone();
    request.name = "sc-one".into();
    request.parameters.insert("replicas".into(), "1".into());
    request
        .parameters
        .insert("failover".into(), "automatic".into());
    assert_eq!(
        driver
            .create_volume(tonic::Request::new(request))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap()
            .volume_context["replicas"],
        "1"
    );
    api.set("/api/v1/namespaces/app/persistentvolumeclaims/claim",json!({"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":{"name":"claim","namespace":"app","uid":"claim-uid","resourceVersion":"1","annotations":{"localreplica.hann.in/replicas":"3"}}}));
    let mut request = base.clone();
    request.name = "claim-three".into();
    request.parameters = std::collections::HashMap::from([
        ("replicas".into(), "1".into()),
        ("csi.storage.k8s.io/pvc/name".into(), "claim".into()),
        ("csi.storage.k8s.io/pvc/namespace".into(), "app".into()),
        ("csi.storage.k8s.io/pvc/uid".into(), "claim-uid".into()),
    ]);
    assert_eq!(
        driver
            .create_volume(tonic::Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap()
            .volume_context["replicas"],
        "3"
    );
    api.edit(
        "/api/v1/namespaces/app/persistentvolumeclaims/claim",
        json!({"metadata":{"annotations":{"localreplica.hann.in/replicas":"1"}}}),
    );
    assert_eq!(
        driver
            .create_volume(tonic::Request::new(request))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    let mut request = base;
    request.name = "too-many".into();
    request.parameters.insert("replicas".into(), "4".into());
    assert_eq!(
        driver
            .create_volume(tonic::Request::new(request))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::ResourceExhausted
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failover_can_promote_additional_follower_and_preserves_all_copy_members() {
    let env = Environment::new();
    env.set("LOCALREPLICA_NAMESPACE", NS);
    let t = tempfile::tempdir().unwrap();
    env.set("LOCALREPLICA_TLS_DIR", t.path());
    for name in ["b", "c"] {
        let cert = rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
        std::fs::write(
            t.path().join(format!("{name}.pem")),
            cert.serialize_pem().unwrap(),
        )
        .unwrap();
    }
    let api = ApiServer::new();
    let driver = Driver::controller(api.client());
    let now = localreplica_csi::replication_runtime::now();
    let b = json!({"node_id":"b","address":"10.0.0.2:7443","server_name":"b","primary_certificate_sha256":"f".repeat(64),"interval_seconds":5});
    let mut c = b.clone();
    c["node_id"] = "c".into();
    c["server_name"] = "c".into();
    c["address"] = "10.0.0.3:7443".into();
    let state = json!({"phase":"Synced","node_id":"c","checkpoint_seq":10,"checkpoint_created_at":now-10,"writer_epoch":1,"backend_volume_id":"backend","observed_at":0,"reason":""});
    api.set(CR,json!({"apiVersion":"storage.localreplica.hann.in/v1alpha1","kind":"LocalReplicaVolume","metadata":{"name":"vol-test","namespace":NS,"uid":"volume-uid","resourceVersion":"1"},"spec":{"request_name":"pvc-stable","size_bytes":8388608,"node_id":"a","writer_epoch":1,"replica":b,"additional_replicas":[c],"failover":{"mode":"Automatic","lease_duration_seconds":30,"max_clock_skew_seconds":5,"max_checkpoint_age_seconds":900,"node_not_ready_timeout_seconds":60}},"status":{"phase":"Staged","observed_node":"a","reason":"","replica_statuses":{"c":state}}}));
    api.set(LEASE,json!({"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"writer-vol-test","namespace":NS,"resourceVersion":"1"},"spec":{"holderIdentity":"a:1","leaseDurationSeconds":30,"renewTime":"2000-01-01T00:00:00.000000Z"}}));
    let pv=serde_json::from_value(json!({"metadata":{"name":"pv-stable"},"spec":{"csi":{"driver":"localreplica.csi.hann.in","volumeHandle":"vol-test"},"claimRef":{"name":"data","namespace":"app","uid":"pvc-uid"}}})).unwrap();
    let mut older = state.clone();
    older["node_id"] = "b".into();
    older["checkpoint_seq"] = 8.into();
    api.edit(CR, json!({"status":{"replica_statuses":{"b":older}}}));
    let nodes = vec![node("a", false), node("b", true), node("c", true)];
    assert_eq!(
        localreplica_csi::kubernetes::failover_controller::select_follower(
            &api.volume(),
            &nodes,
            &pv,
            now
        )
        .unwrap()
        .node_id,
        "c"
    );
    let unavailable = vec![node("a", false), node("b", true), node("c", false)];
    assert_eq!(
        localreplica_csi::kubernetes::failover_controller::select_follower(
            &api.volume(),
            &unavailable,
            &pv,
            now
        )
        .unwrap()
        .node_id,
        "b"
    );
    driver
        .reconcile_failover_volume(&api.volume(), &nodes, &pv)
        .await
        .unwrap();
    assert_eq!(api.volume().status.unwrap().failover.unwrap().to_node, "c");
    driver
        .reconcile_failover_volume(&api.volume(), &nodes, &pv)
        .await
        .unwrap();
    api.edit(
        CR,
        json!({"status":{"replica_statuses":{"c":{"phase":"Frozen"}}}}),
    );
    driver
        .reconcile_failover_volume(&api.volume(), &nodes, &pv)
        .await
        .unwrap();
    let v = api.volume();
    assert_eq!(v.spec.node_id, "c");
    assert_eq!(v.spec.replica_count(), 3);
    assert_eq!(v.spec.writer_epoch, 2);
    assert_eq!(
        v.spec
            .followers()
            .map(|p| p.node_id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert!(v.spec.followers().all(|p| p.primary_certificate_sha256
        == v.spec.replica.as_ref().unwrap().primary_certificate_sha256));
    assert!(!v.spec.recovery.as_ref().unwrap().operator_fenced);
    // A second failure may occur while the original failed node is still away.
    // A fresh new-epoch follower can take over without waiting for full rebuild.
    lease_api::renew(
        &kube::Api::namespaced(api.client(), NS),
        "vol-test",
        "c",
        2,
        30,
        Some(1),
        Some("volume-uid"),
    )
    .await
    .unwrap();
    api.edit(CR,json!({"status":{"phase":"Staged","observed_node":"c","replica_statuses":{"b":{"node_id":"b","phase":"Synced","writer_epoch":2,"checkpoint_seq":11,"checkpoint_created_at":now,"backend_volume_id":"backend","observed_at":0,"reason":""}}}}));
    let active = vec![node("a", false), node("b", true), node("c", true)];
    driver
        .reconcile_failover_volume(&api.volume(), &active, &pv)
        .await
        .unwrap();
    assert_eq!(
        api.volume().status.unwrap().failover.unwrap().phase,
        "Rebuilding"
    );
    let failed = vec![node("a", false), node("b", true), node("c", false)];
    api.edit(
        LEASE,
        json!({"spec":{"renewTime":"2000-01-01T00:00:00.000000Z"}}),
    );
    driver
        .reconcile_failover_volume(&api.volume(), &failed, &pv)
        .await
        .unwrap();
    assert_eq!(
        api.volume()
            .status
            .as_ref()
            .unwrap()
            .failover
            .as_ref()
            .unwrap()
            .to_node,
        "b"
    );
    // Before token revocation the current assigned writer is still authorized,
    // even though status now describes the following handoff attempt.
    let current = Driver {
        node: "c".into(),
        client: api.client(),
        volumes: kube::Api::namespaced(api.client(), NS),
        agent: None,
        controller: false,
    };
    current.validate_recovery(&api.volume()).await.unwrap();
    driver
        .reconcile_failover_volume(&api.volume(), &failed, &pv)
        .await
        .unwrap();
    assert!(current.validate_recovery(&api.volume()).await.is_err());
    api.edit(
        CR,
        json!({"status":{"replica_statuses":{"b":{"phase":"Frozen"}}}}),
    );
    driver
        .reconcile_failover_volume(&api.volume(), &failed, &pv)
        .await
        .unwrap();
    assert_eq!(api.volume().spec.writer_epoch, 3);
    assert_eq!(api.volume().spec.node_id, "b");
    assert_eq!(api.volume().spec.replica_count(), 3);
    let mut deleting = v.clone();
    deleting.status.as_mut().unwrap().replica_statuses.insert("a".into(),serde_json::from_value(json!({"node_id":"a","phase":"Deleted","checkpoint_seq":0,"checkpoint_created_at":0,"writer_epoch":2,"backend_volume_id":"backend","observed_at":0,"reason":""})).unwrap());
    assert!(!deleting.all_followers_deleted());
    let mut state = deleting.status.as_ref().unwrap().replica_statuses["a"].clone();
    state.node_id = "b".into();
    deleting
        .status
        .as_mut()
        .unwrap()
        .replica_statuses
        .insert("b".into(), state);
    assert!(deleting.all_followers_deleted());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_lease_renewal_retries_409_conflict_timeout_and_rejects_fenced_lease() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let shutdown = stop.clone();
    let lease_obj = Arc::new(Mutex::new(json!({
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {"name": "writer-vol-test", "namespace": NS, "resourceVersion": "1"},
        "spec": {"holderIdentity": "a:1", "leaseDurationSeconds": 10, "renewTime": "2026-01-01T00:00:00.000000Z"}
    })));
    let lease_store = lease_obj.clone();
    let inject_conflict = Arc::new(AtomicUsize::new(1));
    let conflict_counter = inject_conflict.clone();
    let inject_stall = Arc::new(AtomicUsize::new(0));
    let stall_counter = inject_stall.clone();
    let get_count = Arc::new(AtomicUsize::new(0));
    let gets = get_count.clone();

    let server = thread::spawn(move || {
        let _ = listener.set_nonblocking(true);
        while !shutdown.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(std::time::Duration::from_millis(5));
                continue;
            };
            let lease_store = lease_store.clone();
            let conflict_counter = conflict_counter.clone();
            let stall_counter = stall_counter.clone();
            let gets = gets.clone();
            thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
                }
                let words: Vec<_> = line.split_whitespace().collect();
                if words.len() < 2 {
                    return;
                }
                let method = words[0].to_owned();
                let mut size = 0;
                loop {
                    let mut h = String::new();
                    if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = h.split_once(':')
                        && k.eq_ignore_ascii_case("content-length")
                    {
                        size = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0; size];
                if size > 0 {
                    let _ = reader.read_exact(&mut body);
                }
                if method == "GET" {
                    gets.fetch_add(1, Ordering::SeqCst);
                    if stall_counter
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
                        .is_ok()
                    {
                        // Exceed the 2s per-call timeout for a 10s lease so retry path is exercised.
                        thread::sleep(std::time::Duration::from_secs(3));
                        return;
                    }
                    let obj = lease_store.lock().unwrap().clone();
                    let out = serde_json::to_vec(&obj).unwrap();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        out.len()
                    );
                    let _ = stream.write_all(&out);
                } else if method == "PATCH" {
                    let patch: Value = serde_json::from_slice(&body).unwrap();
                    let mut obj = lease_store.lock().unwrap();
                    if conflict_counter
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
                        .is_ok()
                    {
                        let next_rv = obj["metadata"]["resourceVersion"]
                            .as_str()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap()
                            + 1;
                        obj["metadata"]["resourceVersion"] = next_rv.to_string().into();
                    }
                    let (code, response) = if patch["metadata"]["resourceVersion"]
                        != obj["metadata"]["resourceVersion"]
                    {
                        (
                            409,
                            json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","message":"RV changed","code":409}),
                        )
                    } else {
                        let next_rv = obj["metadata"]["resourceVersion"]
                            .as_str()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap()
                            + 1;
                        merge(&mut obj, &patch);
                        obj["metadata"]["resourceVersion"] = next_rv.to_string().into();
                        (200, obj.clone())
                    };
                    let out = serde_json::to_vec(&response).unwrap();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        out.len()
                    );
                    let _ = stream.write_all(&out);
                }
            });
        }
    });

    let client = kube::Client::try_from(kube::Config::new(
        format!("http://{address}").parse().unwrap(),
    ))
    .unwrap();
    let leases = kube::Api::namespaced(client, NS);

    // 1. A 409 Conflict from a concurrent same-holder renewal retries cleanly and succeeds.
    let (updated, deadline) =
        lease_api::renew_with_deadline(&leases, "vol-test", "a", 1, 10, None, None)
            .await
            .unwrap();
    assert_eq!(updated.metadata.resource_version.as_deref(), Some("3"));
    assert!(deadline > localreplica_csi::kubernetes::writer_lease::boottime_ns());
    // 2 attempts => 2 GETs total (single GET per attempt, not duplicate get_opt+get).
    assert_eq!(get_count.load(Ordering::SeqCst), 2);

    // 2. A stalled request times out quickly (2s for a 10s lease) and the retry succeeds.
    inject_stall.store(1, Ordering::SeqCst);
    let (updated, _) = lease_api::renew_with_deadline(&leases, "vol-test", "a", 1, 10, None, None)
        .await
        .unwrap();
    assert_eq!(updated.metadata.resource_version.as_deref(), Some("4"));

    // 3. A fenced Lease fails closed immediately and is never overwritten.
    {
        let mut obj = lease_obj.lock().unwrap();
        obj["spec"]["holderIdentity"] = "fenced:1".into();
        obj["metadata"]["resourceVersion"] = "5".into();
    }
    let err = lease_api::renew_with_deadline(&leases, "vol-test", "a", 1, 10, None, None)
        .await
        .unwrap_err();
    assert!(lease_api::is_fenced_error(&err), "{err}");
    assert_eq!(
        lease_obj.lock().unwrap()["spec"]["holderIdentity"],
        "fenced:1"
    );

    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_lease_renewal_survives_stalled_reconcile_and_agent_lock() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let env = Environment::new();
    env.set("LOCALREPLICA_NAMESPACE", NS);
    let t = tempfile::tempdir().unwrap();
    let kubelet = t.path().join("kubelet");
    std::fs::create_dir(&kubelet).unwrap();
    let agent =
        localreplica_csi::agent::Agent::open(&t.path().join("agent"), "a", &kubelet).unwrap();
    let registry = agent.writer_leases();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let shutdown = stop.clone();
    let stall_list = Arc::new(AtomicBool::new(false));
    let stall_list_flag = stall_list.clone();
    let patch_count = Arc::new(AtomicUsize::new(0));
    let patches = patch_count.clone();
    let lease_obj = Arc::new(Mutex::new(json!({
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {"name": "writer-vol-test", "namespace": NS, "resourceVersion": "1"},
        "spec": {"holderIdentity": "a:1", "leaseDurationSeconds": 10, "renewTime": "2026-01-01T00:00:00.000000Z"}
    })));
    let lease_store = lease_obj.clone();
    let vol_item = json!({
        "apiVersion": "storage.localreplica.hann.in/v1alpha1",
        "kind": "LocalReplicaVolume",
        "metadata": {"name": "vol-test", "namespace": NS, "uid": "vol-uid", "resourceVersion": "1"},
        "spec": {
            "request_name": "pvc-bg",
            "size_bytes": 8388608,
            "node_id": "a",
            "writer_epoch": 1,
            "failover": {
                "mode": "Automatic",
                "lease_duration_seconds": 10,
                "max_clock_skew_seconds": 2,
                "max_checkpoint_age_seconds": 900,
                "node_not_ready_timeout_seconds": 60
            }
        }
    });

    let server = thread::spawn(move || {
        let _ = listener.set_nonblocking(true);
        while !shutdown.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(std::time::Duration::from_millis(5));
                continue;
            };
            let stall_list_flag = stall_list_flag.clone();
            let patches = patches.clone();
            let lease_store = lease_store.clone();
            let vol_item = vol_item.clone();
            let shutdown_conn = shutdown.clone();
            thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
                }
                let words: Vec<_> = line.split_whitespace().collect();
                if words.len() < 2 {
                    return;
                }
                let method = words[0].to_owned();
                let path = words[1].split('?').next().unwrap().to_owned();
                let mut size = 0;
                loop {
                    let mut h = String::new();
                    if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = h.split_once(':')
                        && k.eq_ignore_ascii_case("content-length")
                    {
                        size = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0; size];
                if size > 0 {
                    let _ = reader.read_exact(&mut body);
                }
                let (code, response) = if method == "GET" && path.ends_with("/localreplicavolumes")
                {
                    if stall_list_flag.load(Ordering::SeqCst) {
                        for _ in 0..80 {
                            if shutdown_conn.load(Ordering::SeqCst) {
                                return;
                            }
                            thread::sleep(std::time::Duration::from_millis(100));
                        }
                    }
                    (
                        200,
                        json!({"apiVersion":"storage.localreplica.hann.in/v1alpha1","kind":"LocalReplicaVolumeList","metadata":{"resourceVersion":"1"},"items":[vol_item]}),
                    )
                } else if method == "GET" && path == LEASE {
                    (200, lease_store.lock().unwrap().clone())
                } else if method == "PATCH" && path == LEASE {
                    let patch: Value = serde_json::from_slice(&body).unwrap();
                    let mut obj = lease_store.lock().unwrap();
                    if patch["metadata"]["resourceVersion"] != obj["metadata"]["resourceVersion"] {
                        (
                            409,
                            json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","message":"RV changed","code":409}),
                        )
                    } else {
                        let next_rv = obj["metadata"]["resourceVersion"]
                            .as_str()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap()
                            + 1;
                        merge(&mut obj, &patch);
                        obj["metadata"]["resourceVersion"] = next_rv.to_string().into();
                        patches.fetch_add(1, Ordering::SeqCst);
                        (200, obj.clone())
                    }
                } else if method == "PATCH" && path.ends_with("/status") {
                    (200, vol_item)
                } else {
                    (
                        404,
                        json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","message":"not found","code":404}),
                    )
                };
                let out = serde_json::to_vec(&response).unwrap();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    out.len()
                );
                let _ = stream.write_all(&out);
            });
        }
    });

    let client = kube::Client::try_from(kube::Config::new(
        format!("http://{address}").parse().unwrap(),
    ))
    .unwrap();
    let driver = Driver::node(client, agent);
    let agent_lock = driver.agent.clone().unwrap();
    let reconcile_task = tokio::spawn(driver.reconcile());

    // Wait for initial registration + first lease renewal.
    for _ in 0..100 {
        if patch_count.load(Ordering::SeqCst) >= 1 && registry.get("vol-test").is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(patch_count.load(Ordering::SeqCst) >= 1);
    let local_lease = registry.get("vol-test").unwrap();
    assert!(local_lease.valid());

    // Now stall volume listing AND hold the Agent mutex on a separate thread:
    // background lease renewal must continue without waiting for either.
    stall_list.store(true, Ordering::SeqCst);
    let before = patch_count.load(Ordering::SeqCst);
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let blocker = thread::spawn(move || {
        let _guard = agent_lock.lock().unwrap();
        let _ = locked_tx.send(());
        let _ = release_rx.recv();
    });
    locked_rx.recv().unwrap();
    for _ in 0..80 {
        if patch_count.load(Ordering::SeqCst) > before {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        patch_count.load(Ordering::SeqCst) > before,
        "lease renewal stalled behind volume list or Agent mutex"
    );
    assert!(local_lease.valid());

    // Fencing the Lease on the API server must immediately expire the local WriterLease.
    {
        let mut obj = lease_obj.lock().unwrap();
        obj["spec"]["holderIdentity"] = "fenced:1".into();
        obj["metadata"]["resourceVersion"] = "999".into();
    }
    for _ in 0..80 {
        if !local_lease.valid() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        !local_lease.valid(),
        "fenced Lease must immediately expire local WriterLease"
    );
    let _ = release_tx.send(());
    blocker.join().unwrap();

    reconcile_task.abort();
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
}
