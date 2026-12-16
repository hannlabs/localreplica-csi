//! Fail-open Pod Mutating Admission Webhook for LocalReplica primary placement.
//!
//! Automatic failover volumes carry multi-node PV topology so the same PV can
//! move to a promoted follower after node failure. While the current primary
//! node is Ready and schedulable, this webhook injects a primary-node
//! `nodeAffinity` requirement onto newly created Pods referencing a bound
//! LocalReplica PVC, preventing `default-scheduler` from placing replacement
//! Pods onto a standby node (`wrong node`) simply because it has more free
//! resources.
//!
//! Safety properties:
//! - Always fail-open (`allowed: true`): never rejects Pod creation.
//! - Excludes system namespaces (`kube-system`, `kube-public`, `kube-node-lease`,
//!   `localreplica-system`, `localreplica`) both in `MutatingWebhookConfiguration`
//!   and in-process.
//! - Compatible with existing immutable dual-node PVs and newly created
//!   `WaitForFirstConsumer` PVCs (unbound PVCs pass through untouched).
//! - Marks injected Pods with `localreplica.hann.in/pinned-primary-node` so
//!   `failover_controller::pod_allows_node` strips only the instance-level pin
//!   and real failover to a follower is never blocked.
use super::{
    driver::Driver,
    failover_controller::{self, PINNED_PRIMARY_ANNOTATION},
    topology,
};
use crate::{
    Result,
    cluster::{DRIVER, NAMESPACE, TOPOLOGY},
    error,
};
use k8s_openapi::api::core::v1::{Node, PersistentVolume, PersistentVolumeClaim, Pod};
use kube::Api;
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::net::TcpListener;

const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const ADMISSION_TIMEOUT: Duration = Duration::from_millis(2200);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_REQUESTS: usize = 64;

#[derive(Clone, Debug)]
pub struct WebhookTls {
    pub cert: PathBuf,
    pub key: PathBuf,
}

impl WebhookTls {
    fn from_dir(dir: &Path) -> Option<Self> {
        for (cert_name, key_name) in [("tls.crt", "tls.key"), ("webhook.pem", "webhook.key")] {
            let cert = dir.join(cert_name);
            let key = dir.join(key_name);
            if cert.is_file() && key.is_file() {
                return Some(Self { cert, key });
            }
        }
        None
    }

    fn load_config(&self) -> Result<Arc<ServerConfig>> {
        let certs = rustls_pemfile::certs(&mut BufReader::new(File::open(&self.cert)?))
            .collect::<std::io::Result<Vec<_>>>()?;
        if certs.is_empty() {
            return Err(error("webhook TLS certificate is empty"));
        }
        let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(&self.key)?))?
            .ok_or_else(|| error("webhook TLS private key is missing"))?;
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)?;
        Ok(Arc::new(config))
    }
}

struct CachedTls {
    cert_mtime: Option<SystemTime>,
    key_mtime: Option<SystemTime>,
    config: Arc<ServerConfig>,
}

/// Automatically reloads TLS certificates when cert-manager or Secret projection
/// rotates files on disk, without restarting the controller.
#[derive(Clone)]
struct TlsReloader {
    files: WebhookTls,
    cached: Arc<Mutex<CachedTls>>,
}

impl TlsReloader {
    fn new(files: WebhookTls) -> Result<Self> {
        let cert_mtime = fs::metadata(&files.cert)
            .ok()
            .and_then(|m| m.modified().ok());
        let key_mtime = fs::metadata(&files.key)
            .ok()
            .and_then(|m| m.modified().ok());
        let config = files.load_config()?;
        Ok(Self {
            files,
            cached: Arc::new(Mutex::new(CachedTls {
                cert_mtime,
                key_mtime,
                config,
            })),
        })
    }

    fn current(&self) -> Arc<ServerConfig> {
        let cert_mtime = fs::metadata(&self.files.cert)
            .ok()
            .and_then(|m| m.modified().ok());
        let key_mtime = fs::metadata(&self.files.key)
            .ok()
            .and_then(|m| m.modified().ok());
        let mut guard = match self.cached.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if guard.cert_mtime != cert_mtime || guard.key_mtime != key_mtime {
            match self.files.load_config() {
                Ok(config) => {
                    guard.cert_mtime = cert_mtime;
                    guard.key_mtime = key_mtime;
                    guard.config = config;
                }
                Err(e) => {
                    eprintln!("webhook TLS reload skipped; keeping previous cert: {e}");
                }
            }
        }
        guard.config.clone()
    }
}

pub fn resolve_tls_from_env() -> Result<Option<(String, WebhookTls)>> {
    let Ok(listen) = std::env::var("LOCALREPLICA_WEBHOOK_LISTEN") else {
        return Ok(None);
    };
    let listen = listen.trim().to_owned();
    if listen.is_empty() {
        return Ok(None);
    }
    let cert_env = std::env::var_os("LOCALREPLICA_WEBHOOK_CERT");
    let key_env = std::env::var_os("LOCALREPLICA_WEBHOOK_KEY");
    let tls = match (cert_env, key_env) {
        (Some(cert), Some(key)) => WebhookTls {
            cert: PathBuf::from(cert),
            key: PathBuf::from(key),
        },
        (Some(_), None) | (None, Some(_)) => {
            return Err(error(
                "LOCALREPLICA_WEBHOOK_CERT and LOCALREPLICA_WEBHOOK_KEY must both be set",
            ));
        }
        (None, None) => {
            if let Some(dir) = std::env::var_os("LOCALREPLICA_WEBHOOK_TLS_DIR") {
                WebhookTls::from_dir(Path::new(&dir)).ok_or_else(|| {
                    error("LOCALREPLICA_WEBHOOK_TLS_DIR missing tls.crt/tls.key or webhook.pem/webhook.key")
                })?
            } else if let Some(dir) = std::env::var_os("LOCALREPLICA_TLS_DIR") {
                WebhookTls::from_dir(Path::new(&dir)).ok_or_else(|| {
                    error("LOCALREPLICA_TLS_DIR missing webhook TLS pair (tls.crt/tls.key or webhook.pem/webhook.key)")
                })?
            } else {
                return Err(error(
                    "LOCALREPLICA_WEBHOOK_LISTEN requires LOCALREPLICA_WEBHOOK_TLS_DIR, LOCALREPLICA_WEBHOOK_CERT/KEY, or LOCALREPLICA_TLS_DIR",
                ));
            }
        }
    };
    Ok(Some((listen, tls)))
}

pub async fn spawn_from_env(
    driver: Driver,
) -> Result<Option<tokio::task::JoinHandle<std::io::Result<()>>>> {
    let Some((listen, tls)) = resolve_tls_from_env()? else {
        return Ok(None);
    };
    let reloader = TlsReloader::new(tls)?;
    let listener = TcpListener::bind(&listen).await?;
    Ok(Some(tokio::spawn(serve_reloader(
        listener, driver, reloader,
    ))))
}

pub async fn serve_tls(
    listener: TcpListener,
    driver: Driver,
    tls: WebhookTls,
) -> std::io::Result<()> {
    let reloader = TlsReloader::new(tls).map_err(|e| std::io::Error::other(e.to_string()))?;
    serve_reloader(listener, driver, reloader).await
}

async fn serve_reloader(
    listener: TcpListener,
    driver: Driver,
    reloader: TlsReloader,
) -> std::io::Result<()> {
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_REQUESTS));
    loop {
        let (stream, _) = listener.accept().await?;
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let driver = driver.clone();
        let config = reloader.current();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(
                CONNECTION_TIMEOUT,
                handle_connection(stream, driver, config),
            )
            .await;
        });
    }
}

struct HttpRequest {
    method: String,
    path: String,
    body: Vec<u8>,
}

fn read_http_request<R: Read>(reader: &mut BufReader<R>) -> std::io::Result<Option<HttpRequest>> {
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(None);
    }
    let parts: Vec<_> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "malformed HTTP request line",
        ));
    }
    let method = parts[0].to_owned();
    let path = parts[1].split('?').next().unwrap_or(parts[1]).to_owned();
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated HTTP headers",
            ));
        }
        if header == "\r\n" || header == "\n" {
            break;
        }
        if let Some((k, v)) = header.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_length = Some(v.trim().parse::<usize>().map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid Content-Length")
                })?);
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            }
        }
    }
    let body = if chunked {
        let mut out = Vec::new();
        loop {
            let mut size_line = String::new();
            if reader.read_line(&mut size_line)? == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated chunked body",
                ));
            }
            let size_str = size_line.split(';').next().unwrap_or("").trim();
            let chunk_len = usize::from_str_radix(size_str, 16).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid chunk length")
            })?;
            if chunk_len == 0 {
                // Consume trailing CRLF after 0-chunk.
                let mut trailer = String::new();
                let _ = reader.read_line(&mut trailer);
                break;
            }
            if out.len().saturating_add(chunk_len) > MAX_BODY_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "request body exceeds limit",
                ));
            }
            let start = out.len();
            out.resize(start + chunk_len, 0);
            reader.read_exact(&mut out[start..])?;
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf)?;
        }
        out
    } else if let Some(len) = content_length {
        if len > MAX_BODY_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "request body exceeds limit",
            ));
        }
        let mut out = vec![0u8; len];
        reader.read_exact(&mut out)?;
        out
    } else {
        Vec::new()
    };
    Ok(Some(HttpRequest { method, path, body }))
}

fn write_http_response<W: Write>(
    stream: &mut W,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    driver: Driver,
    config: Arc<ServerConfig>,
) -> std::io::Result<()> {
    let std_stream: TcpStream = stream.into_std()?;
    std_stream.set_nonblocking(false)?;
    std_stream.set_read_timeout(Some(CONNECTION_TIMEOUT))?;
    std_stream.set_write_timeout(Some(CONNECTION_TIMEOUT))?;
    let (mut tls_stream, req) = tokio::task::spawn_blocking(move || {
        let conn = ServerConnection::new(config).map_err(std::io::Error::other)?;
        let tls = StreamOwned::new(conn, std_stream);
        let mut reader = BufReader::new(tls);
        let req = read_http_request(&mut reader)?;
        Ok::<_, std::io::Error>((reader.into_inner(), req))
    })
    .await
    .map_err(std::io::Error::other)??;

    let Some(req) = req else {
        return Ok(());
    };
    let (status, content_type, body) = match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/healthz") => ("200 OK", "text/plain", b"ok\n".to_vec()),
        ("POST", "/mutate-pods") => {
            let response = match serde_json::from_slice::<Value>(&req.body) {
                Ok(review) => handle_admission_review(&driver, review).await,
                Err(e) => {
                    eprintln!("webhook invalid AdmissionReview JSON: {e}");
                    allow_noop("")
                }
            };
            (
                "200 OK",
                "application/json",
                serde_json::to_vec(&response).unwrap_or_else(|_| b"{}".to_vec()),
            )
        }
        (_, "/mutate-pods" | "/healthz") => (
            "405 Method Not Allowed",
            "text/plain",
            b"method not allowed\n".to_vec(),
        ),
        _ => ("404 Not Found", "text/plain", b"not found\n".to_vec()),
    };

    tokio::task::spawn_blocking(move || {
        write_http_response(&mut tls_stream, status, content_type, &body)
    })
    .await
    .map_err(std::io::Error::other)?
}

fn allow_noop(uid: &str) -> Value {
    json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": {
            "uid": uid,
            "allowed": true,
        }
    })
}

pub fn is_excluded_namespace(ns: &str) -> bool {
    if matches!(
        ns,
        "" | "kube-system"
            | "kube-public"
            | "kube-node-lease"
            | "localreplica-system"
            | "localreplica"
    ) {
        return true;
    }
    let configured = std::env::var("LOCALREPLICA_NAMESPACE").unwrap_or_else(|_| NAMESPACE.into());
    ns == configured
}

/// Evaluate a Kubernetes `admission.k8s.io/v1` `AdmissionReview` for Pod CREATE.
/// Always fails open (`allowed: true`) on any missing resource, conflict, or timeout.
pub async fn handle_admission_review(driver: &Driver, review: Value) -> Value {
    let Some(request) = review.get("request") else {
        return allow_noop("");
    };
    let uid = request
        .get("uid")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if request.get("operation").and_then(Value::as_str) != Some("CREATE") {
        return allow_noop(uid);
    }
    let Some(object) = request.get("object") else {
        return allow_noop(uid);
    };
    let Ok(pod) = serde_json::from_value::<Pod>(object.clone()) else {
        return allow_noop(uid);
    };
    let namespace = request
        .get("namespace")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or(pod.metadata.namespace.as_deref())
        .unwrap_or_default();
    if is_excluded_namespace(namespace) {
        return allow_noop(uid);
    }
    if pod
        .spec
        .as_ref()
        .and_then(|s| s.node_name.as_deref())
        .is_some_and(|n| !n.is_empty())
    {
        return allow_noop(uid);
    }
    let claims: Vec<String> = pod
        .spec
        .as_ref()
        .and_then(|s| s.volumes.as_ref())
        .into_iter()
        .flatten()
        .filter_map(|v| v.persistent_volume_claim.as_ref())
        .map(|c| c.claim_name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if claims.is_empty() {
        return allow_noop(uid);
    }

    let decision = tokio::time::timeout(
        ADMISSION_TIMEOUT,
        resolve_primary_for_pod(driver, namespace, &pod, &claims),
    )
    .await;
    let target_node = match decision {
        Ok(Ok(Some(node))) => node,
        Ok(Ok(None)) => return allow_noop(uid),
        Ok(Err(e)) => {
            eprintln!("webhook placement lookup failed (fail-open): {e}");
            return allow_noop(uid);
        }
        Err(_) => {
            eprintln!("webhook placement lookup timed out (fail-open)");
            return allow_noop(uid);
        }
    };

    let Some(patch_ops) = build_primary_pin_patch(&pod, &target_node) else {
        return allow_noop(uid);
    };
    let Ok(patch_bytes) = serde_json::to_vec(&patch_ops) else {
        return allow_noop(uid);
    };
    json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": {
            "uid": uid,
            "allowed": true,
            "patchType": "JSONPatch",
            "patch": base64_encode(&patch_bytes),
        }
    })
}

async fn resolve_primary_for_pod(
    driver: &Driver,
    namespace: &str,
    pod: &Pod,
    claims: &[String],
) -> std::result::Result<Option<String>, String> {
    let pvcs = Api::<PersistentVolumeClaim>::namespaced(driver.client.clone(), namespace);
    let pvs = Api::<PersistentVolume>::all(driver.client.clone());
    let mut target_node: Option<String> = None;
    let mut matched_pvs = Vec::new();
    for claim_name in claims {
        let Some(pvc) = pvcs.get_opt(claim_name).await.map_err(|e| e.to_string())? else {
            continue;
        };
        let Some(pv_name) = pvc
            .spec
            .as_ref()
            .and_then(|s| s.volume_name.as_deref())
            .filter(|n| !n.is_empty())
        else {
            // Unbound WaitForFirstConsumer PVC: let default-scheduler pick the initial node.
            continue;
        };
        let Some(pv) = pvs.get_opt(pv_name).await.map_err(|e| e.to_string())? else {
            continue;
        };
        let Some(csi) = pv
            .spec
            .as_ref()
            .and_then(|s| s.csi.as_ref())
            .filter(|c| c.driver == DRIVER)
        else {
            continue;
        };
        let Some(volume) = driver
            .volumes
            .get_opt(&csi.volume_handle)
            .await
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        if volume.spec.delete_requested
            || volume.metadata.deletion_timestamp.is_some()
            || volume.spec.retired_by.is_some()
            || volume.spec.node_id.is_empty()
        {
            continue;
        }
        if let Some(existing) = target_node.as_deref() {
            if existing != volume.spec.node_id {
                // Multi-volume Pod spans different primary nodes; do not inject conflicting affinity.
                return Ok(None);
            }
        } else {
            target_node = Some(volume.spec.node_id.clone());
        }
        matched_pvs.push(pv);
    }
    let Some(target) = target_node else {
        return Ok(None);
    };
    let nodes = Api::<Node>::all(driver.client.clone());
    let Some(node) = nodes.get_opt(&target).await.map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    if !failover_controller::node_schedulable_and_ready(&node) {
        return Ok(None);
    }
    if node
        .metadata
        .labels
        .as_ref()
        .and_then(|l| l.get(TOPOLOGY))
        .map(String::as_str)
        != Some(target.as_str())
    {
        return Ok(None);
    }
    if !matched_pvs.iter().all(|pv| topology::admits(pv, &node)) {
        return Ok(None);
    }
    if !failover_controller::pod_allows_node(pod, &node) {
        return Ok(None);
    }
    Ok(Some(target))
}

fn json_pointer_escape(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

/// Build an RFC 6902 JSON Patch pinning `pod` to `target_node` via
/// `spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution`
/// while preserving any user-defined affinity terms and recording
/// `localreplica.hann.in/pinned-primary-node`.
///
/// Returns `None` if every existing `nodeSelectorTerm` already restricts
/// `localreplica.csi.hann.in/node In [target_node]` (meaning the workload
/// template itself already pinned to this exact node).
pub fn build_primary_pin_patch(pod: &Pod, target_node: &str) -> Option<Vec<Value>> {
    let expr = json!({
        "key": TOPOLOGY,
        "operator": "In",
        "values": [target_node],
    });
    let mut ops = Vec::new();
    let spec = pod.spec.as_ref()?;
    match spec.affinity.as_ref() {
        None => {
            ops.push(json!({
                "op": "add",
                "path": "/spec/affinity",
                "value": {
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [{
                                "matchExpressions": [expr],
                            }],
                        }
                    }
                }
            }));
        }
        Some(aff) => match aff.node_affinity.as_ref() {
            None => {
                ops.push(json!({
                    "op": "add",
                    "path": "/spec/affinity/nodeAffinity",
                    "value": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [{
                                "matchExpressions": [expr],
                            }],
                        }
                    }
                }));
            }
            Some(na) => match na
                .required_during_scheduling_ignored_during_execution
                .as_ref()
            {
                None => {
                    ops.push(json!({
                        "op": "add",
                        "path": "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution",
                        "value": {
                            "nodeSelectorTerms": [{
                                "matchExpressions": [expr],
                            }],
                        }
                    }));
                }
                Some(req) if req.node_selector_terms.is_empty() => {
                    ops.push(json!({
                        "op": "replace",
                        "path": "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms",
                        "value": [{
                            "matchExpressions": [expr],
                        }],
                    }));
                }
                Some(req) => {
                    let mut mutated_any = false;
                    for (idx, term) in req.node_selector_terms.iter().enumerate() {
                        let already_pinned = term.match_expressions.as_ref().is_some_and(|es| {
                            es.iter().any(|e| {
                                e.key == TOPOLOGY
                                    && e.operator == "In"
                                    && e.values.as_deref() == Some(&[target_node.to_owned()])
                            })
                        });
                        if already_pinned {
                            continue;
                        }
                        mutated_any = true;
                        if term.match_expressions.is_none() {
                            ops.push(json!({
                                "op": "add",
                                "path": format!(
                                    "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/{idx}/matchExpressions"
                                ),
                                "value": [expr],
                            }));
                        } else {
                            ops.push(json!({
                                "op": "add",
                                "path": format!(
                                    "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/{idx}/matchExpressions/-"
                                ),
                                "value": expr,
                            }));
                        }
                    }
                    if !mutated_any {
                        return None;
                    }
                }
            },
        },
    }

    if pod.metadata.annotations.is_none() {
        ops.push(json!({
            "op": "add",
            "path": "/metadata/annotations",
            "value": {
                PINNED_PRIMARY_ANNOTATION: target_node,
            }
        }));
    } else {
        ops.push(json!({
            "op": "add",
            "path": format!(
                "/metadata/annotations/{}",
                json_pointer_escape(PINNED_PRIMARY_ANNOTATION)
            ),
            "value": target_node,
        }));
    }
    Some(ops)
}

pub(crate) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_matches_rfc4648_vectors() {
        for (raw, expected) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_encode(raw.as_bytes()), expected);
        }
    }

    #[test]
    fn excluded_namespaces_include_system_and_localreplica() {
        assert!(is_excluded_namespace("kube-system"));
        assert!(is_excluded_namespace("kube-public"));
        assert!(is_excluded_namespace("kube-node-lease"));
        assert!(is_excluded_namespace("localreplica-system"));
        assert!(is_excluded_namespace("localreplica"));
        assert!(!is_excluded_namespace("openclaw"));
        assert!(!is_excluded_namespace("default"));
    }

    #[test]
    fn patch_preserves_existing_affinity_and_skips_already_user_pinned() {
        // 1. Bare Pod with no affinity and no annotations.
        let bare: Pod = serde_json::from_value(json!({
            "metadata": {"name": "app-0"},
            "spec": {"containers": []}
        }))
        .unwrap();
        let ops = build_primary_pin_patch(&bare, "nifty.hann.in").unwrap();
        assert_eq!(ops.len(), 2);
        assert_eq!(ops[0]["path"], "/spec/affinity");
        assert_eq!(ops[1]["path"], "/metadata/annotations");
        assert_eq!(
            ops[1]["value"][PINNED_PRIMARY_ANNOTATION],
            json!("nifty.hann.in")
        );

        // 2. Pod with existing podAntiAffinity and nodeAffinity terms.
        let with_aff: Pod = serde_json::from_value(json!({
            "metadata": {"name": "app-1", "annotations": {"existing": "yes"}},
            "spec": {
                "containers": [],
                "affinity": {
                    "podAntiAffinity": {},
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [
                                {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["east"]}]},
                                {"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["nifty.hann.in"]}]}
                            ]
                        }
                    }
                }
            }
        }))
        .unwrap();
        let ops = build_primary_pin_patch(&with_aff, "nifty.hann.in").unwrap();
        assert_eq!(ops.len(), 3);
        assert!(
            ops[0]["path"]
                .as_str()
                .unwrap()
                .ends_with("/0/matchExpressions/-")
        );
        assert!(
            ops[1]["path"]
                .as_str()
                .unwrap()
                .ends_with("/1/matchExpressions")
        );
        assert_eq!(
            ops[2]["path"],
            "/metadata/annotations/localreplica.hann.in~1pinned-primary-node"
        );

        // 3. Pod already explicitly pinned by user to TOPOLOGY In [nifty.hann.in].
        let user_pinned: Pod = serde_json::from_value(json!({
            "metadata": {"name": "app-2"},
            "spec": {
                "containers": [],
                "affinity": {
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [
                                {"matchExpressions": [{"key": TOPOLOGY, "operator": "In", "values": ["nifty.hann.in"]}]}
                            ]
                        }
                    }
                }
            }
        }))
        .unwrap();
        assert!(build_primary_pin_patch(&user_pinned, "nifty.hann.in").is_none());
    }
}
