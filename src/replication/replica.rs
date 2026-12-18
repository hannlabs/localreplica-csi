//! Shared mTLS replica endpoint. Authority comes from immutable Kubernetes volume
//! policy, not the peer-supplied path. Network waits never take the Agent mutex.
use crate::{Result, State, error, transport};
use rustls::{
    ClientConfig, ClientConnection, ServerConfig, ServerConnection, StreamOwned,
    pki_types::ServerName, server::WebPkiClientVerifier,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
#[derive(Clone)]
pub struct TlsFiles {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: PathBuf,
}
impl TlsFiles {
    pub fn for_node(directory: &Path, node: &str) -> Result<Self> {
        if node.is_empty()
            || node.len() > 200
            || !node
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
        {
            return Err(error("invalid TLS node identity"));
        }
        Ok(Self {
            cert: directory.join(format!("{node}.pem")),
            key: directory.join(format!("{node}.key")),
            ca: directory.join("ca.pem"),
        })
    }
    pub fn fingerprint(&self) -> Result<String> {
        let bytes = fs::read(&self.cert)?;
        let cert = rustls_pemfile::certs(&mut bytes.as_slice())
            .next()
            .transpose()?
            .ok_or_else(|| error("missing node certificate"))?;
        Ok(format!("{:x}", Sha256::digest(cert.as_ref())))
    }
}
struct Authority {
    root: PathBuf,
    fingerprint: String,
    enabled: AtomicBool,
    gate: Mutex<()>,
}
#[derive(Clone, Default)]
pub struct Receiver {
    allowed: Arc<Mutex<HashMap<String, Arc<Authority>>>>,
}
#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
    volume_id: String,
    backend_volume_id: String,
}
impl Receiver {
    pub fn authorize(&self, id: &str, root: &Path, primary_fingerprint: &str) -> Result<()> {
        if !crate::cluster::valid_id(id)
            || primary_fingerprint.len() != 64
            || !primary_fingerprint.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(error("invalid replica authority"));
        }
        let mut map = self
            .allowed
            .lock()
            .map_err(|_| error("replica authority poisoned"))?;
        if let Some(old) = map.get(id) {
            if old.root != root || old.fingerprint != primary_fingerprint {
                return Err(error("replica authority changed"));
            }
            return Ok(());
        }
        map.insert(
            id.into(),
            Arc::new(Authority {
                root: root.into(),
                fingerprint: primary_fingerprint.into(),
                enabled: AtomicBool::new(true),
                gate: Mutex::new(()),
            }),
        );
        Ok(())
    }
    pub fn authorize_generation(&self, id: &str, root: &Path, fingerprint: &str) -> Result<()> {
        let changed = self
            .allowed
            .lock()
            .map_err(|_| error("replica authority poisoned"))?
            .get(id)
            .is_some_and(|a| a.root != root || a.fingerprint != fingerprint);
        if changed {
            self.freeze(id)?;
        }
        self.authorize(id, root, fingerprint)
    }
    pub fn freeze(&self, id: &str) -> Result<()> {
        let authority = self
            .allowed
            .lock()
            .map_err(|_| error("replica authority poisoned"))?
            .remove(id);
        if let Some(a) = authority {
            a.enabled.store(false, Ordering::Release);
            let _gate = a.gate.lock().map_err(|_| error("replica gate poisoned"))?;
        }
        Ok(())
    }
    /// Revoke first, then wait only for this volume's in-flight receive before deleting.
    pub fn delete(&self, id: &str, root: &Path) -> Result<()> {
        let authority = self
            .allowed
            .lock()
            .map_err(|_| error("replica authority poisoned"))?
            .remove(id);
        if let Some(a) = authority {
            a.enabled.store(false, Ordering::Release);
            let _gate = a.gate.lock().map_err(|_| error("replica gate poisoned"))?;
            Self::remove_root(root)?;
        } else {
            Self::remove_root(root)?;
        }
        Ok(())
    }
    fn remove_root(root: &Path) -> Result<()> {
        if root.exists() {
            let _volume = crate::Volume::open(root)?;
            fs::remove_dir_all(root)?;
            if let Some(parent) = root.parent() {
                fs::File::open(parent)?.sync_all()?;
            }
        }
        Ok(())
    }
    pub fn accept_once(&self, listener: &TcpListener, tls: &TlsFiles) -> Result<State> {
        let (cert, key, roots) = transport::credentials(&tls.cert, &tls.key, &tls.ca)?;
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
        let config = ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(cert, key)?;
        let (mut tcp, _) = listener.accept()?;
        transport::timeout(&tcp)?;
        let mut connection = ServerConnection::new(Arc::new(config))?;
        while connection.is_handshaking() {
            connection.complete_io(&mut tcp)?;
        }
        let peer = connection
            .peer_certificates()
            .and_then(|c| c.first())
            .ok_or_else(|| error("missing authenticated peer"))?;
        let fingerprint = format!("{:x}", Sha256::digest(peer.as_ref()));
        let mut stream = StreamOwned::new(connection, tcp);
        let request: Request = transport::get(&mut stream)?;
        if !crate::cluster::valid_id(&request.volume_id) {
            return Err(error("invalid replica volume identity"));
        }
        let authority = self
            .allowed
            .lock()
            .map_err(|_| error("replica authority poisoned"))?
            .get(&request.volume_id)
            .cloned()
            .ok_or_else(|| error("volume is not assigned to this receiver"))?;
        let _gate = authority
            .gate
            .lock()
            .map_err(|_| error("replica gate poisoned"))?;
        if !authority.enabled.load(Ordering::Acquire) || authority.fingerprint != fingerprint {
            return Err(error("peer does not own this replica"));
        }
        transport::receive(&authority.root, &request.backend_volume_id, &mut stream)
    }
}
pub fn push(
    root: &Path,
    id: &str,
    address: &str,
    server_name: &str,
    tls: &TlsFiles,
) -> Result<State> {
    if !crate::cluster::valid_id(id) {
        return Err(error("invalid replica volume identity"));
    }
    let checkpoint: State =
        serde_json::from_slice(&fs::read(root.join("pins/internal-rolling.json"))?)?;
    let (cert, key, roots) = transport::credentials(&tls.cert, &tls.key, &tls.ca)?;
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(cert, key)?;
    use std::net::ToSocketAddrs;
    let address = address
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| error("replica address missing"))?;
    let tcp = TcpStream::connect_timeout(&address, std::time::Duration::from_secs(5))?;
    transport::timeout(&tcp)?;
    let connection = ClientConnection::new(
        Arc::new(config),
        ServerName::try_from(server_name.to_owned())?,
    )?;
    let mut stream = StreamOwned::new(connection, tcp);
    transport::put(
        &mut stream,
        &Request {
            volume_id: id.into(),
            backend_volume_id: checkpoint.volume_id,
        },
    )?;
    transport::send(root, &mut stream)
}

/// Run on a dedicated task thread. The source's persistent pin is the durable
/// transfer intent; every retry coalesces to it until the receiver commits.
pub fn replicate(
    root: &Path,
    id: &str,
    policy: &crate::cluster::ReplicaPolicy,
    tls: &TlsFiles,
) -> Result<State> {
    replicate_many(root, id, std::slice::from_ref(policy), tls)
}

/// Send one immutable checkpoint to all assigned followers. A failed follower
/// never prevents healthy peers from receiving. Release the pin after every
/// worker has exited and at least one durable exact acknowledgement arrived.
/// An offline follower can receive the next complete manifest after reconnect.
pub fn replicate_many(
    root: &Path,
    id: &str,
    policies: &[crate::cluster::ReplicaPolicy],
    tls: &TlsFiles,
) -> Result<State> {
    if policies.is_empty() {
        return Err(error("no replication targets"));
    }
    let online = root.join("control.sock").exists();
    let owner = if online {
        crate::control::rolling_begin(root)?;
        None
    } else {
        let volume = crate::Volume::open(root)?;
        tokio::runtime::Builder::new_current_thread()
            .build()?
            .block_on(volume.rolling_begin(32))?;
        Some(volume)
    };
    let pending = std::sync::Mutex::new(policies.iter().collect::<Vec<_>>());
    let results = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..policies.len().min(4) {
            let pending = &pending;
            let results = &results;
            scope.spawn(move || {
                loop {
                    let Some(policy) = pending.lock().unwrap().pop() else {
                        break;
                    };
                    let result = push(root, id, &policy.address, &policy.server_name, tls)
                        .map_err(|e| e.to_string());
                    results
                        .lock()
                        .unwrap()
                        .push((policy.node_id.clone(), result));
                }
            });
        }
    });
    let mut ack = None;
    for (node, result) in results.into_inner().unwrap() {
        match result {
            Ok(state) => {
                if let Some(previous) = ack.as_ref()
                    && serde_json::to_vec(previous)? != serde_json::to_vec(&state)?
                {
                    return Err(error("followers acknowledged different checkpoints"));
                }
                ack = Some(state);
            }
            Err(e) => eprintln!("replication target {node}: {e}"),
        }
    }
    let ack = ack.ok_or_else(|| error("no follower acknowledged the checkpoint"))?;
    if let Some(owner) = owner {
        owner.rolling_ack(&ack)?;
    } else {
        crate::control::rolling_ack(root, &ack)?;
    }
    Ok(ack)
}
