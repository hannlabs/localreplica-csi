//! One-volume, mutually authenticated checkpoint transport. No network operation holds
//! the primary volume lock; its persistent transfer pin protects sealed files.
use crate::{Result, State, Volume, error, hash, valid_name};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    pki_types::ServerName, server::WebPkiClientVerifier,
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    sync::Arc,
    time::Duration,
};
const CHUNK: usize = 65536;
pub(crate) fn put<T: serde::Serialize>(s: &mut (impl Write + ?Sized), v: &T) -> Result<()> {
    let b = serde_json::to_vec(v)?;
    if b.len() > CHUNK {
        return Err(error("frame too large"));
    }
    s.write_all(&(b.len() as u32).to_be_bytes())?;
    s.write_all(&b)?;
    s.flush()?;
    Ok(())
}
pub(crate) fn get<T: serde::de::DeserializeOwned>(s: &mut (impl Read + ?Sized)) -> Result<T> {
    let mut n = [0; 4];
    s.read_exact(&mut n)?;
    let n = u32::from_be_bytes(n) as usize;
    if n > CHUNK {
        return Err(error("frame too large"));
    }
    let mut b = vec![0; n];
    s.read_exact(&mut b)?;
    Ok(serde_json::from_slice(&b)?)
}
fn fingerprint(s: &State) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(s)?)))
}
fn prefix(f: &mut File, n: u64) -> Result<String> {
    f.seek(SeekFrom::Start(0))?;
    let mut h = Sha256::new();
    let mut left = n;
    let mut b = [0; CHUNK];
    while left > 0 {
        let len = left.min(CHUNK as u64) as usize;
        f.read_exact(&mut b[..len])?;
        h.update(&b[..len]);
        left -= len as u64;
    }
    Ok(format!("{:x}", h.finalize()))
}
fn regular(p: &Path) -> Result<()> {
    if fs::symlink_metadata(p).is_ok_and(|m| !m.is_file()) {
        return Err(error("expected regular file"));
    }
    Ok(())
}
// The sidecar is advanced only after the corresponding bytes are durable. A
// crash between data write and sidecar rename leaves a tail that is safe to trim.
#[derive(serde::Serialize, serde::Deserialize)]
struct Progress {
    sha256: String,
    length: u64,
    committed: u64,
}
fn progress_path(partial: &Path) -> std::path::PathBuf {
    partial.with_extension("partial.progress")
}
fn save_progress(partial: &Path, progress: &Progress) -> Result<()> {
    let path = progress_path(partial);
    let tmp = path.with_extension("progress.tmp");
    regular(&path)?;
    regular(&tmp)?;
    let mut f = File::create(&tmp)?;
    f.write_all(&serde_json::to_vec(progress)?)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    File::open(partial.parent().ok_or_else(|| error("missing parent"))?)?.sync_all()?;
    Ok(())
}
fn resume_partial(f: &mut File, partial: &Path, sha256: &str, length: u64) -> Result<u64> {
    let path = progress_path(partial);
    regular(&path)?;
    let committed = if path.exists() {
        let p: Progress = serde_json::from_slice(&fs::read(&path)?)?;
        if p.sha256 != sha256
            || p.length != length
            || p.committed > length
            || (p.committed != length && !p.committed.is_multiple_of(CHUNK as u64))
            || p.committed > f.metadata()?.len()
        {
            return Err(error("invalid partial progress"));
        }
        p.committed
    } else {
        // Uncommitted staging data is not a published recovery point.
        0
    };
    f.set_len(committed)?;
    f.sync_all()?;
    save_progress(
        partial,
        &Progress {
            sha256: sha256.into(),
            length,
            committed,
        },
    )?;
    Ok(committed)
}
/// Returns the exact durable acknowledgement; caller must submit it to the volume owner.
pub fn send(root: &Path, s: &mut (impl Read + Write)) -> Result<State> {
    let mut metric = crate::metrics::Operation::new("replication_send");
    let checkpoint: State =
        serde_json::from_slice(&fs::read(root.join("pins/internal-rolling.json"))?)?;
    put(s, &checkpoint)?;
    for layer in &checkpoint.layers {
        if !valid_name(&layer.name) {
            return Err(error("invalid layer"));
        }
        let p = root.join(&layer.name);
        regular(&p)?;
        let mut f = File::open(p)?;
        let len = f.metadata()?.len();
        put(s, &len)?;
        let (offset, digest): (u64, String) = get(s)?;
        if offset == len && digest == layer.sha256 {
            continue;
        }
        if hash(&root.join(&layer.name))? != layer.sha256 {
            return Err(error("source checksum mismatch"));
        }
        if offset > len || prefix(&mut f, offset)? != digest {
            return Err(error("resume prefix mismatch"));
        }
        let mut left = len - offset;
        let mut b = [0; CHUNK];
        while left > 0 {
            let n = left.min(CHUNK as u64) as usize;
            f.read_exact(&mut b[..n])?;
            s.write_all(&Sha256::digest(&b[..n]))?;
            s.write_all(&b[..n])?;
            crate::metrics::increment("localreplica_replication_sent_bytes_total", n as u64);
            s.flush()?;
            left -= n as u64;
        }
    }
    let ack: String = get(s)?;
    if ack != fingerprint(&checkpoint)? {
        return Err(error("receiver acknowledgement mismatch"));
    }
    metric.finish(true);
    Ok(checkpoint)
}
/// Hold the follower lock throughout staging, verify every chunk and full image,
/// then atomically publish. The configured identity also protects an empty receiver.
pub fn receive(root: &Path, volume_id: &str, s: &mut (impl Read + Write)) -> Result<State> {
    let mut metric = crate::metrics::Operation::new("replication_receive");
    fs::create_dir_all(root)?;
    let v = Volume::open(root)?;
    let state: State = get(s)?;
    if state.volume_id != volume_id
        || state.active.is_some()
        || state.layers.is_empty()
        || state.layers.len() > 63
        || state.size == 0
        || crate::capacity::validate(state.size).is_err()
        || !state.size.is_multiple_of(512)
    {
        return Err(error("invalid checkpoint manifest/identity"));
    }
    let mut names = std::collections::HashSet::new();
    for l in &state.layers {
        if !valid_name(&l.name)
            || !names.insert(&l.name)
            || l.sha256.len() != 64
            || !l.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(error("invalid layer manifest"));
        }
    }
    let old = if root.join("state.json").exists() {
        Some(v.state()?)
    } else {
        None
    };
    if let Some(old) = &old
        && (old.active.is_some()
            || old.volume_id != state.volume_id
            || old.size != state.size
            || old.writer_epoch > state.writer_epoch
            || old.generation > state.generation
            || old.checkpoint_seq > state.checkpoint_seq
            || (old.checkpoint_seq == state.checkpoint_seq
                && fingerprint(old)? != fingerprint(&state)?))
    {
        return Err(error("receiver branch conflict"));
    }
    for l in &state.layers {
        let len: u64 = get(s)?;
        if len == 0 || len > i64::MAX as u64 {
            return Err(error("layer length exceeds limit"));
        }
        let target = root.join(&l.name);
        let partial = root.join(format!("{}.partial", l.name));
        regular(&target)?;
        regular(&partial)?;
        let exists = target.exists();
        if exists {
            let published = old.as_ref().is_some_and(|old| {
                old.layers
                    .iter()
                    .any(|known| known.name == l.name && known.sha256 == l.sha256)
            });
            if fs::metadata(&target)?.len() != len || (!published && hash(&target)? != l.sha256) {
                return Err(error("existing layer conflict"));
            }
            put(s, &(len, l.sha256.clone()))?;
            continue;
        }
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&partial)?;
        let offset = resume_partial(&mut f, &partial, &l.sha256, len)?;
        if offset > len {
            return Err(error("partial too large"));
        }
        let reservation = crate::capacity::Reservation::acquire(root, len - offset)?;
        reservation.track(&f)?;
        let digest = prefix(&mut f, offset)?;
        put(s, &(offset, digest))?;
        let mut left = len - offset;
        let mut b = [0; CHUNK];
        while left > 0 {
            let n = left.min(CHUNK as u64) as usize;
            let mut digest = [0; 32];
            s.read_exact(&mut digest)?;
            s.read_exact(&mut b[..n])?;
            if Sha256::digest(&b[..n])[..] != digest {
                return Err(error("chunk checksum mismatch"));
            }
            reservation.check()?;
            f.write_all(&b[..n])?;
            crate::metrics::increment("localreplica_replication_received_bytes_total", n as u64);
            f.sync_all()?;
            left -= n as u64;
            save_progress(
                &partial,
                &Progress {
                    sha256: l.sha256.clone(),
                    length: len,
                    committed: len - left,
                },
            )?;
        }
        f.sync_all()?;
        if hash(&partial)? != l.sha256 {
            fs::remove_file(&partial)?;
            fs::remove_file(progress_path(&partial))?;
            return Err(error("image checksum mismatch"));
        }
        fs::rename(&partial, target)?;
        fs::remove_file(progress_path(&partial))?;
    }
    // Parse all headers and verify that backing references match this manifest exactly.
    for (i, l) in state.layers.iter().enumerate() {
        let mut f = File::open(root.join(&l.name))?;
        let mut h = [0; 20];
        f.read_exact(&mut h)?;
        if &h[..4] != b"QFI\xfb" {
            return Err(error("invalid qcow header"));
        }
        let offset = u64::from_be_bytes(h[8..16].try_into()?);
        let n = u32::from_be_bytes(h[16..20].try_into()?) as usize;
        if n > 255 || (i == 0 && n != 0) || (i > 0 && n == 0) {
            return Err(error("invalid backing chain"));
        }
        if n > 0 {
            f.seek(SeekFrom::Start(offset))?;
            let mut b = vec![0; n];
            f.read_exact(&mut b)?;
            if b != state.layers[i - 1].name.as_bytes() {
                return Err(error("backing chain mismatch"));
            }
        }
    }
    if old.as_ref().map(fingerprint).transpose()? != Some(fingerprint(&state)?) {
        if old.is_some() {
            v.archive()?;
        }
        // Every new layer was fully hashed above; unchanged published layers are
        // immutable. Do not undo the fast path by rehashing them in save/replay.
        crate::durable::publish_preverified(root, &state)?;
    }
    put(s, &fingerprint(&state)?)?;
    if let Err(e) = v.expire_history().and_then(|_| v.gc(true)) {
        eprintln!("receiver cleanup deferred: {e}");
    }
    metric.finish(true);
    Ok(state)
}
pub(crate) fn credentials(
    cert: &Path,
    key: &Path,
    ca: &Path,
) -> Result<(
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
    RootCertStore,
)> {
    let certs = rustls_pemfile::certs(&mut BufReader::new(File::open(cert)?))
        .collect::<std::io::Result<Vec<_>>>()?;
    let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
        .ok_or_else(|| error("missing key"))?;
    let mut roots = RootCertStore::empty();
    for c in rustls_pemfile::certs(&mut BufReader::new(File::open(ca)?)) {
        roots.add(c?)?;
    }
    Ok((certs, key, roots))
}
pub(crate) fn timeout(s: &TcpStream) -> Result<()> {
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    s.set_write_timeout(Some(Duration::from_secs(30)))?;
    Ok(())
}
pub fn push(
    root: &Path,
    addr: &str,
    server_name: &str,
    cert: &Path,
    key: &Path,
    ca: &Path,
) -> Result<State> {
    let (cert, key, roots) = credentials(cert, key, ca)?;
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(cert, key)?;
    let tcp = TcpStream::connect(addr)?;
    timeout(&tcp)?;
    let conn = ClientConnection::new(
        Arc::new(config),
        ServerName::try_from(server_name.to_owned())?,
    )?;
    send(root, &mut StreamOwned::new(conn, tcp))
}
pub fn listen_once(
    root: &Path,
    addr: &str,
    volume_id: &str,
    cert: &Path,
    key: &Path,
    ca: &Path,
) -> Result<State> {
    receive_once_on(root, &TcpListener::bind(addr)?, volume_id, cert, key, ca)
}
/// Accept on an already-bound listener, allowing callers to reuse its address on retry.
pub fn receive_once_on(
    root: &Path,
    listener: &TcpListener,
    volume_id: &str,
    cert: &Path,
    key: &Path,
    ca: &Path,
) -> Result<State> {
    let (cert, key, roots) = credentials(cert, key, ca)?;
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
    let config = ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(cert, key)?;
    let (tcp, _) = listener.accept()?;
    timeout(&tcp)?;
    receive(
        root,
        volume_id,
        &mut StreamOwned::new(ServerConnection::new(Arc::new(config))?, tcp),
    )
}

#[cfg(test)]
mod frame_tests {
    use super::*;
    use std::io::Cursor;
    // Exercise the real framing and filesystem paths without a socket syscall.
    struct Frames {
        input: Cursor<Vec<u8>>,
        output: Vec<u8>,
    }
    impl Frames {
        fn new(input: Vec<u8>) -> Self {
            Self {
                input: Cursor::new(input),
                output: vec![],
            }
        }
    }
    impl Read for Frames {
        fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
            self.input.read(b)
        }
    }
    impl Write for Frames {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.output.extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    fn offsets(root: &Path, state: &State, offsets: &[u64]) -> Result<Vec<u8>> {
        let mut replies = vec![];
        for (layer, &offset) in state.layers.iter().zip(offsets) {
            let digest = prefix(&mut File::open(root.join(&layer.name))?, offset)?;
            put(&mut replies, &(offset, digest))?;
        }
        put(&mut replies, &fingerprint(state)?)?;
        Ok(replies)
    }
    fn payload(root: &Path, state: &State, positions: &[u64]) -> Result<Vec<u8>> {
        let mut stream = Frames::new(offsets(root, state, positions)?);
        send(root, &mut stream)?;
        Ok(stream.output)
    }
    fn hash_bytes(path: &Path) -> u64 {
        crate::engine::volume::HASH_BYTES.with(|c| c.borrow().get(path).copied().unwrap_or(0))
    }
    fn clear_hashes() {
        crate::engine::volume::HASH_BYTES.with(|c| c.borrow_mut().clear());
    }
    #[tokio::test]
    async fn hundred_kilobyte_cut_commits_chunk_then_resumes_and_skips_published_base() -> Result<()>
    {
        let t = tempfile::tempdir()?;
        let root = t.path().join("a");
        let dst = t.path().join("b");
        let v = Volume::init(&root, 8 << 20)?;
        v.write(0, &vec![29; 1 << 20]).await?;
        let cp = v.rolling_begin(32).await?;
        let bytes = payload(&root, &cp, &[0])?;
        let mut stream = Frames::new(bytes[..100_000].to_vec());
        assert!(receive(&dst, &cp.volume_id, &mut stream).is_err());
        let partial = dst.join(format!("{}.partial", cp.layers[0].name));
        let progress: Progress = serde_json::from_slice(&fs::read(progress_path(&partial))?)?;
        assert_eq!(progress.committed, CHUNK as u64);
        assert_eq!(fs::metadata(&partial)?.len(), progress.committed);
        // An uncommitted tail is trimmed; the durable progress survives.
        OpenOptions::new()
            .append(true)
            .open(&partial)?
            .write_all(&[7; 137])?;
        let mut stream = Frames::new(payload(&root, &cp, &[progress.committed])?);
        receive(&dst, &cp.volume_id, &mut stream)?;
        let (offset, _): (u64, String) = get(&mut Cursor::new(stream.output))?;
        assert_eq!(offset, progress.committed);
        v.rolling_ack(&cp)?;
        v.write(2 << 20, &[30; 512]).await?;
        let cp = v.rolling_begin(32).await?;
        let baseline_len = fs::metadata(root.join(&cp.layers[0].name))?.len();
        clear_hashes();
        let bytes = payload(&root, &cp, &[baseline_len, 0])?;
        assert_eq!(
            hash_bytes(&root.join(&cp.layers[0].name)),
            0,
            "sender reread baseline"
        );
        assert!(hash_bytes(&root.join(&cp.layers[1].name)) > 0);
        clear_hashes();
        receive(&dst, &cp.volume_id, &mut Frames::new(bytes))?;
        assert_eq!(
            hash_bytes(&dst.join(&cp.layers[0].name)),
            0,
            "publication reread baseline"
        );
        let delta_len = fs::metadata(dst.join(&cp.layers[1].name))?.len();
        assert_eq!(
            hash_bytes(&dst.join(format!("{}.partial", cp.layers[1].name))),
            delta_len,
            "new delta must be hashed once"
        );
        let stamp = fs::metadata(dst.join("state.json"))?.modified()?;
        let lengths: Vec<_> = cp
            .layers
            .iter()
            .map(|l| fs::metadata(root.join(&l.name)).map(|m| m.len()))
            .collect::<std::io::Result<_>>()?;
        clear_hashes();
        let bytes = payload(&root, &cp, &lengths)?;
        receive(&dst, &cp.volume_id, &mut Frames::new(bytes))?;
        assert_eq!(fs::metadata(dst.join("state.json"))?.modified()?, stamp);
        for l in &cp.layers {
            assert_eq!(hash_bytes(&dst.join(&l.name)), 0);
            assert_eq!(hash_bytes(&root.join(&l.name)), 0);
        }
        let follower = Volume::open(&dst)?;
        assert_eq!(follower.read(2 << 20, 512).await?, vec![30; 512]);
        Ok(())
    }
    #[tokio::test]
    async fn damaged_progress_and_short_durable_file_preserve_old_publication() -> Result<()> {
        let t = tempfile::tempdir()?;
        let root = t.path().join("a");
        let dst = t.path().join("b");
        let v = Volume::init(&root, 8 << 20)?;
        v.write(0, &vec![1; 1 << 20]).await?;
        let first = v.rolling_begin(32).await?;
        receive(
            &dst,
            &first.volume_id,
            &mut Frames::new(payload(&root, &first, &[0])?),
        )?;
        let published = fs::read(dst.join("state.json"))?;
        v.rolling_ack(&first)?;
        v.write(0, &vec![2; 1 << 20]).await?;
        let next = v.rolling_begin(32).await?;
        let baseline_len = fs::metadata(root.join(&next.layers[0].name))?.len();
        let full = payload(&root, &next, &[baseline_len, 0])?;
        assert!(
            receive(
                &dst,
                &next.volume_id,
                &mut Frames::new(full[..100_000].to_vec())
            )
            .is_err()
        );
        let partial = dst.join(format!("{}.partial", next.layers[1].name));
        let marker = progress_path(&partial);
        let valid = fs::read(&marker)?;
        let progress: Progress = serde_json::from_slice(&valid)?;
        fs::write(&marker, b"{")?;
        assert!(receive(&dst, &next.volume_id, &mut Frames::new(full.clone())).is_err());
        assert_eq!(fs::read(dst.join("state.json"))?, published);
        fs::write(&marker, valid)?;
        OpenOptions::new()
            .write(true)
            .open(&partial)?
            .set_len(progress.committed - 1)?;
        assert!(receive(&dst, &next.volume_id, &mut Frames::new(full)).is_err());
        assert_eq!(fs::read(dst.join("state.json"))?, published);
        assert!(root.join("pins/internal-rolling.json").exists());
        assert_eq!(Volume::open(&dst)?.read(0, 512).await?, vec![1; 512]);
        Ok(())
    }
    #[tokio::test]
    async fn corrupt_chunk_and_unpublished_existing_layer_never_publish() -> Result<()> {
        let t = tempfile::tempdir()?;
        let root = t.path().join("a");
        let dst = t.path().join("b");
        let v = Volume::init(&root, 8 << 20)?;
        v.write(0, &[7; 65536]).await?;
        let cp = v.rolling_begin(32).await?;
        let mut bytes = payload(&root, &cp, &[0])?;
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        assert!(receive(&dst, &cp.volume_id, &mut Frames::new(bytes)).is_err());
        assert!(!dst.join("state.json").exists());
        // An existing but unpublished layer is hashed once, using read-only access.
        fs::copy(root.join(&cp.layers[0].name), dst.join(&cp.layers[0].name))?;
        let len = fs::metadata(root.join(&cp.layers[0].name))?.len();
        let bytes = payload(&root, &cp, &[len])?;
        clear_hashes();
        receive(&dst, &cp.volume_id, &mut Frames::new(bytes))?;
        assert_eq!(hash_bytes(&dst.join(&cp.layers[0].name)), len);
        Ok(())
    }
}
