//! Volume identity, image layout and checkpoint operations.
use crate::{backend, capacity, durable, file_io, lifecycle, rolling};
use qcow2_rs::{
    dev::{Qcow2Dev, Qcow2DevParams},
    meta::Qcow2Header,
    utils::qcow2_alloc_dev_sync,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub(crate) fn error(s: &str) -> Box<dyn std::error::Error> {
    io::Error::other(s).into()
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Layer {
    pub name: String,
    pub sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct State {
    pub volume_id: String,
    pub writer_epoch: u64,
    pub checkpoint_seq: u64,
    pub checkpoint_created_at: u64,
    pub size: u64,
    pub generation: u64,
    pub active: Option<String>,
    pub layers: Vec<Layer>,
}
fn random_id() -> Result<String> {
    let mut b = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(b.iter().map(|v| format!("{v:02x}")).collect())
}
pub struct Volume {
    pub(crate) root: PathBuf,
    _lock: File,
}
fn name() -> String {
    format!(
        "layer-{}.qcow2",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}
pub(crate) fn valid_name(n: &str) -> bool {
    n.starts_with("layer-")
        && n.ends_with(".qcow2")
        && n.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
}
pub(crate) fn hash(p: &Path) -> Result<String> {
    let mut f = File::open(p)?;
    let mut h = Sha256::new();
    let mut b = vec![0; 65536];
    loop {
        let n = f.read(&mut b)?;
        if n == 0 {
            break;
        }
        h.update(&b[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}
pub(crate) fn create_image(path: &Path, size: u64, parent: Option<&str>) -> Result<()> {
    capacity::validate(size)?;
    let (t, b, _) = Qcow2Header::calculate_meta_params(size, 16, 4, 512);
    let len = usize::try_from((2 + u64::from(t.1) + u64::from(b.1)) * 65536)?;
    capacity::ensure(
        path.parent().ok_or_else(|| error("missing image parent"))?,
        len as u64,
    )?;
    let mut buf = Vec::new();
    buf.try_reserve_exact(len)?;
    buf.resize(len, 0);
    Qcow2Header::format_qcow2(&mut buf, size, 16, 4, 512)?;
    if let Some(p) = parent {
        if !valid_name(p) {
            return Err(error("invalid backing name"));
        }
        // QCOW2 header: backing_file_offset/size. Empty extension terminator is retained.
        buf[8..16].copy_from_slice(&4096u64.to_be_bytes());
        buf[16..20].copy_from_slice(&(p.len() as u32).to_be_bytes());
        buf[4096..4096 + p.len()].copy_from_slice(p.as_bytes());
    }
    let mut f = OpenOptions::new().write(true).create_new(true).open(path)?;
    f.write_all(&buf)?;
    f.sync_all()?;
    Ok(())
}
pub(crate) fn open_image(path: &Path, ro: bool, depth: usize) -> Result<backend::BlockBackend> {
    backend::BlockBackend::open(path, ro, depth)
}
pub(crate) fn open_qcow(path: &Path, ro: bool, depth: usize) -> Result<Qcow2Dev<file_io::FileIo>> {
    if depth > 64 {
        return Err(error("backing chain too deep"));
    }
    // Precheck before entering the library, whose sync opener panics on missing files.
    OpenOptions::new().read(true).write(!ro).open(path)?;
    let params = Qcow2DevParams::new(9, None, None, ro, false);
    if depth > 0 {
        params.mark_backing_dev(Some(true));
    }
    let (mut d, parent) = qcow2_alloc_dev_sync(path, file_io::FileIo::open(path, ro)?, &params)?;
    if let Some(p) = parent {
        let n = p.to_str().ok_or_else(|| error("invalid backing path"))?;
        if !valid_name(n) {
            return Err(error("backing must be a local layer filename"));
        }
        d.set_backing_dev(Box::new(open_qcow(
            &path.parent().unwrap().join(p),
            true,
            depth + 1,
        )?));
    }
    Ok(d)
}
impl Volume {
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_checked(root, false)
    }
    fn open_checked(root: &Path, recovery: bool) -> Result<Self> {
        let root = fs::canonicalize(root)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("LOCK"))?;
        lock.try_lock()?;
        let volume = Self { root, _lock: lock };
        durable::recover(&volume.root)?;
        rolling::recover(&volume.root)?;
        lifecycle::cleanup_manifest_temps(&volume.root)?;
        let health = volume.root.join("io-health");
        if health.exists() && !recovery && fs::read(&health)? != b"0" {
            return Err(error(
                "backend failed; recover --discard-active is required",
            ));
        }
        if volume.root.join("state.json").exists() {
            let s = volume.state()?;
            if s.volume_id.is_empty() || s.writer_epoch == 0 {
                return Err(error("invalid volume identity or writer epoch"));
            }
        }
        Ok(volume)
    }
    /// Explicitly discard uncertain active writes; retain sealed layers and pins.
    pub fn recover(root: &Path, discard_active: bool) -> Result<State> {
        if !discard_active {
            return Err(error("requires explicit discard-active acknowledgement"));
        }
        let v = Self::open_checked(root, true)?;
        if !matches!(fs::read(v.root.join("io-health"))?.as_slice(), b"1" | b"2") {
            return Err(error("volume has no recorded backend failure"));
        }
        let mut state = v.state()?;
        if state.layers.is_empty() {
            return Err(error("no sealed recovery point"));
        }
        for layer in &state.layers {
            if hash(&v.root.join(&layer.name))? != layer.sha256 {
                return Err(error("corrupt sealed recovery point"));
            }
        }
        let _ = open_image(&v.root.join(&state.layers.last().unwrap().name), true, 0)?;
        state.active = None;
        v.save(&state)?;
        let mut health = OpenOptions::new()
            .write(true)
            .open(v.root.join("io-health"))?;
        health.write_all(b"0")?;
        health.sync_all()?;
        Ok(state)
    }
    pub fn init(root: &Path, size: u64) -> Result<Self> {
        capacity::validate(size)?;
        fs::create_dir(root)?;
        let v = Self::open(root)?;
        let n = name();
        create_image(&v.root.join(&n), size, None)?;
        v.save(&State {
            volume_id: random_id()?,
            writer_epoch: 1,
            checkpoint_seq: 0,
            checkpoint_created_at: 0,
            size,
            generation: 1,
            active: Some(n),
            layers: vec![],
        })?;
        Ok(v)
    }
    pub fn state(&self) -> Result<State> {
        let s: State = serde_json::from_slice(&fs::read(self.root.join("state.json"))?)?;
        capacity::validate(s.size)?;
        if s.layers.len() > 63 {
            return Err(error("chain limit reached"));
        }
        for n in s
            .layers
            .iter()
            .map(|l| l.name.as_str())
            .chain(s.active.as_deref())
        {
            if !valid_name(n) {
                return Err(error("invalid layer filename"));
            }
        }
        Ok(s)
    }
    pub(crate) fn ensure_mutable(&self) -> Result<()> {
        for name in ["state.commit.json", "rolling.intent.json"] {
            if self.root.join(name).try_exists()? {
                return Err(error(
                    "pending transaction: reopen volume to recover before mutation",
                ));
            }
        }
        let health = self.root.join("io-health");
        if health.try_exists()? && fs::read(health)? != b"0" {
            return Err(error("uncertain backend: explicit recovery required"));
        }
        Ok(())
    }
    pub(crate) fn save(&self, s: &State) -> Result<()> {
        durable::publish(&self.root, s)
    }
    pub(crate) fn active(&self, s: &State) -> Result<PathBuf> {
        Ok(self.root.join(
            s.active
                .as_ref()
                .ok_or_else(|| error("read-only follower; promote explicitly"))?,
        ))
    }
    pub async fn write(&self, offset: u64, data: &[u8]) -> Result<()> {
        self.ensure_mutable()?;
        let s = self.state()?;
        if !offset.is_multiple_of(512)
            || !data.len().is_multiple_of(512)
            || offset
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > s.size)
        {
            return Err(error("unaligned or out-of-bounds write"));
        }
        let p = self.active(&s)?;
        let d = open_image(&p, false, 0)?;
        d.qcow2_prep_io().await?;
        let health_path = self.root.join("io-health");
        let mut health = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&health_path)?;
        if health.metadata()?.len() == 0 {
            health.write_all(b"0")?;
            health.sync_all()?;
            File::open(&self.root)?.sync_all()?;
        }
        use std::os::unix::fs::FileExt;
        health.write_all_at(b"2", 0)?;
        health.sync_all()?;
        durable::boundary("io:armed");
        let result: Result<()> = async {
            d.write_at(data, offset).await?;
            d.flush_meta().await?;
            File::open(p)?.sync_all()?;
            durable::boundary("io:flushed");
            Ok(())
        }
        .await;
        health.write_all_at(if result.is_ok() { b"0" } else { b"1" }, 0)?;
        health.sync_all()?;
        result
    }
    pub async fn read(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let s = self.state()?;
        if !offset.is_multiple_of(512)
            || !len.is_multiple_of(512)
            || offset
                .checked_add(len as u64)
                .is_none_or(|end| end > s.size)
        {
            return Err(error("unaligned or out-of-bounds read"));
        }
        let n = s
            .active
            .as_deref()
            .or_else(|| s.layers.last().map(|l| l.name.as_str()))
            .ok_or_else(|| error("empty volume"))?;
        let d = open_image(&self.root.join(n), true, 0)?;
        d.qcow2_prep_io().await?;
        let mut b = vec![0; len];
        let got = d.read_at(&mut b, offset).await?;
        if got != len {
            return Err(error("short virtual read"));
        }
        Ok(b)
    }
    pub fn snapshot(&self) -> Result<State> {
        let mut metric = crate::metrics::Operation::new("snapshot");
        let s = self.prepare_snapshot()?;
        self.save(&s)?;
        metric.finish(true);
        Ok(s)
    }
    // Prepare without publication: online exporter validates/open the new image first.
    pub(crate) fn prepare_snapshot(&self) -> Result<State> {
        self.ensure_mutable()?;
        if self.root.join("pins/internal-rolling.json").exists() {
            return Err(error(
                "transfer in flight; coalesce with rolling-begin instead of creating another snapshot",
            ));
        }
        let mut s = self.state()?;
        s.checkpoint_created_at = crate::metrics::now();
        if s.layers.len() >= 62 {
            return Err(error("chain limit reached; run compact"));
        }
        let old = s
            .active
            .as_ref()
            .ok_or_else(|| error("no active layer"))?
            .clone();
        File::open(self.root.join(&old))?.sync_all()?;
        let new = name();
        create_image(&self.root.join(&new), s.size, Some(&old))?;
        s.layers.push(Layer {
            name: old.clone(),
            sha256: hash(&self.root.join(old))?,
        });
        s.active = Some(new);
        s.checkpoint_seq = s
            .checkpoint_seq
            .checked_add(1)
            .ok_or_else(|| error("checkpoint sequence overflow"))?;
        Ok(s)
    }
    /// Build and verify an independent baseline. Caller must serialize all I/O.
    pub(crate) async fn prepare_compact(&self) -> Result<State> {
        self.ensure_mutable()?;
        if self.root.join("pins/internal-rolling.json").exists() {
            return Err(error(
                "transfer in flight; wait for receiver acknowledgement before compaction",
            ));
        }
        let mut state = self.state()?;
        state.checkpoint_created_at = crate::metrics::now();
        let reservation = capacity::Reservation::acquire(
            &self.root,
            state
                .size
                .checked_add(state.size / 8)
                .ok_or_else(|| error("compaction space overflow"))?,
        )?;
        let source_path = self.active(&state)?;
        let source = open_image(&source_path, true, 0)?;
        source.qcow2_prep_io().await?;
        let base = name();
        let base_path = self.root.join(&base);
        create_image(&base_path, state.size, None)?;
        reservation.track(&File::open(&base_path)?)?;
        let target = open_image(&base_path, false, 0)?;
        target.qcow2_prep_io().await?;
        let mut buf = vec![0; 65536];
        let mut offset = 0;
        while offset < state.size {
            let len = (state.size - offset).min(buf.len() as u64) as usize;
            if source.read_at(&mut buf[..len], offset).await? != len {
                return Err(error("short compaction source read"));
            }
            reservation.check()?;
            if buf[..len].iter().any(|b| *b != 0) {
                target.write_at(&buf[..len], offset).await?;
            }
            offset += len as u64;
        }
        target.flush_meta().await?;
        File::open(&base_path)?.sync_all()?;
        drop(target);
        let target = open_image(&base_path, true, 0)?;
        target.qcow2_prep_io().await?;
        let mut check = vec![0; 65536];
        offset = 0;
        while offset < state.size {
            let len = (state.size - offset).min(buf.len() as u64) as usize;
            if source.read_at(&mut buf[..len], offset).await? != len
                || target.read_at(&mut check[..len], offset).await? != len
                || buf[..len] != check[..len]
            {
                return Err(error("compaction verification failed"));
            }
            offset += len as u64;
        }
        drop(target);
        let active = name();
        create_image(&self.root.join(&active), state.size, Some(&base))?;
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| error("generation overflow"))?;
        state.checkpoint_seq = state
            .checkpoint_seq
            .checked_add(1)
            .ok_or_else(|| error("checkpoint sequence overflow"))?;
        state.layers = vec![Layer {
            name: base,
            sha256: hash(&base_path)?,
        }];
        state.active = Some(active);
        Ok(state)
    }
    // Retain only immutable recovery points; never archive an active writable file as a snapshot.
    pub(crate) fn archive(&self) -> Result<()> {
        self.ensure_mutable()?;
        let mut state = self.state()?;
        state.active = None;
        let history = self.root.join("history");
        if let Ok(meta) = fs::symlink_metadata(&history)
            && !meta.is_dir()
        {
            return Err(error("invalid history directory"));
        }
        fs::create_dir_all(&history)?;
        durable::replace(
            &history.join(format!("{}.json", name())),
            &serde_json::to_vec_pretty(&state)?,
        )?;
        File::open(history)?.sync_all()?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
    /// Offline compaction; all original files and archived recovery points are retained.
    pub async fn compact(&self) -> Result<State> {
        let mut metric = crate::metrics::Operation::new("compact");
        let next = self.prepare_compact().await?;
        self.archive()?;
        self.save(&next)?;
        metric.finish(true);
        Ok(next)
    }
    /// Destination is a follower. Copy immutable layers, publish state only after verification.
    /// fault_after allows deterministic interruption testing; None for normal replication.
    pub fn sync_to(&self, dst: &Path, fault_after: Option<u64>) -> Result<u64> {
        self.sync_to_policy(dst, fault_after, false)
    }
    pub fn reseed_to(&self, dst: &Path) -> Result<u64> {
        self.sync_to_policy(dst, None, true)
    }
    fn sync_to_policy(&self, dst: &Path, fault_after: Option<u64>, reseed: bool) -> Result<u64> {
        self.sync_state_to(self.state()?, dst, fault_after, reseed)
    }
    pub(crate) fn sync_state_to(
        &self,
        mut s: State,
        dst: &Path,
        fault_after: Option<u64>,
        reseed: bool,
    ) -> Result<u64> {
        self.ensure_mutable()?;
        if s.layers.is_empty() {
            return Err(error("take a snapshot first"));
        }
        fs::create_dir_all(dst)?;
        let dest = Self::open(dst)?;
        if dest.root == self.root {
            return Err(error("self replication"));
        }
        if dest.root.join("state.json").exists() {
            let old = dest.state()?;
            if old.active.is_some() {
                return Err(error("destination active; demote explicitly"));
            }
            if old.volume_id != s.volume_id
                || old.writer_epoch > s.writer_epoch
                || old.size != s.size
                || old.generation > s.generation
                || (!reseed && old.layers.len() > s.layers.len())
                || (!reseed
                    && old
                        .layers
                        .iter()
                        .zip(&s.layers)
                        .any(|(a, b)| a.name != b.name || a.sha256 != b.sha256))
            {
                return Err(error("destination branch conflicts"));
            }
        }
        if reseed && dest.root.join("state.json").exists() {
            dest.archive()?;
        }
        let mut copied = 0;
        let mut buf = vec![0; 65536];
        for layer in &s.layers {
            let source = self.root.join(&layer.name);
            let target = dest.root.join(&layer.name);
            if hash(&source)? != layer.sha256 {
                return Err(error("source checkpoint corrupted"));
            }
            if target.exists() {
                if hash(&target)? != layer.sha256 {
                    return Err(error("destination layer corrupted"));
                }
                continue;
            }
            let tmp = dest.root.join(format!("{}.partial", layer.name));
            let mut input = File::open(source)?;
            let reservation = capacity::Reservation::acquire(&dest.root, input.metadata()?.len())?;
            let mut out = File::create(&tmp)?;
            reservation.track(&out)?;
            loop {
                let n = input.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                reservation.check()?;
                out.write_all(&buf[..n])?;
                copied += n as u64;
                if fault_after.is_some_and(|limit| copied >= limit) {
                    out.sync_all()?;
                    return Err(error("injected transfer interruption"));
                }
            }
            out.sync_all()?;
            if hash(&tmp)? != layer.sha256 {
                return Err(error("copy checksum mismatch"));
            }
            fs::rename(tmp, target)?;
        }
        s.active = None;
        dest.save(&s)?;
        Ok(copied)
    }
    pub fn promote(&self, acknowledge_fenced: bool) -> Result<()> {
        self.ensure_mutable()?;
        if !acknowledge_fenced {
            return Err(error(
                "requires explicit old-primary fencing acknowledgement",
            ));
        }
        let mut s = self.state()?;
        if s.active.is_some() {
            return Err(error("already primary"));
        }
        for l in &s.layers {
            if hash(&self.root.join(&l.name))? != l.sha256 {
                return Err(error("corrupt recovery point"));
            }
        }
        let p = &s
            .layers
            .last()
            .ok_or_else(|| error("no recovery point"))?
            .name;
        let n = name();
        create_image(&self.root.join(&n), s.size, Some(p))?;
        s.writer_epoch = s
            .writer_epoch
            .checked_add(1)
            .ok_or_else(|| error("writer epoch overflow"))?;
        s.generation = s
            .generation
            .checked_add(1)
            .ok_or_else(|| error("generation overflow"))?;
        s.active = Some(n);
        self.save(&s)
    }
    pub fn demote(&self, acknowledge_discard: bool) -> Result<()> {
        self.ensure_mutable()?;
        if !acknowledge_discard {
            return Err(error(
                "requires acknowledgement to discard uncheckpointed writes",
            ));
        }
        let mut s = self.state()?;
        s.active = None;
        self.save(&s)
    }
}

/// Reproducible one-process demonstration. Refuses an existing output directory.
pub async fn demo(root: &Path) -> Result<serde_json::Value> {
    fs::create_dir(root)?;
    let a = root.join("node-a");
    let b = root.join("node-b");
    let v = Volume::init(&a, 64 << 20)?;
    v.write(0, &vec![17; 8 << 20]).await?;
    v.snapshot()?;
    let full = v.sync_to(&b, None)?;
    v.write(4096, &[34; 4096]).await?;
    v.snapshot()?;
    if v.sync_to(&b, Some(65536)).is_ok() {
        return Err(error("fault injection did not interrupt"));
    }
    {
        let f = Volume::open(&b)?;
        if f.state()?.layers.len() != 1 {
            return Err(error("incomplete checkpoint published"));
        }
    }
    let delta = v.sync_to(&b, None)?;
    if delta >= full || v.sync_to(&b, None)? != 0 {
        return Err(error("incremental/idempotency check failed"));
    }
    v.write(16 << 20, &[51; 4096]).await?;
    {
        let f = Volume::open(&b)?;
        f.promote(true)?;
        if f.read(4096, 4096).await? != vec![34; 4096]
            || f.read(16 << 20, 4096).await? != vec![0; 4096]
        {
            return Err(error("rollback check failed"));
        }
        f.write((16 << 20) + 4096, &[68; 4096]).await?;
        f.snapshot()?;
    }
    // Simulated operator acknowledgement only: there is no actual fencing mechanism.
    v.demote(true)?;
    drop(v);
    let reverse = Volume::open(&b)?.sync_to(&a, None)?;
    {
        let old = Volume::open(&a)?;
        if old.read(16 << 20, 4096).await? != vec![0; 4096]
            || old.read((16 << 20) + 4096, 4096).await? != vec![68; 4096]
        {
            return Err(error("reverse synchronization failed"));
        }
    }
    let report = serde_json::json!({"status":"passed","process_model":"one Rust process, no subprocesses", "virtual_size_bytes":64<<20,"baseline_bytes":full,"incremental_bytes":delta,"reverse_bytes":reverse,"interruption_retry":true,"idempotent_sync":true,"rollback_and_reverse_sync":true,"limitations":"local directories; no network, NBD, filesystem mount, CSI, real fencing or crash-safety guarantee"});
    fs::write(
        root.join("report.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(report)
}
