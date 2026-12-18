//! One process owns all volumes. Each NBD session is isolated on its own thread.
use crate::{
    Result, Volume,
    cluster::valid_id,
    error,
    store::{LocalVolume, Store},
};
use std::{
    collections::HashMap,
    ffi::CString,
    fs::{self, File, OpenOptions},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    process::Command,
    thread,
    time::{Duration, Instant},
};
struct Worker {
    handle: thread::JoinHandle<std::result::Result<(), String>>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
pub struct Agent {
    pub root: PathBuf,
    pub node: String,
    pub kubelet: PathBuf,
    pub store: Store,
    workers: HashMap<String, Worker>,
    writer_leases: crate::kubernetes::writer_lease::WriterLeaseRegistry,
    _lock: File,
}
fn command(program: &str, args: &[&str]) -> Result<()> {
    let o = Command::new(program).args(args).output()?;
    if !o.status.success() {
        return Err(error(&format!(
            "{program}: {}",
            String::from_utf8_lossy(&o.stderr)
        )));
    }
    Ok(())
}
fn mount(source: &Path, target: &Path, kind: Option<&str>, flags: libc::c_ulong) -> Result<()> {
    let s = CString::new(source.as_os_str().as_encoded_bytes())?;
    let t = CString::new(target.as_os_str().as_encoded_bytes())?;
    let k = kind.map(CString::new).transpose()?;
    // SAFETY: CStrings outlive the synchronous syscall, null data means no options.
    if unsafe {
        libc::mount(
            s.as_ptr(),
            t.as_ptr(),
            k.as_ref().map_or(std::ptr::null(), |v| v.as_ptr()),
            flags,
            std::ptr::null(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
fn mounted(p: &Path) -> Result<bool> {
    let target = p.to_str().ok_or_else(|| error("invalid mount path"))?;
    Ok(fs::read_to_string("/proc/self/mountinfo")?
        .lines()
        .any(|l| l.split_whitespace().nth(4) == Some(target)))
}
fn unmount(p: &Path) -> Result<()> {
    if !mounted(p)? {
        return Ok(());
    }
    let p = CString::new(p.as_os_str().as_encoded_bytes())?;
    // SAFETY: live NUL-terminated pathname, no force/detach flags.
    if unsafe { libc::umount2(p.as_ptr(), 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
trait StageOps {
    fn is_mounted(&mut self, path: &Path) -> Result<bool>;
    fn unmount(&mut self, path: &Path) -> Result<()>;
    fn device_matches(&mut self, target: &Path, device: &Path) -> Result<bool>;
    fn nbd_pid_exists(&mut self, device: u32) -> bool;
    fn ensure_worker(&mut self, agent: &mut Agent, v: &LocalVolume) -> Result<PathBuf>;
    fn format_ext4(&mut self, device: &Path) -> Result<()>;
    fn mount_ext4(&mut self, device: &Path, target: &Path) -> Result<()>;
    fn pid_wait_timeout(&self) -> Duration {
        Duration::from_secs(5)
    }
}
struct HostStageOps;
impl StageOps for HostStageOps {
    fn is_mounted(&mut self, path: &Path) -> Result<bool> {
        mounted(path)
    }
    fn unmount(&mut self, path: &Path) -> Result<()> {
        unmount(path)
    }
    fn device_matches(&mut self, target: &Path, device: &Path) -> Result<bool> {
        Ok(fs::metadata(target)?.dev() == fs::metadata(device)?.rdev())
    }
    fn nbd_pid_exists(&mut self, device: u32) -> bool {
        Path::new(&format!("/sys/block/nbd{device}/pid")).exists()
    }
    fn ensure_worker(&mut self, agent: &mut Agent, v: &LocalVolume) -> Result<PathBuf> {
        agent.ensure_worker(v)
    }
    fn format_ext4(&mut self, device: &Path) -> Result<()> {
        command(
            "mkfs.ext4",
            &[
                "-q",
                "-F",
                "-E",
                "nodiscard,lazy_itable_init=0,lazy_journal_init=0",
                device.to_str().unwrap(),
            ],
        )
    }
    fn mount_ext4(&mut self, device: &Path, target: &Path) -> Result<()> {
        mount(
            device,
            target,
            Some("ext4"),
            libc::MS_NODEV | libc::MS_NOSUID,
        )
    }
}
impl Agent {
    pub fn open(root: &Path, node: &str, kubelet: &Path) -> Result<Self> {
        if node.is_empty() {
            return Err(error("empty node identity"));
        }
        fs::create_dir_all(root)?;
        let root = fs::canonicalize(root)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("AGENT.lock"))?;
        lock.try_lock()?;
        fs::create_dir_all(root.join("volumes"))?;
        let store = Store::open(&root.join("node.db"))?;
        Ok(Self {
            root,
            node: node.into(),
            kubelet: kubelet.into(),
            store,
            workers: HashMap::new(),
            writer_leases: crate::kubernetes::writer_lease::WriterLeaseRegistry::default(),
            _lock: lock,
        })
    }
    pub fn volume_path(&self, id: &str) -> Result<PathBuf> {
        if !valid_id(id) {
            return Err(error("invalid volume id"));
        }
        Ok(self.root.join("volumes").join(id))
    }
    fn target(&self, path: &str) -> Result<PathBuf> {
        let p = Path::new(path);
        if !p.is_absolute()
            || !p.starts_with(&self.kubelet)
            || p == self.kubelet
            || path.bytes().any(|b| b.is_ascii_whitespace() || b == 0)
            || p.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir | std::path::Component::CurDir
                )
            })
        {
            return Err(error("target outside kubelet root"));
        }
        let mut current = PathBuf::new();
        for component in p.components() {
            current.push(component);
            if let Ok(m) = fs::symlink_metadata(&current)
                && m.file_type().is_symlink()
            {
                return Err(error("symlink in mount target"));
            }
        }
        fs::create_dir_all(p)?;
        Ok(p.into())
    }
    fn reserve(&mut self, id: &str, bytes: u64) -> Result<LocalVolume> {
        if let Some(v) = self.store.get(id)? {
            if v.bytes != bytes {
                return Err(error("volume capacity conflict"));
            }
            return Ok(v);
        }
        let used = self.store.list()?;
        let n = (0..64)
            .find(|n| {
                !used.iter().any(|v| v.device == *n)
                    && !Path::new(&format!("/sys/block/nbd{n}/pid")).exists()
            })
            .ok_or_else(|| error("no free NBD device"))?;
        if !Path::new(&format!("/sys/block/nbd{n}")).exists() {
            return Err(error("kernel NBD devices unavailable"));
        }
        let v = LocalVolume {
            id: id.into(),
            bytes,
            device: n,
            phase: "Reserved".into(),
            staging: String::new(),
        };
        self.store.reserve(&v)?;
        Ok(v)
    }
    fn ensure_worker(&mut self, v: &LocalVolume) -> Result<PathBuf> {
        let path = self.volume_path(&v.id)?;
        let device = PathBuf::from(format!("/dev/nbd{}", v.device));
        if !device.exists() {
            let c = CString::new(device.as_os_str().as_encoded_bytes())?;
            // SAFETY: creates only an allocated Linux NBD device (major 43).
            if unsafe {
                libc::mknod(
                    c.as_ptr(),
                    libc::S_IFBLK | 0o600,
                    libc::makedev(43, v.device),
                )
            } != 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        let m = fs::metadata(&device)?;
        if !m.file_type().is_block_device()
            || libc::major(m.rdev()) != 43
            || libc::minor(m.rdev()) != v.device
        {
            return Err(error("unexpected NBD device identity"));
        }
        if self
            .workers
            .get(&v.id)
            .is_some_and(|h| !h.handle.is_finished())
        {
            return Ok(device);
        }
        if let Some(old) = self.workers.remove(&v.id) {
            let _ = old.handle.join();
        }
        let pid = PathBuf::from(format!("/sys/block/nbd{}/pid", v.device));
        if pid.exists() {
            return Err(error("NBD session belongs to an unknown owner"));
        }
        let d = device.clone();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal = stop.clone();
        let lease = self.writer_leases.get(&v.id);
        let volume_id = v.id.clone();
        let handle = thread::spawn(move || {
            let result = match lease {
                Some(lease) => crate::nbd::attach_managed_fenced(&path, &d, signal, lease),
                None => crate::nbd::attach_managed(&path, &d, signal),
            };
            if let Err(ref e) = result {
                eprintln!("NBD exporter {volume_id} ({}) exited: {e}", d.display());
            }
            result.map_err(|e| e.to_string())
        });
        self.workers.insert(v.id.clone(), Worker { handle, stop });
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if pid.exists() && self.volume_path(&v.id)?.join("control.sock").exists() {
                return Ok(device);
            }
            if self.workers[&v.id].handle.is_finished() {
                let h = self.workers.remove(&v.id).unwrap();
                return Err(error(&format!("exporter failed: {:?}", h.handle.join())));
            }
            thread::sleep(Duration::from_millis(25));
        }
        Err(error("NBD attach timed out"))
    }
    pub fn writer_leases(&self) -> crate::kubernetes::writer_lease::WriterLeaseRegistry {
        self.writer_leases.clone()
    }
    pub fn renew_writer_lease(&mut self, id: &str, deadline: u64) -> Result<()> {
        self.writer_leases.renew(id, 1, deadline)
    }
    pub fn renew_writer_lease_epoch(&mut self, id: &str, epoch: u64, deadline: u64) -> Result<()> {
        self.writer_leases.renew(id, epoch, deadline)
    }
    /// Preserve divergent data for inspection; never merge it into the new branch.
    pub fn quarantine_writer(&mut self, id: &str) -> Result<()> {
        self.request_writer_fence(id);
        self.retire(id)?;
        let root = self.volume_path(id)?;
        if root.exists() {
            // Quarantine is deliberately not Volume::open: an interrupted or
            // failed old writer may have io-health=1/2 or an unfinished intent.
            // Preserve it byte-for-byte without replaying or clearing anything.
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(root.join("LOCK"))?;
            lock.try_lock()?;
            let state: crate::State = serde_json::from_slice(&fs::read(root.join("state.json"))?)?;
            if state.writer_epoch == 0 {
                return Err(error("invalid stale writer epoch"));
            }
            let epoch = state.writer_epoch;
            let stale = root.with_file_name(format!("{id}.retired-epoch-{epoch}"));
            if stale.exists() {
                return Err(error("quarantine destination already exists"));
            }
            fs::rename(&root, &stale)?;
            File::open(root.parent().unwrap())?.sync_all()?;
        }
        Ok(())
    }
    pub fn request_writer_fence(&mut self, id: &str) {
        self.writer_leases.fence(id);
        if let Some(worker) = self.workers.get(id) {
            worker.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    pub fn prepare_recovery(
        &mut self,
        id: &str,
        bytes: u64,
        recovery: &crate::cluster::RecoveryPolicy,
    ) -> Result<()> {
        if !(recovery.operator_fenced
            || (recovery.source_volume == id && recovery.node_abandonment_accepted))
            || !recovery.rollback_accepted
        {
            return Err(error("recovery acknowledgements missing"));
        }
        let root = self.volume_path(id)?;
        let local = self.reserve(id, bytes)?;
        let next_epoch = recovery
            .writer_epoch
            .checked_add(1)
            .ok_or_else(|| error("writer epoch overflow"))?;
        if root.exists() {
            // The live exporter may own the volume lock on an idempotent CSI retry.
            let state: crate::State = serde_json::from_slice(&fs::read(root.join("state.json"))?)?;
            if state.volume_id != recovery.backend_volume_id
                || state.writer_epoch != next_epoch
                || state.size != bytes
            {
                if recovery.source_volume != id {
                    return Err(error("recovery destination identity conflicts"));
                }
                self.quarantine_writer(id)?;
            } else {
                if local.phase == "Reserved" || local.phase == "Retired" {
                    self.store.phase(id, "Formatted", "")?;
                }
                return Ok(());
            }
        }
        if !crate::cluster::valid_id(&recovery.source_volume) {
            return Err(error("invalid recovery source"));
        }
        let generation = self.root.join("replicas").join(format!(
            "{}-epoch-{}",
            recovery.source_volume, recovery.writer_epoch
        ));
        let replica = if recovery.source_volume == id || generation.exists() {
            generation
        } else {
            self.root.join("replicas").join(&recovery.source_volume)
        };
        let source = Volume::open(&replica)?;
        let state = source.state()?;
        if state.active.is_some()
            || state.volume_id != recovery.backend_volume_id
            || state.writer_epoch != recovery.writer_epoch
            || state.checkpoint_seq < recovery.minimum_checkpoint
            || state.size != bytes
        {
            return Err(error(
                "replica is not the requested complete recovery point",
            ));
        }
        let pending = root.with_extension("creating");
        if pending.exists() {
            fs::remove_dir_all(&pending)?;
        }
        source.reseed_to(&pending)?;
        {
            let target = Volume::open(&pending)?;
            target.promote(true)?;
        }
        fs::rename(&pending, &root)?;
        File::open(root.parent().unwrap())?.sync_all()?;
        self.store.phase(id, "Formatted", "")?;
        Ok(())
    }
    pub fn retire(&mut self, id: &str) -> Result<String> {
        if self
            .workers
            .get(id)
            .is_some_and(|w| !w.handle.is_finished())
        {
            return Err(error("fence attestation contradicts a live local writer"));
        }
        if let Some(volume) = self.store.get(id)? {
            if Path::new(&format!("/sys/block/nbd{}/pid", volume.device)).exists() {
                return Err(error("retired volume still has a kernel session"));
            }
            for target in self.store.publications(id)? {
                if mounted(Path::new(&target))? {
                    return Err(error("retired volume still has a published mount"));
                }
                self.store.unpublish(id, &target)?;
            }
            if !volume.staging.is_empty() && mounted(Path::new(&volume.staging))? {
                return Err(error("retired volume still has a staging mount"));
            }
            self.store.phase(id, "Retired", "")?;
        }
        Ok("Retired".into())
    }
    pub fn replication_source(&self, id: &str) -> Result<Option<PathBuf>> {
        let Some(v) = self.store.get(id)? else {
            return Ok(None);
        };
        let eligible = v.phase == "Detached"
            || (v.phase == "Staged"
                && self
                    .workers
                    .get(id)
                    .is_some_and(|w| !w.handle.is_finished()));
        let root = self.volume_path(id)?;
        if !eligible || !root.join("state.json").exists() {
            return Ok(None);
        }
        if root.join("io-health").exists() && fs::read(root.join("io-health"))? != b"0" {
            return Ok(None);
        }
        Ok(Some(root))
    }
    pub fn reconcile_volume(&mut self, id: &str, bytes: u64) -> Result<String> {
        let root = self.volume_path(id)?;
        let v = self.reserve(id, bytes)?;
        if !root.exists() {
            let pending = root.with_extension("creating");
            if pending.exists() {
                fs::remove_dir_all(&pending)?;
            }
            Volume::init(&pending, bytes)?;
            fs::rename(pending, &root)?;
            File::open(root.parent().unwrap())?.sync_all()?;
        }
        let worker_live = self
            .workers
            .get(id)
            .is_some_and(|h| !h.handle.is_finished());
        let health = if root.join("io-health").exists() {
            fs::read(root.join("io-health"))?
        } else {
            b"0".to_vec()
        };
        // 2 is the durable in-flight guard, not a failed write while its
        // exporter is still running. After exporter loss it requires recovery.
        if health != b"0" && !(health == b"2" && worker_live) {
            self.store.phase(id, "RecoveryRequired", &v.staging)?;
            return Ok("RecoveryRequired".into());
        }
        if matches!(v.phase.as_str(), "Staged" | "StagePending" | "NeedsRemount")
            && self.workers.get(id).is_none_or(|h| h.handle.is_finished())
        {
            if let Some(worker) = self.workers.remove(id) {
                match worker.handle.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => eprintln!("volume {id}: NBD exporter exited before unstage: {e}"),
                    Err(_) => eprintln!("volume {id}: NBD exporter panicked"),
                }
            }
            self.store.phase(id, "NeedsRemount", &v.staging)?;
            return Ok("NeedsRemount".into());
        }
        Ok(if v.phase == "Reserved" {
            "Allocated".into()
        } else {
            v.phase
        })
    }
    fn reap_stale_worker(&mut self, id: &str) -> Result<()> {
        if let Some(worker) = self.workers.remove(id) {
            let already_exited = worker.handle.is_finished();
            worker.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let joined = worker
                .handle
                .join()
                .map_err(|_| error("NBD worker panic"))?;
            if let Err(e) = joined {
                if already_exited {
                    eprintln!("stage {id}: reaping previously exited NBD worker: {e}");
                } else {
                    return Err(error(&e));
                }
            }
        }
        Ok(())
    }
    pub fn stage(&mut self, id: &str, bytes: u64, target: &str) -> Result<()> {
        self.stage_with_ops(id, bytes, target, &mut HostStageOps)
    }
    fn stage_with_ops(
        &mut self,
        id: &str,
        bytes: u64,
        target: &str,
        ops: &mut impl StageOps,
    ) -> Result<()> {
        let root = self.volume_path(id)?;
        let target_path = self.target(target)?;
        let mut v = self.reserve(id, bytes)?;
        if !v.staging.is_empty() && v.staging != target {
            return Err(error("volume staged at another path"));
        }
        let health_unhealthy = |root: &Path| -> Result<bool> {
            let health_path = root.join("io-health");
            Ok(health_path.exists() && fs::read(&health_path)? != b"0")
        };
        let worker_live = self
            .workers
            .get(id)
            .is_some_and(|h| !h.handle.is_finished());
        if ops.is_mounted(&target_path)? {
            let device = PathBuf::from(format!("/dev/nbd{}", v.device));
            if v.phase != "Staged" || !worker_live {
                // Clean publication records whose Pod bind mounts are already gone.
                let mut active_publications = 0usize;
                for pub_target in self.store.publications(id)? {
                    if ops.is_mounted(Path::new(&pub_target))? {
                        active_publications += 1;
                    } else {
                        self.store.unpublish(id, &pub_target)?;
                    }
                }
                let needs_recovery =
                    v.phase == "RecoveryRequired" || (!worker_live && health_unhealthy(&root)?);
                if active_publications > 0 {
                    if needs_recovery {
                        self.store.phase(id, "RecoveryRequired", target)?;
                        return Err(error("volume requires explicit data recovery"));
                    }
                    self.store.phase(id, "NeedsRemount", target)?;
                    return Err(error("stale session: unpublish and unstage before remount"));
                }
                // All publications are unmounted: safely unmount the stale staging path,
                // reap the exited NBD worker, verify io-health == 0, and remount in place
                // so same-node Pod recreation does not deadlock when kubelet skips
                // NodeUnstageVolume.
                if let Err(e) = ops.unmount(&target_path) {
                    let phase = if needs_recovery {
                        "RecoveryRequired"
                    } else {
                        "NeedsRemount"
                    };
                    self.store.phase(id, phase, target)?;
                    return Err(e);
                }
                self.reap_stale_worker(id)?;
                let deadline = Instant::now() + ops.pid_wait_timeout();
                while ops.nbd_pid_exists(v.device) && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(25));
                }
                if ops.nbd_pid_exists(v.device) {
                    let phase = if needs_recovery {
                        "RecoveryRequired"
                    } else {
                        "NeedsRemount"
                    };
                    self.store.phase(id, phase, "")?;
                    return Err(error("stale NBD kernel session has not released device"));
                }
                if v.phase == "RecoveryRequired" || health_unhealthy(&root)? {
                    self.store.phase(id, "RecoveryRequired", "")?;
                    return Err(error("volume requires explicit data recovery"));
                }
                self.store.phase(id, "Detached", "")?;
                v.phase = "Detached".into();
                v.staging.clear();
            } else {
                if !ops.device_matches(&target_path, &device)? {
                    return Err(error("staging mount has another device"));
                }
                return Ok(());
            }
        } else {
            for pub_target in self.store.publications(id)? {
                if !ops.is_mounted(Path::new(&pub_target))? {
                    self.store.unpublish(id, &pub_target)?;
                }
            }
            if !worker_live {
                self.reap_stale_worker(id)?;
                if v.phase == "RecoveryRequired" || (root.exists() && health_unhealthy(&root)?) {
                    self.store.phase(id, "RecoveryRequired", "")?;
                    return Err(error("volume requires explicit data recovery"));
                }
            }
        }
        if !root.exists() {
            let pending = root.with_extension("creating");
            if pending.exists() {
                fs::remove_dir_all(&pending)?;
            }
            Volume::init(&pending, bytes)?;
            fs::rename(pending, &root)?;
            File::open(root.parent().unwrap())?.sync_all()?;
        }
        if v.phase == "RecoveryRequired" || (!worker_live && health_unhealthy(&root)?) {
            self.store.phase(id, "RecoveryRequired", "")?;
            return Err(error("volume requires explicit data recovery"));
        }
        let device = ops.ensure_worker(self, &v)?;
        if matches!(v.phase.as_str(), "Reserved" | "Formatting") {
            self.store.phase(id, "Formatting", target)?;
            ops.format_ext4(&device)?;
            self.store.phase(id, "Formatted", target)?;
            v.phase = "Formatted".into();
        }
        if v.phase == "RecoveryRequired" {
            return Err(error("volume requires explicit data recovery"));
        }
        // Persist the ownership intent before mounting; a crash cannot leave an
        // untracked mount or cause a later retry to format it again.
        self.store.phase(id, "StagePending", target)?;
        ops.mount_ext4(&device, &target_path)?;
        self.store.phase(id, "Staged", target)?;
        Ok(())
    }
    pub fn needs_in_place_remount(&self, id: &str, staging: &str) -> Result<bool> {
        if staging.is_empty() {
            return Ok(false);
        }
        let Some(v) = self.store.get(id)? else {
            return Ok(false);
        };
        let worker_live = self
            .workers
            .get(id)
            .is_some_and(|h| !h.handle.is_finished());
        Ok(!worker_live
            && v.staging == staging
            && matches!(v.phase.as_str(), "NeedsRemount" | "Staged" | "StagePending"))
    }
    pub fn publish(&mut self, id: &str, staging: &str, target: &str, readonly: bool) -> Result<()> {
        let s = self.target(staging)?;
        let t = self.target(target)?;
        let v = self
            .store
            .get(id)?
            .ok_or_else(|| error("volume not staged"))?;
        if v.phase != "Staged"
            || v.staging != staging
            || !mounted(&s)?
            || self.workers.get(id).is_none_or(|h| h.handle.is_finished())
        {
            return Err(error("volume is not staged here"));
        }
        self.store.publish(id, target, readonly)?;
        if mounted(&t)? {
            if fs::metadata(&s)?.dev() != fs::metadata(&t)?.dev() {
                return Err(error("publish target device mismatch"));
            }
        } else {
            mount(&s, &t, None, libc::MS_BIND)?;
        }
        // A prior attempt may have bound the target but failed remounting it.
        // Retry must finish enforcing readonly before acknowledging publication.
        if readonly {
            mount(
                &s,
                &t,
                None,
                libc::MS_BIND
                    | libc::MS_REMOUNT
                    | libc::MS_RDONLY
                    | libc::MS_NODEV
                    | libc::MS_NOSUID,
            )?;
        }
        Ok(())
    }
    pub fn unpublish(&mut self, id: &str, target: &str) -> Result<()> {
        let t = self.target(target)?;
        if self.store.publications(id)?.iter().any(|p| p == target) {
            unmount(&t)?;
            self.store.unpublish(id, target)?;
        } else if mounted(&t)? {
            return Err(error("refusing to unmount unowned target"));
        }
        Ok(())
    }
    pub fn unstage(&mut self, id: &str, target: &str) -> Result<()> {
        let t = self.target(target)?;
        let Some(v) = self.store.get(id)? else {
            return Ok(());
        };
        if !v.staging.is_empty() && v.staging != target {
            return Err(error("staging target mismatch"));
        }
        if !self.store.publications(id)?.is_empty() {
            return Err(error("volume still published"));
        }
        unmount(&t)?;
        if let Some(worker) = self.workers.remove(id) {
            let already_exited = worker.handle.is_finished();
            worker.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let joined = worker
                .handle
                .join()
                .map_err(|_| error("NBD worker panic"))?;
            if let Err(e) = joined {
                if already_exited {
                    eprintln!("unstage {id}: reaping previously exited NBD worker: {e}");
                } else {
                    return Err(error(&e));
                }
            }
        }
        let pid = PathBuf::from(format!("/sys/block/nbd{}/pid", v.device));
        let deadline = Instant::now() + Duration::from_secs(2);
        while pid.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(25));
        }
        let health_path = self.volume_path(id)?.join("io-health");
        let phase = if health_path.exists() && fs::read(&health_path)? != b"0" {
            "RecoveryRequired"
        } else {
            "Detached"
        };
        self.store.phase(id, phase, "")?;
        Ok(())
    }
    pub fn delete(&mut self, id: &str) -> Result<()> {
        let path = self.volume_path(id)?;
        if let Some(v) = self.store.get(id)? {
            if !v.staging.is_empty()
                || !self.store.publications(id)?.is_empty()
                || self.workers.contains_key(id)
            {
                return Err(error("volume still in use"));
            }
            self.store.phase(id, "Deleting", "")?;
        }
        if path.exists() {
            fs::remove_dir_all(path)?;
            File::open(self.root.join("volumes"))?.sync_all()?;
        }
        self.store.delete(id)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn live_inflight_write_is_not_a_persistent_failure() -> Result<()> {
        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let mut agent = Agent::open(&t.path().join("agent"), "node-a", &kubelet)?;
        let id = "vol-health";
        agent.store.reserve(&LocalVolume {
            id: id.into(),
            bytes: 8 << 20,
            device: 0,
            phase: "Staged".into(),
            staging: String::new(),
        })?;
        let root = agent.volume_path(id)?;
        drop(Volume::init(&root, 8 << 20)?);
        let (tx, rx) = std::sync::mpsc::channel();
        agent.workers.insert(
            id.into(),
            Worker {
                handle: thread::spawn(move || {
                    let _ = rx.recv();
                    Ok(())
                }),
                stop: Default::default(),
            },
        );
        fs::write(root.join("io-health"), b"2")?;
        assert_eq!(agent.reconcile_volume(id, 8 << 20)?, "Staged");
        assert_eq!(agent.store.get(id)?.unwrap().phase, "Staged");
        fs::write(root.join("io-health"), b"1")?;
        assert_eq!(agent.reconcile_volume(id, 8 << 20)?, "RecoveryRequired");
        tx.send(())?;
        agent
            .workers
            .remove(id)
            .unwrap()
            .handle
            .join()
            .unwrap()
            .unwrap();
        agent.store.phase(id, "Staged", "")?;
        fs::write(root.join("io-health"), b"2")?;
        assert_eq!(agent.reconcile_volume(id, 8 << 20)?, "RecoveryRequired");
        agent.store.phase(id, "Staged", "")?;
        fs::write(root.join("io-health"), b"0")?;
        assert_eq!(agent.reconcile_volume(id, 8 << 20)?, "NeedsRemount");
        Ok(())
    }
    #[test]
    fn unstage_reaps_previously_exited_worker_and_preserves_recovery_required() -> Result<()> {
        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let mut agent = Agent::open(&t.path().join("agent"), "node-a", &kubelet)?;
        let staging = kubelet.join("plugins/vol-exited/globalmount");
        let staging_str = staging.to_str().unwrap().to_owned();
        let id = "vol-exited";
        agent.store.reserve(&LocalVolume {
            id: id.into(),
            bytes: 8 << 20,
            device: 62,
            phase: "NeedsRemount".into(),
            staging: staging_str.clone(),
        })?;
        let root = agent.volume_path(id)?;
        drop(Volume::init(&root, 8 << 20)?);
        fs::write(root.join("io-health"), b"0")?;
        let handle = thread::spawn(|| Err("writer lease expired; exporter self-fenced".into()));
        while !handle.is_finished() {
            thread::sleep(Duration::from_millis(5));
        }
        agent.workers.insert(
            id.into(),
            Worker {
                handle,
                stop: Default::default(),
            },
        );
        agent.unstage(id, &staging_str)?;
        assert_eq!(agent.store.get(id)?.unwrap().phase, "Detached");
        assert!(agent.store.get(id)?.unwrap().staging.is_empty());

        // When io-health records a backend failure, unstage must preserve RecoveryRequired.
        agent.store.phase(id, "RecoveryRequired", &staging_str)?;
        fs::write(root.join("io-health"), b"1")?;
        let handle = thread::spawn(|| Err("backend mutation failed; recovery required".into()));
        while !handle.is_finished() {
            thread::sleep(Duration::from_millis(5));
        }
        agent.workers.insert(
            id.into(),
            Worker {
                handle,
                stop: Default::default(),
            },
        );
        agent.unstage(id, &staging_str)?;
        assert_eq!(agent.store.get(id)?.unwrap().phase, "RecoveryRequired");
        assert!(agent.store.get(id)?.unwrap().staging.is_empty());
        Ok(())
    }
    #[test]
    fn stage_recovers_needs_remount_when_publications_reach_zero_and_blocks_recovery_required()
    -> Result<()> {
        use std::collections::HashSet;
        struct FakeStageOps {
            mounted_paths: HashSet<PathBuf>,
            unmounted: Vec<PathBuf>,
            mounted_ext4: Vec<PathBuf>,
            formatted: usize,
            workers_started: usize,
            pid_polls_remaining: usize,
        }
        impl StageOps for FakeStageOps {
            fn is_mounted(&mut self, path: &Path) -> Result<bool> {
                Ok(self.mounted_paths.contains(path))
            }
            fn unmount(&mut self, path: &Path) -> Result<()> {
                self.mounted_paths.remove(path);
                self.unmounted.push(path.to_path_buf());
                Ok(())
            }
            fn device_matches(&mut self, _target: &Path, _device: &Path) -> Result<bool> {
                Ok(true)
            }
            fn nbd_pid_exists(&mut self, _device: u32) -> bool {
                if self.pid_polls_remaining > 0 {
                    self.pid_polls_remaining -= 1;
                    true
                } else {
                    false
                }
            }
            fn ensure_worker(&mut self, agent: &mut Agent, v: &LocalVolume) -> Result<PathBuf> {
                self.workers_started += 1;
                let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let flag = stop.clone();
                let handle = thread::spawn(move || {
                    while !flag.load(std::sync::atomic::Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Ok(())
                });
                agent.workers.insert(v.id.clone(), Worker { handle, stop });
                Ok(PathBuf::from(format!("/dev/nbd{}", v.device)))
            }
            fn format_ext4(&mut self, _device: &Path) -> Result<()> {
                self.formatted += 1;
                Ok(())
            }
            fn mount_ext4(&mut self, _device: &Path, target: &Path) -> Result<()> {
                self.mounted_paths.insert(target.to_path_buf());
                self.mounted_ext4.push(target.to_path_buf());
                Ok(())
            }
            fn pid_wait_timeout(&self) -> Duration {
                Duration::from_secs(1)
            }
        }

        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let mut agent = Agent::open(&t.path().join("agent"), "node-a", &kubelet)?;
        let staging = kubelet.join("plugins/vol-remount/globalmount");
        let staging_str = staging.to_str().unwrap().to_owned();
        let live_pub = kubelet.join("pods/live/volumes/vol-remount/mount");
        let stale_pub = kubelet.join("pods/stale/volumes/vol-remount/mount");
        let id = "vol-remount";
        agent.store.reserve(&LocalVolume {
            id: id.into(),
            bytes: 8 << 20,
            device: 61,
            phase: "Staged".into(),
            staging: staging_str.clone(),
        })?;
        agent.store.publish(id, live_pub.to_str().unwrap(), false)?;
        agent
            .store
            .publish(id, stale_pub.to_str().unwrap(), false)?;
        let root = agent.volume_path(id)?;
        drop(Volume::init(&root, 8 << 20)?);
        fs::write(root.join("io-health"), b"0")?;

        // Exited NBD worker leaves staging mounted with 1 active + 1 stale publication.
        let dead = thread::spawn(|| Err("writer lease expired; exporter self-fenced".into()));
        while !dead.is_finished() {
            thread::sleep(Duration::from_millis(5));
        }
        agent.workers.insert(
            id.into(),
            Worker {
                handle: dead,
                stop: Default::default(),
            },
        );
        let mut ops = FakeStageOps {
            mounted_paths: HashSet::from([staging.clone(), live_pub.clone()]),
            unmounted: vec![],
            mounted_ext4: vec![],
            formatted: 0,
            workers_started: 0,
            pid_polls_remaining: 2,
        };
        let err = agent
            .stage_with_ops(id, 8 << 20, &staging_str, &mut ops)
            .unwrap_err();
        assert!(err.to_string().contains("stale session"), "{err}");
        assert_eq!(agent.store.get(id)?.unwrap().phase, "NeedsRemount");
        // Stale unmounted publication was pruned; active mounted one remains.
        assert_eq!(
            agent.store.publications(id)?,
            vec![live_pub.to_str().unwrap().to_owned()]
        );
        assert!(ops.unmounted.is_empty());
        assert_eq!(ops.workers_started, 0);

        // Once kubelet unpublishes the last Pod (skipping NodeUnstageVolume),
        // stage safely tears down the stale mount, waits for nbd pid, checks io-health==0,
        // and remounts ext4 without reformatting.
        ops.mounted_paths.remove(&live_pub);
        agent.stage_with_ops(id, 8 << 20, &staging_str, &mut ops)?;
        assert_eq!(agent.store.get(id)?.unwrap().phase, "Staged");
        assert!(agent.store.publications(id)?.is_empty());
        assert_eq!(ops.unmounted, vec![staging.clone()]);
        assert_eq!(ops.mounted_ext4, vec![staging.clone()]);
        assert_eq!(ops.workers_started, 1);
        assert_eq!(
            ops.formatted, 0,
            "remount must never reformat existing data"
        );

        // Stop the fake live worker and simulate a backend write failure (io-health=1):
        // stage must unmount stale staging, mark RecoveryRequired, and refuse to remount.
        if let Some(w) = agent.workers.remove(id) {
            w.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = w.handle.join();
        }
        fs::write(root.join("io-health"), b"1")?;
        let err = agent
            .stage_with_ops(id, 8 << 20, &staging_str, &mut ops)
            .unwrap_err();
        assert!(err.to_string().contains("explicit data recovery"), "{err}");
        assert_eq!(agent.store.get(id)?.unwrap().phase, "RecoveryRequired");
        assert_eq!(
            ops.workers_started, 1,
            "must not start worker when unhealthy"
        );
        Ok(())
    }
    #[test]
    fn needs_in_place_remount_guards_phase_worker_and_staging_path() -> Result<()> {
        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let mut agent = Agent::open(&t.path().join("agent"), "node-a", &kubelet)?;
        let staging = kubelet.join("plugins/vol-pub/globalmount");
        let staging_str = staging.to_str().unwrap().to_owned();
        let other_staging = kubelet.join("plugins/vol-pub/other");
        let other_str = other_staging.to_str().unwrap().to_owned();
        let id = "vol-pub";
        agent.store.reserve(&LocalVolume {
            id: id.into(),
            bytes: 8 << 20,
            device: 62,
            phase: "NeedsRemount".into(),
            staging: staging_str.clone(),
        })?;
        assert!(agent.needs_in_place_remount(id, &staging_str)?);
        assert!(!agent.needs_in_place_remount(id, "")?);
        assert!(!agent.needs_in_place_remount(id, &other_str)?);

        // Live worker means the volume is already staged; do not re-stage.
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let handle = thread::spawn(move || {
            while !flag.load(std::sync::atomic::Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        });
        agent.workers.insert(id.into(), Worker { handle, stop });
        assert!(!agent.needs_in_place_remount(id, &staging_str)?);
        if let Some(w) = agent.workers.remove(id) {
            w.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = w.handle.join();
        }

        for (phase, expected) in [
            ("Staged", true),
            ("StagePending", true),
            ("NeedsRemount", true),
            ("RecoveryRequired", false),
            ("Detached", false),
            ("Reserved", false),
        ] {
            agent.store.phase(id, phase, &staging_str)?;
            assert_eq!(
                agent.needs_in_place_remount(id, &staging_str)?,
                expected,
                "phase={phase}"
            );
        }
        Ok(())
    }
    #[test]
    fn target_validation_and_agent_ownership() -> Result<()> {
        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let root = t.path().join("agent");
        let agent = Agent::open(&root, "node-a", &kubelet)?;
        assert!(Agent::open(&root, "node-a", &kubelet).is_err());
        assert!(agent.volume_path("../outside").is_err());
        assert!(agent.target("/tmp/unknown").is_err());
        std::os::unix::fs::symlink(t.path(), kubelet.join("escape"))?;
        assert!(
            agent
                .target(kubelet.join("escape/target").to_str().unwrap())
                .is_err()
        );
        assert!(
            agent
                .target(kubelet.join("plugins/owned").to_str().unwrap())
                .is_ok()
        );
        Ok(())
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    #[tokio::test(flavor = "current_thread")]
    async fn replica_recovery_is_idempotent_and_never_reformats_recovered_data() -> Result<()> {
        let t = tempfile::tempdir()?;
        let root = t.path().join("agent");
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let mut agent = Agent::open(&root, "target", &kubelet)?;
        fs::create_dir_all(root.join("replicas"))?;
        let source = Volume::init(&root.join("replicas/vol-old"), 8 << 20)?;
        source.write(0, &[42; 512]).await?;
        let state = source.snapshot()?;
        source.demote(true)?;
        drop(source);
        // Reserve metadata directly: this unit test uses no kernel NBD device.
        agent.store.reserve(&LocalVolume {
            id: "vol-new".into(),
            bytes: 8 << 20,
            device: 0,
            phase: "Reserved".into(),
            staging: String::new(),
        })?;
        let policy = crate::cluster::RecoveryPolicy {
            source_volume: "vol-old".into(),
            source_uid: "uid".into(),
            minimum_checkpoint: state.checkpoint_seq,
            writer_epoch: state.writer_epoch,
            backend_volume_id: state.volume_id,
            operator_fenced: true,
            node_abandonment_accepted: false,
            rollback_accepted: true,
            target_node: "node-b".into(),
            target_epoch: 2,
            fence_lease_resource_version: "rv-1".into(),
        };
        agent.prepare_recovery("vol-new", 8 << 20, &policy)?;
        assert_eq!(agent.store.get("vol-new")?.unwrap().phase, "Formatted");
        let v = Volume::open(&agent.volume_path("vol-new")?)?;
        assert_eq!(v.read(0, 512).await?, vec![42; 512]);
        assert_eq!(v.state()?.writer_epoch, policy.writer_epoch + 1);
        v.write(512, &[77; 512]).await?;
        drop(v);
        agent.prepare_recovery("vol-new", 8 << 20, &policy)?;
        let v = Volume::open(&agent.volume_path("vol-new")?)?;
        assert_eq!(v.read(512, 512).await?, vec![77; 512]);
        assert_eq!(v.state()?.writer_epoch, policy.writer_epoch + 1);
        drop(v);
        let mut wrong = policy;
        wrong.backend_volume_id = "different-volume".into();
        assert!(agent.prepare_recovery("vol-new", 8 << 20, &wrong).is_err());
        Ok(())
    }
}

#[cfg(test)]
mod same_handle_tests {
    use super::*;
    #[tokio::test(flavor = "current_thread")]
    async fn same_handle_promotes_rebuilds_and_quarantines_stale_branch_on_second_takeover()
    -> Result<()> {
        let t = tempfile::tempdir()?;
        let kubelet = t.path().join("kubelet");
        fs::create_dir(&kubelet)?;
        let mut a = Agent::open(&t.path().join("a"), "a", &kubelet)?;
        let mut b = Agent::open(&t.path().join("b"), "b", &kubelet)?;
        let id = "vol-stable";
        for agent in [&mut a, &mut b] {
            agent.store.reserve(&LocalVolume {
                id: id.into(),
                bytes: 8 << 20,
                device: 63,
                phase: "Reserved".into(),
                staging: String::new(),
            })?;
        }
        let primary = Volume::init(&a.volume_path(id)?, 8 << 20)?;
        primary.write(0, &[11; 512]).await?;
        let cp = primary.rolling_begin(8).await?;
        let follower = b.root.join(format!("replicas/{id}-epoch-1"));
        primary.rolling_sync_to(&follower, None)?;
        primary.write(0, &[99; 512]).await?; // never sent; must never be merged back
        drop(primary);
        fs::write(a.volume_path(id)?.join("io-health"), b"2")?;
        let mut transaction = crate::cluster::RecoveryPolicy {
            source_volume: id.into(),
            source_uid: "uid".into(),
            minimum_checkpoint: cp.checkpoint_seq,
            writer_epoch: 1,
            backend_volume_id: cp.volume_id,
            operator_fenced: false,
            node_abandonment_accepted: true,
            rollback_accepted: true,
            target_node: "b".into(),
            target_epoch: 2,
            fence_lease_resource_version: "lease-rv".into(),
        };
        b.prepare_recovery(id, 8 << 20, &transaction)?;
        b.prepare_recovery(id, 8 << 20, &transaction)?;
        let promoted = Volume::open(&b.volume_path(id)?)?;
        assert_eq!(promoted.read(0, 512).await?, vec![11; 512]);
        assert_eq!(promoted.state()?.writer_epoch, 2);
        promoted.write(512, &[22; 512]).await?;
        let cp = promoted.rolling_begin(8).await?;
        let rebuilt = a.root.join(format!("replicas/{id}-epoch-2"));
        promoted.rolling_sync_to(&rebuilt, None)?;
        drop(promoted);
        transaction.writer_epoch = 2;
        transaction.target_epoch = 3;
        transaction.target_node = "a".into();
        transaction.minimum_checkpoint = cp.checkpoint_seq;
        a.prepare_recovery(id, 8 << 20, &transaction)?;
        let current = Volume::open(&a.volume_path(id)?)?;
        assert_eq!(current.state()?.writer_epoch, 3);
        assert_eq!(current.read(0, 512).await?, vec![11; 512]);
        assert_eq!(current.read(512, 512).await?, vec![22; 512]);
        let stale = a
            .volume_path(id)?
            .with_file_name(format!("{id}.retired-epoch-1"));
        assert_eq!(fs::read(stale.join("io-health"))?, b"2");
        assert!(Volume::open(&stale).is_err());
        // The uncertain branch is retained, not silently repaired or replayed.
        let stale_state: crate::State =
            serde_json::from_slice(&fs::read(stale.join("state.json"))?)?;
        assert_eq!(stale_state.writer_epoch, 1);
        drop(current);
        drop(a);
        let mut restarted = Agent::open(&t.path().join("a"), "a", &kubelet)?;
        restarted.prepare_recovery(id, 8 << 20, &transaction)?;
        assert_eq!(
            Volume::open(&restarted.volume_path(id)?)?
                .state()?
                .writer_epoch,
            3
        );
        Ok(())
    }
}
