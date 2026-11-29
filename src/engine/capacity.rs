//! Capacity follows the PVC. Limits below are representation checks, not policy quotas.
use crate::{Result, error};
use std::{ffi::CString, path::Path};
const CLUSTER: u64 = 65536;
pub fn validate(size: u64) -> Result<()> {
    if size == 0 || !size.is_multiple_of(512) || size > i64::MAX as u64 {
        return Err(error(
            "capacity must be positive, 512-byte aligned and representable by signed file offsets",
        ));
    }
    // QCOW2 l1_size is u32; each L1 entry covers 512 MiB with 64 KiB clusters.
    let entries = size.div_ceil(CLUSTER * (CLUSTER / 8));
    if entries > u32::MAX as u64 {
        return Err(error("capacity exceeds QCOW2 L1 addressing"));
    }
    // The formatter initializes one refcount block for all initial metadata.
    let (table, _, l1) = qcow2_rs::meta::Qcow2Header::calculate_meta_params(size, 16, 4, 512);
    if 2u64 + u64::from(table.1) + u64::from(l1.1) > CLUSTER / 2 {
        return Err(error(
            "initial metadata exceeds formatter refcount addressing",
        ));
    }
    Ok(())
}
pub fn requested(required: i64, limit: i64) -> Result<u64> {
    if required < 0 || limit < 0 {
        return Err(error("negative CSI capacity"));
    }
    let size = (required.max(512) as u64)
        .checked_add(511)
        .ok_or_else(|| error("capacity overflow"))?
        / 512
        * 512;
    validate(size)?;
    if limit > 0 && size > limit as u64 {
        return Err(error("aligned capacity exceeds CSI limit_bytes"));
    }
    Ok(size)
}
pub fn available(path: &Path) -> Result<u64> {
    let p = CString::new(path.as_os_str().as_encoded_bytes())?;
    let mut value = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: valid pathname and writable output storage; read only on success.
    if unsafe { libc::statvfs(p.as_ptr(), value.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: initialized by successful statvfs.
    let value = unsafe { value.assume_init() };
    value
        .f_bavail
        .checked_mul(value.f_frsize)
        .ok_or_else(|| error("available-space overflow"))
}
pub fn ensure(path: &Path, needed: u64) -> Result<()> {
    // Leave journal/directory headroom; this is not a per-volume capacity limit.
    let total = needed
        .checked_add(16 << 20)
        .ok_or_else(|| error("space requirement overflow"))?;
    if available(path)? < total {
        crate::metrics::increment("localreplica_space_rejections_total", 1);
        return Err(std::io::Error::from_raw_os_error(libc::ENOSPC).into());
    }
    Ok(())
}

// Process-wide filesystem budgets shared by all volume workers. Files already
// allocated are deducted from the promise: statvfs has already charged them.
use std::{
    collections::HashMap,
    fs::File,
    os::unix::fs::MetadataExt,
    sync::{Mutex, OnceLock},
};
#[derive(Default)]
struct Reservations {
    next: u64,
    entries: HashMap<u64, Entry>,
}
struct Entry {
    device: u64,
    budget: u64,
    files: Vec<(File, u64)>,
}
static RESERVATIONS: OnceLock<Mutex<Reservations>> = OnceLock::new();
fn reservations() -> &'static Mutex<Reservations> {
    RESERVATIONS.get_or_init(Default::default)
}
impl Entry {
    fn remaining(&self) -> Result<u64> {
        let mut allocated = 0u64;
        for (file, baseline) in &self.files {
            allocated = allocated
                .checked_add(
                    file.metadata()?
                        .blocks()
                        .saturating_mul(512)
                        .saturating_sub(*baseline),
                )
                .ok_or_else(|| error("allocation accounting overflow"))?;
        }
        Ok(self.budget.saturating_sub(allocated))
    }
}
/// Reservation lifetime covers the temporary output construction. On restart
/// there are no active writers; retried tasks reserve their remaining work anew.
pub struct Reservation {
    id: u64,
    path: std::path::PathBuf,
}
impl Reservation {
    pub fn acquire(path: &Path, budget: u64) -> Result<Self> {
        let device = std::fs::metadata(path)?.dev();
        let mut pool = reservations()
            .lock()
            .map_err(|_| error("space accounting poisoned"))?;
        let promised = pool
            .entries
            .values()
            .filter(|e| e.device == device)
            .try_fold(0u64, |total, e| {
                total
                    .checked_add(e.remaining()?)
                    .ok_or_else(|| error("space accounting overflow"))
            })?;
        let needed = promised
            .checked_add(budget)
            .ok_or_else(|| error("space reservation overflow"))?;
        ensure(path, needed)?;
        let id = pool.next;
        pool.next = pool
            .next
            .checked_add(1)
            .ok_or_else(|| error("reservation identity overflow"))?;
        pool.entries.insert(
            id,
            Entry {
                device,
                budget,
                files: Vec::new(),
            },
        );
        Ok(Self {
            id,
            path: path.into(),
        })
    }
    /// Register before writing. Keep an open handle so rename cannot make the
    /// reservation forget already allocated blocks.
    pub fn track(&self, file: &File) -> Result<()> {
        let metadata = file.metadata()?;
        let baseline = metadata.blocks().saturating_mul(512);
        let clone = file.try_clone()?;
        let mut pool = reservations()
            .lock()
            .map_err(|_| error("space accounting poisoned"))?;
        let entry = pool
            .entries
            .get_mut(&self.id)
            .ok_or_else(|| error("reservation missing"))?;
        if metadata.dev() != entry.device {
            return Err(error("reservation output is on another filesystem"));
        }
        if entry.files.iter().any(|(f, _)| {
            f.metadata()
                .is_ok_and(|m| m.dev() == metadata.dev() && m.ino() == metadata.ino())
        }) {
            return Err(error("output already tracked"));
        }
        entry.files.push((clone, baseline));
        Ok(())
    }
    /// Recheck against unrelated writes, which cannot be excluded by an
    /// application-level budget. ENOSPC is still a normal fail-closed outcome.
    pub fn check(&self) -> Result<()> {
        let pool = reservations()
            .lock()
            .map_err(|_| error("space accounting poisoned"))?;
        let own = pool
            .entries
            .get(&self.id)
            .ok_or_else(|| error("reservation missing"))?;
        let needed = pool
            .entries
            .values()
            .filter(|e| e.device == own.device)
            .try_fold(0u64, |total, e| {
                total
                    .checked_add(e.remaining()?)
                    .ok_or_else(|| error("space accounting overflow"))
            })?;
        ensure(&self.path, needed)
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut pool) = reservations().lock() {
            pool.entries.remove(&self.id);
        }
    }
}

/// Outstanding unallocated promises on the filesystem containing path.
pub fn reserved(path: &Path) -> Result<u64> {
    let device = std::fs::metadata(path)?.dev();
    let pool = reservations()
        .lock()
        .map_err(|_| error("space accounting poisoned"))?;
    pool.entries
        .values()
        .filter(|e| e.device == device)
        .try_fold(0u64, |n, e| {
            n.checked_add(e.remaining()?)
                .ok_or_else(|| error("space accounting overflow"))
        })
}
pub fn filesystem(path: &Path) -> Result<(u64, u64, u64, u64)> {
    let p = CString::new(path.as_os_str().as_encoded_bytes())?;
    let mut value = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: valid pathname and writable output; inspected only on success.
    if unsafe { libc::statvfs(p.as_ptr(), value.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: initialized by successful statvfs.
    let v = unsafe { value.assume_init() };
    Ok((
        v.f_bavail.saturating_mul(v.f_frsize),
        v.f_blocks.saturating_mul(v.f_frsize),
        v.f_favail,
        v.f_files,
    ))
}

#[cfg(test)]
mod reservation_tests {
    use super::*;
    static TEST_LOCK: Mutex<()> = Mutex::new(());
    use std::io::Write;
    #[test]
    fn competing_directories_share_budget_and_release_on_drop() -> Result<()> {
        let _guard = TEST_LOCK.lock().unwrap();
        let t = tempfile::tempdir()?;
        let a = t.path().join("a");
        let b = t.path().join("b");
        std::fs::create_dir(&a)?;
        std::fs::create_dir(&b)?;
        // Promise all but 32 MiB without allocating a giant test file.
        let budget = available(&a)?
            .checked_sub(32 << 20)
            .ok_or_else(|| error("test filesystem too small"))?;
        let first = Reservation::acquire(&a, budget)?;
        let worker = std::thread::spawn(move || Reservation::acquire(&b, 32 << 20).is_err());
        assert!(worker.join().unwrap());
        drop(first);
        Reservation::acquire(&a, 32 << 20)?;
        Ok(())
    }
    #[test]
    fn allocated_blocks_reduce_promises_and_survive_rename() -> Result<()> {
        let _guard = TEST_LOCK.lock().unwrap();
        let t = tempfile::tempdir()?;
        let path = t.path().join("partial");
        let mut file = File::create(&path)?;
        let r = Reservation::acquire(t.path(), 4 << 20)?;
        r.track(&file)?;
        file.write_all(&vec![7; 1 << 20])?;
        file.sync_all()?;
        std::fs::rename(&path, t.path().join("published"))?;
        let pool = reservations().lock().unwrap();
        let e = &pool.entries[&r.id];
        assert!(e.remaining()? <= 3 << 20);
        drop(pool);
        r.check()?;
        assert!(r.track(&file).is_err());
        Ok(())
    }
}
