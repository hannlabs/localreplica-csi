//! Monotonic self-fencing deadline for a locally exported writer.
//!
//! The deadline uses CLOCK_BOOTTIME so it advances across host suspend. A writer
//! must receive an API-backed renewal before the deadline; otherwise its NBD
//! exporter fails closed. Local deadlines are cooperative: they cannot isolate
//! a paused kernel or an in-flight storage operation.
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

#[derive(Debug)]
pub struct WriterLease {
    deadline_ns: AtomicU64,
}

impl WriterLease {
    pub fn new(duration: Duration) -> Self {
        let lease = Self {
            deadline_ns: AtomicU64::new(0),
        };
        lease.renew(duration);
        lease
    }

    /// Extend this process-local lease only after the Kubernetes Lease update
    /// has been accepted by the API server.
    pub fn renew(&self, duration: Duration) {
        let now = boottime_ns();
        let ttl = duration.as_nanos().min(u64::MAX as u128) as u64;
        self.renew_until(now.saturating_add(ttl));
    }

    /// Monotonically extend the local deadline so out-of-order concurrent
    /// renewals cannot shorten a newer deadline.
    pub fn renew_until(&self, deadline: u64) {
        self.deadline_ns.fetch_max(deadline, Ordering::AcqRel);
    }

    pub fn expire(&self) {
        self.deadline_ns.store(0, Ordering::Release);
    }

    pub fn valid(&self) -> bool {
        boottime_ns() < self.deadline_ns.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn deadline(&self) -> u64 {
        self.deadline_ns.load(Ordering::Acquire)
    }
}

struct LeaseEntry {
    epoch: u64,
    lease: Arc<WriterLease>,
}

/// Lock-free-I/O registry shared between the node agent and background writer
/// lease renewal so lease updates never queue behind slow volume operations.
#[derive(Clone, Default)]
pub struct WriterLeaseRegistry {
    entries: Arc<Mutex<HashMap<String, LeaseEntry>>>,
}

impl WriterLeaseRegistry {
    pub fn renew(&self, id: &str, epoch: u64, deadline: u64) -> crate::Result<()> {
        if !crate::cluster::valid_id(id) || boottime_ns() >= deadline {
            return Err(crate::error("invalid or expired writer deadline"));
        }
        let mut map = self
            .entries
            .lock()
            .map_err(|_| crate::error("writer lease registry poisoned"))?;
        match map.get_mut(id) {
            Some(entry) if entry.epoch == epoch => {
                entry.lease.renew_until(deadline);
            }
            Some(entry) if entry.epoch < epoch => {
                entry.lease.expire();
                let next = Arc::new(WriterLease::new(Duration::ZERO));
                next.renew_until(deadline);
                entry.epoch = epoch;
                entry.lease = next;
            }
            Some(_) => {
                return Err(crate::error("stale writer epoch renewal rejected"));
            }
            None => {
                let lease = Arc::new(WriterLease::new(Duration::ZERO));
                lease.renew_until(deadline);
                map.insert(id.into(), LeaseEntry { epoch, lease });
            }
        }
        Ok(())
    }

    pub fn get(&self, id: &str) -> Option<Arc<WriterLease>> {
        self.entries
            .lock()
            .ok()?
            .get(id)
            .map(|entry| entry.lease.clone())
    }

    pub fn fence(&self, id: &str) {
        if let Ok(mut map) = self.entries.lock()
            && let Some(entry) = map.remove(id)
        {
            entry.lease.expire();
        }
    }

    pub fn fence_epoch(&self, id: &str, epoch: u64) {
        if let Ok(mut map) = self.entries.lock()
            && map.get(id).is_some_and(|entry| entry.epoch <= epoch)
            && let Some(entry) = map.remove(id)
        {
            entry.lease.expire();
        }
    }
}

pub fn boottime_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is writable and CLOCK_BOOTTIME requires no additional args.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) };
    assert_eq!(rc, 0, "CLOCK_BOOTTIME is required for writer fencing");
    (ts.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(ts.tv_nsec as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expires_and_only_successful_renewal_extends_deadline() {
        let lease = WriterLease::new(Duration::from_millis(40));
        assert!(lease.valid());
        let before = lease.deadline();
        std::thread::sleep(Duration::from_millis(20));
        lease.renew(Duration::from_millis(80));
        assert!(lease.valid());
        assert!(lease.deadline() > before);
        std::thread::sleep(Duration::from_millis(90));
        assert!(!lease.valid());
    }

    #[test]
    fn renew_until_is_monotonic_and_registry_isolates_epochs() {
        let lease = WriterLease::new(Duration::from_millis(100));
        let later = lease.deadline().saturating_add(500_000_000);
        let earlier = lease.deadline().saturating_add(100_000_000);
        lease.renew_until(later);
        lease.renew_until(earlier);
        assert_eq!(lease.deadline(), later);

        let registry = WriterLeaseRegistry::default();
        let d1 = boottime_ns().saturating_add(5_000_000_000);
        registry.renew("vol-a", 1, d1).unwrap();
        let l1 = registry.get("vol-a").unwrap();
        assert!(l1.valid());

        let d2 = boottime_ns().saturating_add(6_000_000_000);
        registry.renew("vol-a", 2, d2).unwrap();
        assert!(!l1.valid(), "epoch advance must expire prior worker lease");
        let l2 = registry.get("vol-a").unwrap();
        assert!(l2.valid());
        assert!(registry.renew("vol-a", 1, d2).is_err());

        registry.fence_epoch("vol-a", 1);
        assert!(
            l2.valid(),
            "fencing older epoch must not expire newer epoch"
        );
        registry.fence_epoch("vol-a", 2);
        assert!(!l2.valid());
        assert!(registry.get("vol-a").is_none());
    }
}
