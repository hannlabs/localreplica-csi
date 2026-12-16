//! Monotonic self-fencing deadline for a locally exported writer.
//!
//! The deadline uses CLOCK_BOOTTIME so it advances across host suspend. A writer
//! must receive an API-backed renewal before the deadline; otherwise its NBD
//! exporter fails closed. Local deadlines are cooperative: they cannot isolate
//! a paused kernel or an in-flight storage operation.
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

#[derive(Debug)]
pub struct WriterLease {
    deadline_ns: AtomicU64,
    fenced: AtomicBool,
}

impl WriterLease {
    pub fn new(duration: Duration) -> Self {
        let lease = Self {
            deadline_ns: AtomicU64::new(0),
            fenced: AtomicBool::new(false),
        };
        lease.renew(duration);
        lease
    }

    /// Extend this process-local lease only after the Kubernetes Lease update
    /// has been accepted by the API server. A fenced lease can never be renewed.
    pub fn renew(&self, duration: Duration) {
        if self.fenced() {
            return;
        }
        let now = boottime_ns();
        let ttl = duration.as_nanos().min(u64::MAX as u128) as u64;
        self.renew_until(now.saturating_add(ttl));
    }

    /// Monotonically extend the local deadline so out-of-order concurrent
    /// renewals cannot shorten a newer deadline.
    pub fn renew_until(&self, deadline: u64) {
        if self.fenced() {
            return;
        }
        self.deadline_ns.fetch_max(deadline, Ordering::AcqRel);
        // Re-check fenced in case fence() raced with fetch_max.
        if self.fenced.load(Ordering::Acquire) {
            self.deadline_ns.store(0, Ordering::Release);
        }
    }

    /// Mark the local deadline as elapsed without recording an explicit fence.
    /// The exporter suspends I/O while waiting for renewal within its bounded window.
    pub fn expire(&self) {
        self.deadline_ns.store(0, Ordering::Release);
    }

    /// Permanently fence this lease instance (API Lease fenced, epoch advanced,
    /// or explicit local fence request). The exporter must fail closed immediately.
    pub fn fence(&self) {
        self.fenced.store(true, Ordering::Release);
        self.deadline_ns.store(0, Ordering::Release);
    }

    pub fn fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    pub fn valid(&self) -> bool {
        !self.fenced() && boottime_ns() < self.deadline_ns.load(Ordering::Acquire)
    }

    pub fn remaining(&self) -> Duration {
        if self.fenced() {
            return Duration::ZERO;
        }
        let deadline = self.deadline_ns.load(Ordering::Acquire);
        Duration::from_nanos(deadline.saturating_sub(boottime_ns()))
    }

    /// Returns true only if the lease is not fenced and has strictly more than
    /// `margin` remaining before expiry.
    pub fn has_margin(&self, margin: Duration) -> bool {
        if self.fenced() {
            return false;
        }
        let margin_ns = margin.as_nanos().min(u64::MAX as u128) as u64;
        self.deadline_ns
            .load(Ordering::Acquire)
            .saturating_sub(boottime_ns())
            > margin_ns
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
                if entry.lease.fenced() {
                    return Err(crate::error("writer lease already fenced"));
                }
                entry.lease.renew_until(deadline);
            }
            Some(entry) if entry.epoch < epoch => {
                entry.lease.fence();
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
            entry.lease.fence();
        }
    }

    pub fn fence_epoch(&self, id: &str, epoch: u64) {
        if let Ok(mut map) = self.entries.lock()
            && map.get(id).is_some_and(|entry| entry.epoch <= epoch)
            && let Some(entry) = map.remove(id)
        {
            entry.lease.fence();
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
        assert!(
            l1.fenced(),
            "epoch advance must explicitly fence prior worker lease"
        );
        l1.renew(Duration::from_secs(30));
        assert!(
            !l1.valid(),
            "fenced lease must never be resurrected by renew"
        );
        let l2 = registry.get("vol-a").unwrap();
        assert!(l2.valid());
        assert!(!l2.fenced());
        assert!(registry.renew("vol-a", 1, d2).is_err());

        // Transient expiry (expire without fence) can recover upon renewal.
        l2.expire();
        assert!(!l2.valid());
        assert!(!l2.fenced());
        assert!(!l2.has_margin(Duration::from_millis(1)));
        l2.renew(Duration::from_secs(5));
        assert!(l2.valid());
        assert!(l2.has_margin(Duration::from_secs(1)));

        registry.fence_epoch("vol-a", 1);
        assert!(
            l2.valid(),
            "fencing older epoch must not expire newer epoch"
        );
        registry.fence_epoch("vol-a", 2);
        assert!(!l2.valid());
        assert!(l2.fenced());
        assert!(registry.get("vol-a").is_none());
    }
}
