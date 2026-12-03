//! Monotonic self-fencing deadline for a locally exported writer.
//!
//! The deadline uses CLOCK_BOOTTIME so it advances across host suspend. A writer
//! must receive an API-backed renewal before the deadline; otherwise its NBD
//! exporter fails closed. Local deadlines are cooperative: they cannot isolate
//! a paused kernel or an in-flight storage operation.
use std::sync::atomic::{AtomicU64, Ordering};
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
        self.deadline_ns
            .store(now.saturating_add(ttl), Ordering::Release);
    }

    pub fn renew_until(&self, deadline: u64) {
        self.deadline_ns.store(deadline, Ordering::Release);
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
}
