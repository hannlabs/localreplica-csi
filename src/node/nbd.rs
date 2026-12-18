//! Local NBD transmission over a socketpair, attached via Linux ioctls.
//! No TCP listener or negotiation: the kernel endpoint is configured in-process.
use crate::{Result, Volume, error, open_image};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{FileTypeExt, MetadataExt},
            net::UnixStream,
        },
    },
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
type MergeWorker = std::thread::JoinHandle<std::result::Result<crate::State, String>>;
const MAX: usize = 32 * 1024 * 1024;
/// Kernel NBD request timeout (`NBD_SET_TIMEOUT`). The default lease-suspension
/// window must stay strictly below this value so an exporter self-fences before
/// the kernel aborts in-flight requests on its own.
const NBD_TIMEOUT_SECS: u64 = 300;
/// Bounded lease-suspension parameters for fenced NBD exporters.
///
/// While the local writer lease has not been explicitly fenced (`!lease.fenced()`),
/// the exporter suspends new NBD requests and mutating control commands once the
/// remaining TTL falls below `io_safety_margin` (or expires) for up to
/// `suspend_window`. Zero disk I/O or volume metadata writes happen while suspended.
#[derive(Clone, Copy, Debug)]
pub struct LeaseGuard {
    pub suspend_window: Duration,
    pub io_safety_margin: Duration,
}
impl Default for LeaseGuard {
    fn default() -> Self {
        Self {
            suspend_window: Duration::from_secs(240),
            io_safety_margin: Duration::from_secs(2),
        }
    }
}
fn failure(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn socket_hung_up(fd: i32) -> bool {
    let mut pfd = libc::pollfd {
        fd,
        events: 0,
        revents: 0,
    };
    // SAFETY: single initialized pollfd struct with non-blocking timeout 0.
    let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
    rc > 0 && (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
}
async fn wait_for_lease(
    lease: Option<&crate::kubernetes::writer_lease::WriterLease>,
    stop: Option<&AtomicBool>,
    guard: LeaseGuard,
    suspended_since: &mut Option<Instant>,
    socket_fd: Option<i32>,
) -> io::Result<()> {
    let Some(lease) = lease else {
        return Ok(());
    };
    loop {
        if lease.fenced() {
            return Err(failure("writer lease fenced; exporter self-fenced"));
        }
        if lease.has_margin(guard.io_safety_margin) {
            *suspended_since = None;
            return Ok(());
        }
        if stop.is_some_and(|s| s.load(Ordering::SeqCst)) {
            return Err(failure(
                "exporter stop requested while writer lease suspended; exporter self-fenced",
            ));
        }
        if socket_fd.is_some_and(socket_hung_up) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "NBD socket closed while writer lease suspended",
            ));
        }
        let started = *suspended_since.get_or_insert_with(Instant::now);
        let elapsed = started.elapsed();
        if elapsed >= guard.suspend_window {
            return Err(failure(
                "writer lease expired beyond suspend window; exporter self-fenced",
            ));
        }
        let step = Duration::from_millis(50).min(guard.suspend_window.saturating_sub(elapsed));
        tokio::time::sleep(step).await;
    }
}
fn bounds(off: u64, len: usize, size: u64) -> bool {
    off.is_multiple_of(512)
        && len.is_multiple_of(512)
        && off.checked_add(len as u64).is_some_and(|n| n <= size)
}
/// Serialized requests; successful writes are always persisted, including FUA.
/// Holds the volume lock until the session ends, preventing snapshot/mutation races.
pub async fn serve(socket: UnixStream, volume: Volume) -> io::Result<()> {
    serve_with_lease(socket, volume, None, None, LeaseGuard::default()).await
}

pub async fn serve_fenced(
    socket: UnixStream,
    volume: Volume,
    lease: Arc<crate::kubernetes::writer_lease::WriterLease>,
) -> io::Result<()> {
    serve_fenced_with_guard(socket, volume, lease, None, LeaseGuard::default()).await
}

pub async fn serve_fenced_with_guard(
    socket: UnixStream,
    volume: Volume,
    lease: Arc<crate::kubernetes::writer_lease::WriterLease>,
    stop: Option<Arc<AtomicBool>>,
    guard: LeaseGuard,
) -> io::Result<()> {
    serve_with_lease(socket, volume, Some(lease), stop, guard).await
}

async fn serve_with_lease(
    mut socket: UnixStream,
    volume: Volume,
    lease: Option<Arc<crate::kubernetes::writer_lease::WriterLease>>,
    stop: Option<Arc<AtomicBool>>,
    guard: LeaseGuard,
) -> io::Result<()> {
    if lease.is_some() {
        socket.set_read_timeout(Some(Duration::from_secs(1)))?;
        socket.set_write_timeout(Some(Duration::from_secs(1)))?;
    }
    // Allocate the failure record before accepting I/O, so ENOSPC can still
    // overwrite it without needing another data block or directory entry.
    let health_path = volume.root.join("io-health");
    let mut health = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&health_path)?;
    if health.metadata()?.len() == 0 {
        health.write_all(b"0")?;
        health.sync_all()?;
        File::open(&volume.root)?.sync_all()?;
    }
    let mut backend_failed = false;
    let mut suspended_since: Option<Instant> = None;
    let state = volume.state().map_err(failure)?;
    let path = volume.active(&state).map_err(failure)?;
    let mut disk = open_image(&path, false, 0).map_err(failure)?;
    disk.qcow2_prep_io().await.map_err(failure)?;
    let mut file = File::open(path)?;
    let control = crate::control::Listener::bind(&volume.root).map_err(failure)?;
    let mut rolling_job: Option<(UnixStream, crate::metrics::Operation, MergeWorker)> = None;
    let result = async {
        loop {
            // Do not read new NBD requests or accept mutating control commands
            // while the writer lease is expired or within its pre-I/O safety margin.
            wait_for_lease(
                lease.as_deref(),
                stop.as_deref(),
                guard,
                &mut suspended_since,
                Some(socket.as_raw_fd()),
            )
            .await?;
            if rolling_job.as_ref().is_some_and(|(_, _, job)| job.is_finished()) {
                let (mut client, mut maintenance, job) = rolling_job.take().unwrap();
                match job.join().map_err(|_| failure("compaction worker panic"))? {
                    Err(message) => { let _ = client.write_all(serde_json::json!({"error":message}).to_string().as_bytes()); }
                    Ok(base) => {
                        disk.flush_meta().await.map_err(failure)?;
                        file.sync_all()?;
                        if lease.as_ref().is_some_and(|l| !l.valid()) {
                            backend_failed = true;
                            return Err(failure("writer lease expired during compaction switch flush"));
                        }
                        wait_for_lease(lease.as_deref(), stop.as_deref(), guard, &mut suspended_since, Some(socket.as_raw_fd())).await?;
                        let before = volume.state().map_err(failure)?;
                        let next = volume.finish_online_compact(base, &|| {
                            if lease.as_ref().is_some_and(|l| !l.valid()) { return Err(error("writer lease expired during overlay copy")); }
                            Ok(())
                        }).map_err(failure)?;
                        if lease.as_ref().is_some_and(|l| !l.valid()) { return Err(failure("writer lease expired before compaction commit")); }
                        let checkpoint = volume.commit_rolling(before, next).map_err(failure)?;
                        if lease.as_ref().is_some_and(|l| !l.valid()) { return Err(failure("writer lease expired during compaction commit")); }
                        let path = volume.active(&volume.state().map_err(failure)?).map_err(failure)?;
                        disk = open_image(&path, false, 0).map_err(failure)?;
                        disk.qcow2_prep_io().await.map_err(failure)?;
                        file = File::open(path)?;
                        maintenance.finish(true);
                        let _ = client.write_all(serde_json::json!({"status":"transfer-pinned","checkpoint":checkpoint}).to_string().as_bytes());
                    }
                }
            }
            // Serialize control requests with block I/O. No request is in flight here.
            let mut fds = [
                libc::pollfd {
                    fd: socket.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: control.socket.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid initialized array of two pollfd entries, borrowed for this call.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, if lease.is_some() || rolling_job.is_some() { 100 } else { -1 }) };
            if rc < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            if lease.as_ref().is_some_and(|l| l.fenced()) {
                return Err(failure("writer lease fenced; exporter self-fenced"));
            }
            if rc == 0 {
                continue;
            }
            if fds[1].revents & libc::POLLIN != 0 {
                wait_for_lease(
                    lease.as_deref(),
                    stop.as_deref(),
                    guard,
                    &mut suspended_since,
                    Some(socket.as_raw_fd()),
                )
                .await?;
                let (mut client, _) = control.socket.accept()?;
                client.set_read_timeout(Some(Duration::from_secs(1)))?;
                client.set_write_timeout(Some(Duration::from_secs(1)))?;
                let mut command = [0];
                if client.read_exact(&mut command).is_err() {
                    continue;
                }
                let mut maintenance=crate::metrics::Operation::new(match command[0]{b'A'=>"online_ack",b'C'=>"online_compact",b'B'=>"online_rolling",_=>"online_snapshot"});
                if command == *b"A" {
                    let payload = (|| -> crate::Result<crate::State> {
                        let mut n = [0; 4]; client.read_exact(&mut n)?;
                        let n = u32::from_be_bytes(n) as usize;
                        if n > 65536 { return Err(crate::error("ack too large")); }
                        let mut b = vec![0; n]; client.read_exact(&mut b)?;
                        Ok(serde_json::from_slice(&b)?)
                    })();
                    let result = match payload {
                        Ok(checkpoint) => {
                            wait_for_lease(
                                lease.as_deref(),
                                stop.as_deref(),
                                guard,
                                &mut suspended_since,
                                Some(socket.as_raw_fd()),
                            )
                            .await?;
                            let res = volume.rolling_ack(&checkpoint);
                            if lease.as_ref().is_some_and(|l| !l.valid()) {
                                backend_failed = true;
                                return Err(failure(
                                    "writer lease expired during rolling ack; exporter self-fenced",
                                ));
                            }
                            res
                        }
                        Err(e) => Err(e),
                    };
                    maintenance.finish(result.is_ok());
                    let reply = match result {
                        Ok(()) => serde_json::json!({"status":"acknowledged"}),
                        Err(e) => serde_json::json!({"error":e.to_string()}),
                    };
                    let _ = client.write_all(reply.to_string().as_bytes());
                    continue;
                }
                if rolling_job.is_some() {
                    let _ = client.write_all(b"{\"error\":\"compaction in progress; retry\"}");
                    continue;
                }
                if command != *b"S" && command != *b"C" && command != *b"B" {
                    let _ = client.write_all(b"{\"error\":\"unknown command\"}");
                    continue;
                }
                wait_for_lease(
                    lease.as_deref(),
                    stop.as_deref(),
                    guard,
                    &mut suspended_since,
                    Some(socket.as_raw_fd()),
                )
                .await?;
                // Flush failure is fatal: do not claim a recovery point or resume uncertain writes.
                if let Err(e) = async { disk.flush_meta().await.map_err(failure)?; file.sync_all() }.await {
                    backend_failed = true;
                    std::os::unix::fs::FileExt::write_all_at(&health, b"1", 0)?; health.sync_all()?;
                    return Err(e);
                }
                if lease.as_ref().is_some_and(|l| !l.valid()) {
                    backend_failed = true;
                    std::os::unix::fs::FileExt::write_all_at(&health, b"1", 0)?;
                    health.sync_all()?;
                    return Err(failure(
                        "writer lease expired during control flush; recovery required",
                    ));
                }
                if command==*b"B" {
                    // An error can follow a committed layout change: fail closed, never resume old handles.
                    wait_for_lease(
                        lease.as_deref(),
                        stop.as_deref(),
                        guard,
                        &mut suspended_since,
                        Some(socket.as_raw_fd()),
                    )
                    .await?;
                    let needs_compact = match volume.rolling_needs_compact(32) {
                        Ok(needed) => needed,
                        Err(e) => {
                            let _ = client.write_all(serde_json::json!({"error":e.to_string()}).to_string().as_bytes());
                            continue;
                        }
                    };
                    if needs_compact {
                        let mut sealed = volume.state().map_err(failure)?;
                        sealed.active = None;
                        let root = volume.root.clone();
                        let authority = lease.clone();
                        let stop_worker = stop.clone();
                        rolling_job = Some((client, maintenance, std::thread::spawn(move || {
                            let gate = || -> crate::Result<()> {
                                if authority.as_ref().is_some_and(|l| !l.valid()) || stop_worker.as_ref().is_some_and(|s| s.load(Ordering::SeqCst)) {
                                    return Err(error("compaction authority expired"));
                                }
                                Ok(())
                            };
                            tokio::runtime::Builder::new_current_thread().build().map_err(|e| e.to_string())?
                                .block_on(crate::engine::volume::compact_state(&root, sealed, &gate)).map_err(|e| e.to_string())
                        })));
                        continue;
                    }
                    let previous_active=volume.state().map_err(failure)?.active;
                    let checkpoint=volume.rolling_begin(32).await.map_err(failure)?;
                    if lease.as_ref().is_some_and(|l| !l.valid()) {
                        backend_failed = true;
                        return Err(failure(
                            "writer lease expired during rolling begin; exporter self-fenced",
                        ));
                    }
                    let current=volume.state().map_err(failure)?;let path=volume.active(&current).map_err(failure)?;
                    if current.active != previous_active {
                        let candidate=open_image(&path,false,0).map_err(failure)?;candidate.qcow2_prep_io().await.map_err(failure)?;
                        disk=candidate;file=File::open(path)?;
                    }
                    maintenance.finish(true);
                    let _=client.write_all(serde_json::json!({"status":"transfer-pinned","checkpoint":checkpoint}).to_string().as_bytes());
                    continue;
                }
                let prepared = async {
                    let next = if command==*b"C" {volume.prepare_compact().await} else {volume.prepare_snapshot()}.map_err(failure)?;
                    let path = volume.active(&next).map_err(failure)?;
                    let candidate = open_image(&path, false, 0).map_err(failure)?;
                    candidate.qcow2_prep_io().await.map_err(failure)?;
                    let new_file = File::open(&path)?;
                    Ok::<_, io::Error>((next, candidate, new_file))
                }
                .await;
                match prepared {
                    Err(e) => {
                        let _ = client.write_all(
                            serde_json::json!({"error":e.to_string()})
                                .to_string()
                                .as_bytes(),
                        );
                    }
                    Ok((next, candidate, new_file)) => {
                        wait_for_lease(
                            lease.as_deref(),
                            stop.as_deref(),
                            guard,
                            &mut suspended_since,
                            Some(socket.as_raw_fd()),
                        )
                        .await?;
                        // A commit error may be after rename; fail closed rather than write the old branch.
                        if command==*b"C" && let Err(e)=volume.archive(){let _=client.write_all(serde_json::json!({"error":e.to_string()}).to_string().as_bytes());continue;}
                        if let Err(e) = volume.save(&next) {
                            let _ = client.write_all(
                                serde_json::json!({"error":e.to_string()})
                                    .to_string()
                                    .as_bytes(),
                            );
                            return Err(failure(e));
                        }
                        if lease.as_ref().is_some_and(|l| !l.valid()) {
                            backend_failed = true;
                            return Err(failure(
                                "writer lease expired during control commit; exporter self-fenced",
                            ));
                        }
                        disk = candidate;
                        file = new_file;
                        let reply = serde_json::json!({"status":if command==*b"C"{"compacted"}else{"snapshotted"},"state":next});
                        maintenance.finish(true);
                        // Client disconnect does not undo a committed snapshot.
                        let _ = client.write_all(reply.to_string().as_bytes());
                    }
                }
                continue;
            }
            wait_for_lease(
                lease.as_deref(),
                stop.as_deref(),
                guard,
                &mut suspended_since,
                Some(socket.as_raw_fd()),
            )
            .await?;
            let mut h = [0u8; 28];
            // EOF during a request is an error; completed writes have already been flushed.
            socket.read_exact(&mut h)?;
            let u32_at = |o| u32::from_be_bytes(h[o..o + 4].try_into().unwrap());
            if u32_at(0) != 0x25609513 {
                return Err(failure("bad NBD request magic"));
            }
            let typ = u32_at(4);
            let op = typ & 0xffff;
            let flags = typ & 0xffff0000;
            let off = u64::from_be_bytes(h[16..24].try_into().unwrap());
            let len = u32_at(24) as usize;
            if matches!(op, 0 | 1) && len > MAX {
                return Err(failure("oversized NBD request; connection closed"));
            }
            let mut buf = vec![0; if matches!(op, 0 | 1) { len } else { 0 }];
            if op == 1 {
                socket.read_exact(&mut buf)?;
            }
            if op == 2 {
                if flags != 0 || len != 0 {
                    return Err(failure("invalid disconnect"));
                }
                return Ok(());
            }
            // If the lease dipped below safety margin or expired while reading the
            // request frame (before arming io-health or touching disk), suspend here
            // with zero disk I/O until renewal succeeds, explicit fence arrives, or
            // the bounded suspend window elapses.
            wait_for_lease(
                lease.as_deref(),
                stop.as_deref(),
                guard,
                &mut suspended_since,
                Some(socket.as_raw_fd()),
            )
            .await?;
            let allowed_flags = match op {
                1 => 1 << 16,
                6 => (1 << 16) | (1 << 17),
                _ => 0,
            };
            let mut metric=crate::metrics::Operation::new(match op{0=>"nbd_read",1=>"nbd_write",3=>"nbd_flush",6=>"nbd_zero",_=>"nbd_other"});
            let mut errno = 0u32;
            if flags & !allowed_flags != 0 {
                errno = libc::EINVAL as u32;
            } else if !matches!(op, 0 | 1 | 3 | 6) {
                errno = libc::EOPNOTSUPP as u32;
            } else if (op == 3 && (len != 0 || off != 0))
                || (op != 3 && !bounds(off, len, state.size))
            {
                errno = libc::EINVAL as u32;
            } else {
                let operation = async {
                    if op!=0 {
                        std::os::unix::fs::FileExt::write_all_at(&health,b"2",0)?;
                        health.sync_all()?;
                        crate::durable::boundary("io:armed");
                    }
                    match op {
                        0 => {
                            if disk.read_at(&mut buf, off).await.map_err(failure)? != len {
                                return Err(failure("short image read"));
                            }
                        }
                        1 => {
                            disk.write_at(&buf, off).await.map_err(failure)?;
                        }
                        6 => {
                            let zero = [0u8; 65536];
                            let mut done = 0;
                            while done < len {
                                let n = (len - done).min(zero.len());
                                disk.write_at(&zero[..n], off + done as u64)
                                    .await
                                    .map_err(failure)?;
                                done += n;
                            }
                        }
                        _ => {}
                    }
                    if op != 0 {
                        disk.flush_meta().await.map_err(failure)?;
                        file.sync_all()?;
                        crate::durable::boundary("io:flushed");
                        std::os::unix::fs::FileExt::write_all_at(&health,b"0",0)?;
                        health.sync_all()?;
                    }
                    Ok::<_, io::Error>(())
                }
                .await;
                if let Err(e) = operation {
                    eprintln!("NBD backend error: {e}");
                    errno = libc::EIO as u32;
                    if op != 0 {
                        backend_failed = true;
                        std::os::unix::fs::FileExt::write_all_at(&health, b"1", 0)?;
                        health.sync_all()?;
                    }
                }
                if lease.as_ref().is_some_and(|l| !l.valid()) {
                    errno = libc::EIO as u32;
                    backend_failed = true;
                    std::os::unix::fs::FileExt::write_all_at(&health, b"1", 0)?;
                    health.sync_all()?;
                }
            }
            metric.finish(errno==0);
            if errno==0 {match op {0=>crate::metrics::increment("localreplica_nbd_read_bytes_total",len as u64),1|6=>crate::metrics::increment("localreplica_nbd_written_bytes_total",len as u64),_=>{}}}
            let mut reply = Vec::with_capacity(16);
            reply.extend(0x67446698u32.to_be_bytes());
            reply.extend(errno.to_be_bytes());
            reply.extend(&h[8..16]);
            socket.write_all(&reply)?;
            if backend_failed { return Err(failure("backend mutation failed; recovery required")); }
            if op == 0 && errno == 0 {
                socket.write_all(&buf)?;
            }
        }
    }
    .await;
    // A worker must never outlive the volume lock or race a reopened exporter/GC.
    if let Some((_, _, job)) = rolling_job.take() {
        let _ = job.join();
    }
    if lease.as_ref().is_some_and(|l| !l.valid()) {
        backend_failed = true;
    }
    if backend_failed {
        // The backend consumes its cache without writing uncertain metadata.
        drop(disk);
        return result;
    }
    // Flush on clean disconnect and on protocol/transport errors before releasing the lock.
    if !backend_failed
        && let Err(e) = async {
            disk.flush_meta().await.map_err(failure)?;
            file.sync_all()
        }
        .await
    {
        drop(disk);
        std::os::unix::fs::FileExt::write_all_at(&health, b"1", 0)?;
        health.sync_all()?;
        return Err(e);
    }
    result
}
fn ioctl(file: &File, number: u64, arg: u64) -> io::Result<()> {
    // SAFETY: these Linux NBD ioctls take scalar arguments, never userspace pointers.
    if unsafe {
        libc::ioctl(
            file.as_raw_fd(),
            number as libc::c_ulong,
            arg as libc::c_ulong,
        )
    } < 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn mounted(file: &File) -> io::Result<bool> {
    let r = file.metadata()?.rdev();
    let key = format!("{}:{}", libc::major(r), libc::minor(r));
    Ok(fs::read_to_string("/proc/self/mountinfo")?
        .lines()
        .any(|l| l.split_whitespace().nth(2) == Some(&key)))
}
struct Signals(Vec<signal_hook::SigId>);
impl Drop for Signals {
    fn drop(&mut self) {
        for id in self.0.drain(..) {
            signal_hook::low_level::unregister(id);
        }
    }
}
/// Foreground exporter. Caller must unmount all users before stopping it.
pub fn attach(root: &Path, device: &Path) -> Result<()> {
    attach_managed(root, device, Arc::new(AtomicBool::new(false)))
}
/// Node-agent owned session with an independent stop signal.
pub fn attach_managed(root: &Path, device: &Path, stop: Arc<AtomicBool>) -> Result<()> {
    attach_managed_inner(root, device, stop, None)
}

pub fn attach_managed_fenced(
    root: &Path,
    device: &Path,
    stop: Arc<AtomicBool>,
    lease: Arc<crate::kubernetes::writer_lease::WriterLease>,
) -> Result<()> {
    attach_managed_inner(root, device, stop, Some(lease))
}

fn attach_managed_inner(
    root: &Path,
    device: &Path,
    stop: Arc<AtomicBool>,
    lease: Option<Arc<crate::kubernetes::writer_lease::WriterLease>>,
) -> Result<()> {
    let volume = Volume::open(root)?;
    let state = volume.state()?;
    volume.active(&state)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(device)
        .map_err(|e| {
            error(&format!(
                "open {}: {e}; host must load nbd and expose an unused device to LXC",
                device.display()
            ))
        })?;
    if !file.metadata()?.file_type().is_block_device() || libc::major(file.metadata()?.rdev()) != 43
    {
        return Err(error("expected a Linux NBD block device (major 43)"));
    }
    file.try_lock()?;
    let mut signals = Signals(vec![]);
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signals
            .0
            .push(signal_hook::flag::register(sig, stop.clone())?);
    }
    let (kernel, server) = UnixStream::pair()?;
    ioctl(&file, 0xab00, kernel.as_raw_fd() as u64)?; // SET_SOCK; EBUSY must never clear another owner.
    let setup = (|| {
        ioctl(&file, 0xab01, 512)?;
        ioctl(&file, 0xab07, state.size / 512)?;
        ioctl(&file, 0xab0a, 1 | 4 | 8 | 64)?;
        ioctl(&file, 0xab09, NBD_TIMEOUT_SECS)
    })();
    if let Err(e) = setup {
        let _ = ioctl(&file, 0xab04, 0);
        return Err(e.into());
    }
    let result = std::thread::scope(|scope| -> Result<()> {
        let (tx, rx) = mpsc::channel();
        let f = &file;
        let runner = scope.spawn(move || {
            let r = ioctl(f, 0xab03, 0);
            let _ = tx.send(r);
        });
        let worker_stop = stop.clone();
        let worker = scope.spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .map_err(failure)?;
            rt.block_on(async move {
                match lease {
                    Some(lease) => {
                        serve_fenced_with_guard(
                            server,
                            volume,
                            lease,
                            Some(worker_stop),
                            LeaseGuard::default(),
                        )
                        .await
                    }
                    None => serve(server, volume).await,
                }
            })
        });
        println!(
            "{}",
            serde_json::json!({"status":"attached","device":device,"bytes":state.size,"pid":std::process::id()})
        );
        let mut disconnecting = false;
        let driver_result = loop {
            match rx.recv_timeout(Duration::from_millis(200)) {
                Ok(r) => break r,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    break Err(failure("NBD ioctl thread failed"));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if stop.load(Ordering::SeqCst) && !disconnecting {
                // Conservative local check; mounts in other namespaces must be excluded operationally.
                match mounted(&file) {
                    Ok(false) => match ioctl(&file, 0xab08, 0) {
                        Ok(()) => disconnecting = true,
                        Err(e) => eprintln!("NBD disconnect failed; keep serving: {e}"),
                    },
                    Ok(true) => {
                        eprintln!("NBD still mounted: unmount it before stopping LocalReplica");
                        std::thread::sleep(Duration::from_secs(1));
                    }
                    Err(e) => eprintln!("cannot check mounts; refusing disconnect: {e}"),
                }
            }
        };
        let _ = kernel.shutdown(std::net::Shutdown::Both);
        runner
            .join()
            .map_err(|_| error("NBD ioctl thread panicked"))?;
        let backend = worker
            .join()
            .map_err(|_| error("NBD server thread panicked"))?;
        let clean_unmounted_stop =
            disconnecting || (stop.load(Ordering::SeqCst) && matches!(mounted(&file), Ok(false)));
        if !clean_unmounted_stop {
            crate::metrics::increment("localreplica_nbd_unexpected_exits_total", 1);
            driver_result?;
            backend?;
            return Err(error("NBD session ended unexpectedly"));
        }
        // Kernel may close its socket without sending DISC during DISCONNECT,
        // or a suspended worker may exit promptly when stop is requested after unmount.
        if let Err(e) = backend
            && !matches!(
                e.kind(),
                io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
            )
            && !e
                .to_string()
                .contains("exporter stop requested while writer lease suspended")
        {
            return Err(e.into());
        }
        Ok(())
    });
    let _ = ioctl(&file, 0xab04, 0);
    result
}
