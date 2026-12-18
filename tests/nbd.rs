use localreplica_csi::{Result, Volume};
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
};
fn req(s: &mut UnixStream, op: u32, off: u64, len: u32, data: &[u8]) -> (u32, Vec<u8>) {
    let mut h = Vec::new();
    h.extend(0x25609513u32.to_be_bytes());
    h.extend(op.to_be_bytes());
    h.extend(123u64.to_be_bytes());
    h.extend(off.to_be_bytes());
    h.extend(len.to_be_bytes());
    s.write_all(&h).unwrap();
    s.write_all(data).unwrap();
    if op == 2 {
        return (0, vec![]);
    }
    let mut reply = [0; 16];
    s.read_exact(&mut reply).unwrap();
    assert_eq!(&reply[0..4], &0x67446698u32.to_be_bytes());
    assert_eq!(&reply[8..], &123u64.to_be_bytes());
    let errno = u32::from_be_bytes(reply[4..8].try_into().unwrap());
    let mut payload = vec![];
    if op == 0 && errno == 0 {
        payload.resize(len as usize, 0);
        s.read_exact(&mut payload).unwrap();
    }
    (errno, payload)
}
#[test]
fn nbd_write_flush_fua_zero_reopen_snapshot() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("a");
    let v = Volume::init(&root, 8 << 20)?;
    let (mut client, server) = UnixStream::pair()?;
    client.set_read_timeout(Some(std::time::Duration::from_secs(10)))?;
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(localreplica_csi::nbd::serve(server, v))
    });
    assert_eq!(req(&mut client, 1 | (1 << 16), 0, 4096, &[17; 4096]).0, 0);
    assert_eq!(req(&mut client, 3, 0, 0, &[]).0, 0);
    assert_eq!(req(&mut client, 0, 0, 4096, &[]).1, vec![17; 4096]);
    assert!(Volume::open(&root).is_err());
    // mkfs may issue a zero command spanning most of the disk, without payload.
    assert_eq!(req(&mut client, 6, 1 << 20, 4 << 20, &[]).0, 0);
    assert_eq!(req(&mut client, 0, 4 << 20, 512, &[]).1, vec![0; 512]);
    assert_eq!(
        req(&mut client, 6 | (1 << 16) | (1 << 17), 512, 512, &[]).0,
        0
    );
    assert_eq!(req(&mut client, 0, 512, 512, &[]).1, vec![0; 512]);
    assert_eq!(req(&mut client, 4, 0, 512, &[]).0, libc::EOPNOTSUPP as u32);
    assert_eq!(req(&mut client, 0, 1, 512, &[]).0, libc::EINVAL as u32);
    assert_eq!(
        req(&mut client, 0, 8 << 20, 512, &[]).0,
        libc::EINVAL as u32
    );
    // Invalid write flags must consume the payload and preserve stream framing.
    assert_eq!(
        req(&mut client, 1 | (1 << 20), 0, 512, &[99; 512]).0,
        libc::EINVAL as u32
    );
    assert_eq!(req(&mut client, 0, 0, 512, &[]).1, vec![17; 512]);
    req(&mut client, 2, 0, 0, &[]);
    thread.join().unwrap()?;
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    let a = Volume::open(&root)?;
    assert_eq!(rt.block_on(a.read(512, 512))?, vec![0; 512]);
    a.snapshot()?;
    let b = temp.path().join("b");
    a.sync_to(&b, None)?;
    drop(a);
    let f = Volume::open(&b)?;
    f.promote(true)?;
    assert_eq!(rt.block_on(f.read(0, 512))?, vec![17; 512]);
    Ok(())
}
#[test]
fn rejects_oversize_and_truncated_frames() -> Result<()> {
    for oversized in [true, false] {
        let temp = tempfile::tempdir()?;
        let v = Volume::init(&temp.path().join("a"), 8 << 20)?;
        let (mut c, s) = UnixStream::pair()?;
        let t = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(localreplica_csi::nbd::serve(s, v))
        });
        if oversized {
            let mut h = [0; 28];
            h[..4].copy_from_slice(&0x25609513u32.to_be_bytes());
            h[24..].copy_from_slice(&(64u32 << 20).to_be_bytes());
            c.write_all(&h)?;
        } else {
            c.write_all(&[1, 2, 3])?;
        }
        c.shutdown(std::net::Shutdown::Write)?;
        assert!(t.join().unwrap().is_err());
    }
    Ok(())
}

#[test]
fn online_snapshots_preserve_each_point_and_continue_io() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("a");
    let v = Volume::init(&root, 8 << 20)?;
    let (mut c, s) = UnixStream::pair()?;
    c.set_read_timeout(Some(std::time::Duration::from_secs(20)))?;
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(localreplica_csi::nbd::serve(s, v))
    });
    // Wait for control endpoint without racing exporter startup.
    for _ in 0..200 {
        if root.join("control.sock").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let mut points = vec![];
    for byte in 1..=3u8 {
        assert_eq!(req(&mut c, 1 | (1 << 16), 0, 4096, &[byte; 4096]).0, 0);
        let reply = localreplica_csi::control::snapshot(&root)?;
        let state: localreplica_csi::State = serde_json::from_value(reply["state"].clone())?;
        points.push((byte, state));
        assert_eq!(req(&mut c, 0, 0, 4096, &[]).1, vec![byte; 4096]);
    }
    // Force the normal layer-limit preparation error, then restore valid metadata.
    let before = std::fs::read(root.join("state.json"))?;
    let mut limited: localreplica_csi::State = serde_json::from_slice(&before)?;
    while limited.layers.len() < 62 {
        limited.layers.push(limited.layers[0].clone());
    }
    std::fs::write(root.join("state.json"), serde_json::to_vec(&limited)?)?;
    assert!(localreplica_csi::control::snapshot(&root).is_err());
    assert_eq!(req(&mut c, 0, 0, 4096, &[]).1, vec![3; 4096]);
    std::fs::write(root.join("state.json"), before)?;
    // A non-socket client command is rejected without changing volume state.
    let mut invalid = UnixStream::connect(root.join("control.sock"))?;
    invalid.write_all(b"X")?;
    let mut reply = String::new();
    invalid.read_to_string(&mut reply)?;
    assert!(reply.contains("error"));
    assert_eq!(req(&mut c, 1, 4096, 512, &[99; 512]).0, 0);
    req(&mut c, 2, 0, 0, &[]);
    thread.join().unwrap()?;
    assert!(!root.join("control.sock").exists());
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    for (byte, mut state) in points {
        let dst = t.path().join(format!("restore-{byte}"));
        std::fs::create_dir(&dst)?;
        for layer in &state.layers {
            std::fs::copy(root.join(&layer.name), dst.join(&layer.name))?;
        }
        state.active = None;
        std::fs::write(dst.join("state.json"), serde_json::to_vec(&state)?)?;
        let f = Volume::open(&dst)?;
        f.promote(true)?;
        assert_eq!(rt.block_on(f.read(0, 4096))?, vec![byte; 4096]);
        assert_eq!(rt.block_on(f.read(4096, 512))?, vec![0; 512]);
    }
    Ok(())
}

#[test]
fn commit_failure_stops_exporter_without_writing_old_branch() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("a");
    let v = Volume::init(&root, 8 << 20)?;
    let (mut c, s) = UnixStream::pair()?;
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(localreplica_csi::nbd::serve(s, v))
    });
    for _ in 0..200 {
        if root.join("control.sock").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(req(&mut c, 1, 0, 512, &[7; 512]).0, 0);
    let before = std::fs::read(root.join("state.json"))?;
    std::fs::create_dir(root.join("state.json.tmp"))?;
    assert!(localreplica_csi::control::snapshot(&root).is_err());
    assert!(thread.join().unwrap().is_err());
    assert_eq!(before, std::fs::read(root.join("state.json"))?);
    assert!(!root.join("control.sock").exists());
    // A durable intent now exists: fail closed until the obstruction is removed,
    // then replay the fully prepared layout rather than silently ignore it.
    assert!(Volume::open(&root).is_err());
    std::fs::remove_dir(root.join("state.json.tmp"))?;
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    assert_eq!(
        rt.block_on(Volume::open(&root)?.read(0, 512))?,
        vec![7; 512]
    );
    Ok(())
}

#[test]
fn online_compaction_keeps_connection_and_failure_does_not_publish() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("a");
    let v = Volume::init(&root, 8 << 20)?;
    let (mut c, s) = UnixStream::pair()?;
    c.set_read_timeout(Some(std::time::Duration::from_secs(60)))?;
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(localreplica_csi::nbd::serve(s, v))
    });
    for _ in 0..200 {
        if root.join("control.sock").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    for byte in 1..=3u8 {
        assert_eq!(req(&mut c, 1, 0, 512, &[byte; 512]).0, 0);
        localreplica_csi::control::snapshot(&root)?;
    }
    // Fail history preparation before commit. The original active branch stays usable.
    std::fs::write(root.join("history"), b"block history creation")?;
    let before = std::fs::read(root.join("state.json"))?;
    assert!(localreplica_csi::control::compact(&root).is_err());
    assert_eq!(std::fs::read(root.join("state.json"))?, before);
    assert_eq!(req(&mut c, 0, 0, 512, &[]).1, vec![3; 512]);
    std::fs::remove_file(root.join("history"))?;
    let result = localreplica_csi::control::compact(&root)?;
    assert_eq!(result["state"]["layers"].as_array().unwrap().len(), 1);
    assert_eq!(req(&mut c, 0, 0, 512, &[]).1, vec![3; 512]);
    assert_eq!(req(&mut c, 1, 512, 512, &[4; 512]).0, 0);
    localreplica_csi::control::snapshot(&root)?;
    assert_eq!(req(&mut c, 0, 512, 512, &[]).1, vec![4; 512]);
    req(&mut c, 2, 0, 0, &[]);
    thread.join().unwrap()?;
    Ok(())
}

#[test]
fn mounted_rolling_requests_coalesce_without_interrupting_writes() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("a");
    let v = Volume::init(&root, 8 << 20)?;
    let (mut c, s) = UnixStream::pair()?;
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(localreplica_csi::nbd::serve(s, v))
    });
    for _ in 0..200 {
        if root.join("control.sock").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(req(&mut c, 1, 0, 512, &[7; 512]).0, 0);
    let first = localreplica_csi::control::rolling_begin(&root)?;
    for byte in 8..=12u8 {
        assert_eq!(req(&mut c, 1, 0, 512, &[byte; 512]).0, 0);
        assert_eq!(localreplica_csi::control::rolling_begin(&root)?, first);
    }
    assert!(localreplica_csi::control::snapshot(&root).is_err());
    assert_eq!(req(&mut c, 0, 0, 512, &[]).1, vec![12; 512]);
    let dst = t.path().join("b");
    let target = dst.clone();
    let checkpoint: localreplica_csi::State = serde_json::from_value(first["checkpoint"].clone())?;
    let id = checkpoint.volume_id.clone();
    let (mut tx, mut rx) = UnixStream::pair()?;
    let receiver = std::thread::spawn(move || {
        localreplica_csi::transport::receive(&target, &id, &mut rx).is_ok()
    });
    let ack = localreplica_csi::transport::send(&root, &mut tx)?;
    drop(tx);
    assert!(receiver.join().unwrap());
    let mut wrong = ack.clone();
    wrong.checkpoint_seq += 1;
    assert!(localreplica_csi::control::rolling_ack(&root, &wrong).is_err());
    localreplica_csi::control::rolling_ack(&root, &ack)?;
    assert!(!root.join("pins/internal-rolling.json").exists());
    assert_eq!(req(&mut c, 1, 512, 512, &[19; 512]).0, 0);
    assert_eq!(req(&mut c, 0, 0, 512, &[]).1, vec![12; 512]);
    req(&mut c, 2, 0, 0, &[]);
    thread.join().unwrap()?;
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    assert_eq!(rt.block_on(Volume::open(&dst)?.read(0, 512))?, vec![7; 512]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn expired_writer_lease_closes_idle_exporter() -> Result<()> {
    use localreplica_csi::{
        kubernetes::writer_lease::WriterLease,
        nbd::{LeaseGuard, serve_fenced_with_guard},
    };
    use std::{os::unix::net::UnixStream, sync::Arc, time::Duration};
    let t = tempfile::tempdir()?;
    let root = t.path().join("fenced");
    let volume = Volume::init(&root, 8 << 20)?;
    let (server, _client) = UnixStream::pair()?;
    let lease = Arc::new(WriterLease::new(Duration::from_millis(50)));
    let guard = LeaseGuard {
        suspend_window: Duration::from_millis(120),
        io_safety_margin: Duration::from_millis(20),
    };
    let result = serve_fenced_with_guard(server, volume, lease, None, guard).await;
    let err = result.unwrap_err();
    assert!(err.to_string().contains("self-fenced"), "{err:?}");
    assert_eq!(std::fs::read(root.join("io-health"))?, b"0");
    assert!(Volume::open(&root).is_ok());
    Ok(())
}

#[test]
fn transient_lease_expiry_suspends_nbd_io_and_control_without_disk_writes_then_resumes()
-> Result<()> {
    use localreplica_csi::{
        kubernetes::writer_lease::WriterLease,
        nbd::{LeaseGuard, serve_fenced_with_guard},
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    let t = tempfile::tempdir()?;
    let root = t.path().join("transient");
    let v = Volume::init(&root, 8 << 20)?;
    let (mut client, server) = UnixStream::pair()?;
    client.set_read_timeout(Some(Duration::from_secs(10)))?;
    let lease = Arc::new(WriterLease::new(Duration::from_secs(10)));
    let lease_for_server = lease.clone();
    let guard = LeaseGuard {
        suspend_window: Duration::from_secs(5),
        io_safety_margin: Duration::from_millis(100),
    };
    let server_thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(serve_fenced_with_guard(
                server,
                v,
                lease_for_server,
                None,
                guard,
            ))
    });
    for _ in 0..200 {
        if root.join("control.sock").exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Baseline write succeeds while lease is valid.
    assert_eq!(req(&mut client, 1 | (1 << 16), 0, 4096, &[7; 4096]).0, 0);
    let initial_state = std::fs::read(root.join("state.json"))?;

    // Simulate transient apiserver outage: local lease expires without explicit fence.
    lease.expire();
    assert!(!lease.valid());
    assert!(!lease.fenced());

    // Queue an NBD write while expired; it must block without arming io-health or mutating disk.
    let write_done = Arc::new(AtomicBool::new(false));
    let write_done_flag = write_done.clone();
    let mut client_for_write = client.try_clone()?;
    let writer = std::thread::spawn(move || {
        let (errno, _) = req(&mut client_for_write, 1 | (1 << 16), 0, 4096, &[99; 4096]);
        write_done_flag.store(true, Ordering::SeqCst);
        errno
    });

    // Also queue a mutating control snapshot while expired; it must suspend too.
    let snap_done = Arc::new(AtomicBool::new(false));
    let snap_done_flag = snap_done.clone();
    let root_for_snap = root.clone();
    let snapper = std::thread::spawn(move || {
        let res = localreplica_csi::control::snapshot(&root_for_snap).map_err(|e| e.to_string());
        snap_done_flag.store(true, Ordering::SeqCst);
        res
    });

    // Wait 300ms while expired: zero disk I/O, zero control mutations, exporter stays alive.
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !write_done.load(Ordering::SeqCst),
        "NBD write must not execute while lease is expired"
    );
    assert!(
        !snap_done.load(Ordering::SeqCst),
        "online snapshot must not execute while lease is expired"
    );
    assert_eq!(std::fs::read(root.join("io-health"))?, b"0");
    assert_eq!(std::fs::read(root.join("state.json"))?, initial_state);
    assert!(!server_thread.is_finished());

    // Simulate apiserver recovery: lease renews before suspend_window elapses.
    lease.renew(Duration::from_secs(10));
    assert_eq!(writer.join().unwrap(), 0);
    assert!(snapper.join().unwrap().is_ok());
    assert_eq!(std::fs::read(root.join("io-health"))?, b"0");
    assert_eq!(req(&mut client, 0, 0, 4096, &[]).1, vec![99; 4096]);

    // Clean disconnect succeeds.
    req(&mut client, 2, 0, 0, &[]);
    server_thread.join().unwrap()?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_fence_and_stop_abort_suspended_exporter_immediately() -> Result<()> {
    use localreplica_csi::{
        kubernetes::writer_lease::WriterLease,
        nbd::{LeaseGuard, serve_fenced_with_guard},
    };
    use std::{
        os::unix::net::UnixStream,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    };

    // 1. Explicit fence aborts a suspended exporter immediately despite a 60s suspend_window.
    let t = tempfile::tempdir()?;
    let root = t.path().join("explicit-fence");
    let volume = Volume::init(&root, 8 << 20)?;
    let (server, _client) = UnixStream::pair()?;
    let lease = Arc::new(WriterLease::new(Duration::from_secs(10)));
    lease.expire();
    let lease_trigger = lease.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        lease_trigger.fence();
    });
    let start = Instant::now();
    let guard = LeaseGuard {
        suspend_window: Duration::from_secs(60),
        io_safety_margin: Duration::from_millis(100),
    };
    let err = serve_fenced_with_guard(server, volume, lease, None, guard)
        .await
        .unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "explicit fence took too long: {:?}",
        start.elapsed()
    );
    assert!(err.to_string().contains("fenced"), "{err:?}");
    assert_eq!(std::fs::read(root.join("io-health"))?, b"0");

    // 2. Explicit stop signal also aborts a suspended exporter immediately.
    let root2 = t.path().join("stop-signal");
    let volume2 = Volume::init(&root2, 8 << 20)?;
    let (server2, _client2) = UnixStream::pair()?;
    let lease2 = Arc::new(WriterLease::new(Duration::from_secs(10)));
    lease2.expire();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_trigger = stop.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        stop_trigger.store(true, Ordering::SeqCst);
    });
    let start2 = Instant::now();
    let err2 = serve_fenced_with_guard(server2, volume2, lease2, Some(stop), guard)
        .await
        .unwrap_err();
    assert!(
        start2.elapsed() < Duration::from_secs(2),
        "stop while suspended took too long: {:?}",
        start2.elapsed()
    );
    assert!(err2.to_string().contains("self-fenced"), "{err2:?}");
    assert_eq!(std::fs::read(root2.join("io-health"))?, b"0");
    Ok(())
}

#[test]
fn rolling_compaction_serves_io_while_merging_sealed_chain() -> Result<()> {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    };
    let t = tempfile::tempdir()?;
    let probe = std::os::unix::net::UnixListener::bind(t.path().join("probe.sock"))?;
    drop(probe);
    let root = t.path().join("online");
    let v = Volume::init(&root, 20 << 30)?;
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    // Fill enough immutable data to overlap the background work with client I/O.
    rt.block_on(v.write(0, &vec![37; 4 << 20]))?;
    for _ in 0..28 {
        v.snapshot()?;
    }
    rt.block_on(v.write(32 << 20, &[42; 512]))?;
    let (mut c, s) = UnixStream::pair()?;
    c.set_read_timeout(Some(Duration::from_secs(10)))?;
    let server = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(localreplica_csi::nbd::serve(s, v))
    });
    for _ in 0..200 {
        if root.join("control.sock").exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let finished = Arc::new(AtomicBool::new(false));
    let done = finished.clone();
    let path = root.clone();
    let rolling = std::thread::spawn(move || {
        let result = localreplica_csi::control::rolling_begin(&path).map_err(|e| e.to_string());
        done.store(true, Ordering::SeqCst);
        result
    });
    let mut requests = 0;
    let mut longest = Duration::ZERO;
    while !finished.load(Ordering::SeqCst) {
        let start = Instant::now();
        assert_eq!(req(&mut c, 1, 40 << 20, 512, &[91; 512]).0, 0);
        assert_eq!(req(&mut c, 0, 0, 512, &[]).1, vec![37; 512]);
        longest = longest.max(start.elapsed());
        requests += 1;
    }
    let result = rolling.join().unwrap().map_err(std::io::Error::other)?;
    assert_eq!(result["checkpoint"]["layers"].as_array().unwrap().len(), 2);
    assert!(requests > 1);
    assert!(longest < Duration::from_secs(2), "I/O pause {longest:?}");
    assert_eq!(req(&mut c, 0, 32 << 20, 512, &[]).1, vec![42; 512]);
    assert_eq!(req(&mut c, 0, 40 << 20, 512, &[]).1, vec![91; 512]);
    req(&mut c, 2, 0, 0, &[]);
    server.join().unwrap()?;
    let reopened = Volume::open(&root)?;
    assert_eq!(rt.block_on(reopened.read(40 << 20, 512))?, vec![91; 512]);
    eprintln!("background rolling: requests={requests}, longest={longest:?}");
    Ok(())
}
