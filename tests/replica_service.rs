use localreplica_csi::{
    Result, Volume,
    replica::{Receiver, TlsFiles},
};
use std::{fs, net::TcpListener, thread};
#[tokio::test(flavor = "current_thread")]
async fn shared_tls_endpoint_enforces_volume_assignment_and_peer_identity() -> Result<()> {
    let t = tempfile::tempdir()?;
    let source = t.path().join("source");
    let target = t.path().join("target");
    let owner = Volume::init(&source, 8 << 20)?;
    owner.write(0, &[43; 512]).await?;
    owner.rolling_begin(8).await?;
    let mut params = rcgen::CertificateParams::new(vec![]);
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = rcgen::Certificate::from_params(params)?;
    fs::write(t.path().join("ca.pem"), ca.serialize_pem()?)?;
    for node in ["primary", "follower"] {
        let cert = rcgen::generate_simple_self_signed(vec![node.into()])?;
        fs::write(
            t.path().join(format!("{node}.pem")),
            cert.serialize_pem_with_signer(&ca)?,
        )?;
        fs::write(
            t.path().join(format!("{node}.key")),
            cert.serialize_private_key_pem(),
        )?;
    }
    let client = TlsFiles::for_node(t.path(), "primary")?;
    let server = TlsFiles::for_node(t.path(), "follower")?;
    let receiver = Receiver::default();
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?.to_string();
    let service = receiver.clone();
    let worker = thread::spawn(move || {
        (0..5)
            .map(|_| service.accept_once(&listener, &server).is_ok())
            .collect::<Vec<_>>()
    });
    assert!(
        localreplica_csi::replica::push(&source, "vol-unknown", &address, "follower", &client)
            .is_err()
    );
    receiver.authorize("vol-a", &target, &"0".repeat(64))?;
    assert!(
        localreplica_csi::replica::push(&source, "vol-a", &address, "follower", &client).is_err()
    );
    assert!(!target.join("state.json").exists());
    receiver.delete("vol-a", &target)?;
    receiver.authorize("vol-a", &target, &client.fingerprint()?)?;
    let ack = localreplica_csi::replica::push(&source, "vol-a", &address, "follower", &client)?;
    assert_eq!(Volume::open(&target)?.read(0, 512).await?, vec![43; 512]);
    let retry = localreplica_csi::replica::push(&source, "vol-a", &address, "follower", &client)?;
    assert_eq!(ack.checkpoint_seq, retry.checkpoint_seq);
    receiver.delete("vol-a", &target)?;
    assert!(
        localreplica_csi::replica::push(&source, "vol-a", &address, "follower", &client).is_err()
    );
    assert!(!target.exists());
    assert!(source.join("pins/internal-rolling.json").exists());
    owner.rolling_ack(&ack)?;
    assert_eq!(
        worker.join().unwrap(),
        vec![false, false, true, true, false]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fanout_keeps_healthy_follower_advancing_and_lagging_follower_catches_up() -> Result<()> {
    use localreplica_csi::cluster::ReplicaPolicy;
    fn replicate(
        root: &std::path::Path,
        id: &str,
        policies: &[ReplicaPolicy],
        tls: &TlsFiles,
    ) -> Result<localreplica_csi::State> {
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    localreplica_csi::replica::replicate_many(root, id, policies, tls)
                        .map_err(|e| e.to_string())
                })
                .join()
                .unwrap()
        })
        .map_err(|e| std::io::Error::other(e).into())
    }
    let t = tempfile::tempdir()?;
    let ca = rcgen::Certificate::from_params({
        let mut p = rcgen::CertificateParams::new(vec![]);
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        p
    })?;
    fs::write(t.path().join("ca.pem"), ca.serialize_pem()?)?;
    for name in ["primary", "b", "c"] {
        let cert = rcgen::generate_simple_self_signed(vec![name.into()])?;
        fs::write(
            t.path().join(format!("{name}.pem")),
            cert.serialize_pem_with_signer(&ca)?,
        )?;
        fs::write(
            t.path().join(format!("{name}.key")),
            cert.serialize_private_key_pem(),
        )?;
    }
    let tls = TlsFiles::for_node(t.path(), "primary")?;
    let source = t.path().join("source");
    let v = Volume::init(&source, 8 << 20)?;
    v.write(0, &[11; 512]).await?;
    drop(v);
    let mut policies = Vec::new();
    let mut handles = Vec::new();
    for (name, requests) in [("b", 3), ("c", 2)] {
        let receiver = Receiver::default();
        receiver.authorize("vol-multi", &t.path().join(name), &tls.fingerprint()?)?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        policies.push(ReplicaPolicy {
            node_id: name.into(),
            address: listener.local_addr()?.to_string(),
            server_name: name.into(),
            primary_certificate_sha256: tls.fingerprint()?,
            interval_seconds: 1,
        });
        let server = TlsFiles::for_node(t.path(), name)?;
        handles.push(thread::spawn(move || {
            for _ in 0..requests {
                receiver.accept_once(&listener, &server).unwrap();
            }
        }));
    }
    let first = replicate(&source, "vol-multi", &policies, &tls)?;
    for name in ["b", "c"] {
        let v = Volume::open(&t.path().join(name))?;
        assert_eq!(v.state()?.checkpoint_seq, first.checkpoint_seq);
        assert_eq!(v.read(0, 512).await?, vec![11; 512]);
    }
    let v = Volume::open(&source)?;
    v.write(0, &[22; 512]).await?;
    drop(v);
    let mut partially_offline = policies.clone();
    let closed = TcpListener::bind("127.0.0.1:0")?;
    partially_offline[1].address = closed.local_addr()?.to_string();
    drop(closed);
    let second = replicate(&source, "vol-multi", &partially_offline, &tls)?;
    assert!(second.checkpoint_seq > first.checkpoint_seq);
    assert_eq!(
        Volume::open(&t.path().join("b"))?.read(0, 512).await?,
        vec![22; 512]
    );
    assert_eq!(
        Volume::open(&t.path().join("c"))?.state()?.checkpoint_seq,
        first.checkpoint_seq
    );
    assert!(!source.join("pins/internal-rolling.json").exists());
    let v = Volume::open(&source)?;
    v.write(512, &[33; 512]).await?;
    drop(v);
    let third = replicate(&source, "vol-multi", &policies, &tls)?;
    assert!(third.checkpoint_seq > second.checkpoint_seq);
    for name in ["b", "c"] {
        let v = Volume::open(&t.path().join(name))?;
        assert_eq!(v.state()?.checkpoint_seq, third.checkpoint_seq);
        assert_eq!(v.read(0, 512).await?, vec![22; 512]);
        assert_eq!(v.read(512, 512).await?, vec![33; 512]);
    }
    for handle in handles {
        handle.join().unwrap();
    }
    // With every target down the durable pin remains, so retries cannot lose it.
    assert!(replicate(&source, "vol-multi", &partially_offline, &tls).is_err());
    assert!(source.join("pins/internal-rolling.json").exists());
    Ok(())
}
