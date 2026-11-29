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
