use localreplica_csi::{Result, State, Volume, transport};
use std::{
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    thread,
};
struct Cut {
    socket: UnixStream,
    left: usize,
    corrupt: bool,
}
impl Read for Cut {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.socket.read(b)
    }
}
impl Write for Cut {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        if self.left == 0 {
            return Err(io::Error::other("injected disconnect"));
        }
        let n = b.len().min(self.left);
        self.left -= n;
        if self.corrupt && n == 65536 {
            let mut b = b[..n].to_vec();
            b[0] ^= 1;
            self.corrupt = false;
            self.socket.write(&b)
        } else {
            self.socket.write(&b[..n])
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}
fn transfer(a: &Path, b: &Path, id: &str, limit: usize, corrupt: bool) -> (Result<State>, bool) {
    let (tx, mut rx) = UnixStream::pair().unwrap();
    let b = b.to_owned();
    let id = id.to_owned();
    let receive = thread::spawn(move || match transport::receive(&b, &id, &mut rx) {
        Ok(_) => true,
        Err(e) => {
            eprintln!("receiver: {e}");
            false
        }
    });
    let mut tx = Cut {
        socket: tx,
        left: limit,
        corrupt,
    };
    let sent = transport::send(a, &mut tx);
    if let Err(e) = &sent {
        eprintln!("sender: {e}");
    }
    drop(tx);
    (sent, receive.join().unwrap())
}
#[tokio::test(flavor = "current_thread")]
async fn interrupted_online_transfer_resumes_and_ack_is_exact() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &vec![9; 1 << 20]).await?;
    let checkpoint = v.rolling_begin(8).await?;
    v.write(0, &[7; 512]).await?;
    let (sent, received) = transfer(&a, &b, &checkpoint.volume_id, 100000, false);
    assert!(sent.is_err());
    assert!(!received);
    assert!(!b.join("state.json").exists());
    assert!(a.join("pins/internal-rolling.json").exists());
    let partial = std::fs::read_dir(&b)?
        .filter_map(|e| e.ok())
        .find(|e| e.path().extension().is_some_and(|x| x == "partial"))
        .unwrap();
    assert!(partial.metadata()?.len() > 0);
    // Simulate death after a partial disk write but before committing progress.
    // An incomplete temporary sidecar must not supersede the durable sidecar.
    let committed = partial.metadata()?.len();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(partial.path())?;
    file.write_all(&[88; 137])?;
    file.sync_all()?;
    std::fs::write(partial.path().with_extension("partial.progress.tmp"), b"{")?;
    assert_eq!(partial.metadata()?.len(), committed + 137);
    let (sent, received) = transfer(&a, &b, &checkpoint.volume_id, usize::MAX, false);
    assert!(received);
    let ack = sent?;
    // Simulate lost acknowledgement at owner: retry a fully published checkpoint.
    assert!(a.join("pins/internal-rolling.json").exists());
    let (again, received) = transfer(&a, &b, &checkpoint.volume_id, usize::MAX, false);
    assert!(received);
    assert_eq!(again?.checkpoint_seq, ack.checkpoint_seq);
    let mut wrong = ack.clone();
    wrong.checkpoint_seq += 1;
    assert!(v.rolling_ack(&wrong).is_err());
    v.rolling_ack(&ack)?;
    assert!(!a.join("pins/internal-rolling.json").exists());
    let f = Volume::open(&b)?;
    assert_eq!(f.read(0, 512).await?, vec![9; 512]);
    assert_eq!(v.read(0, 512).await?, vec![7; 512]);
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn corruption_and_wrong_identity_never_publish() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &vec![3; 1 << 20]).await?;
    let s = v.rolling_begin(8).await?;
    let (sent, received) = transfer(&a, &b, "another-volume", usize::MAX, false);
    assert!(sent.is_err());
    assert!(!received);
    let (sent, received) = transfer(&a, &b, &s.volume_id, usize::MAX, true);
    assert!(sent.is_err());
    assert!(!received);
    assert!(!b.join("state.json").exists());
    assert!(a.join("pins/internal-rolling.json").exists());
    let (sent, received) = transfer(&a, &b, &s.volume_id, usize::MAX, false);
    assert!(received);
    v.rolling_ack(&sent?)?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn mutual_tls_requires_trusted_client() -> Result<()> {
    use rustls::{
        ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
        pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName},
        server::WebPkiClientVerifier,
    };
    use std::sync::Arc;
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let v = Volume::init(&a, 8 << 20)?;
    let checkpoint = v.rolling_begin(8).await?;
    let mut params = rcgen::CertificateParams::new(vec![]);
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = rcgen::Certificate::from_params(params)?;
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(ca.serialize_der()?))?;
    let server = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let server_der = server.serialize_der_with_signer(&ca)?;
    let client = rcgen::generate_simple_self_signed(vec!["sender".into()])?;
    for trusted in [false, true] {
        let b = t.path().join(if trusted { "trusted" } else { "untrusted" });
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots.clone())).build()?;
        let server_config = ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![CertificateDer::from(server_der.clone())],
                PrivatePkcs8KeyDer::from(server.serialize_private_key_der()).into(),
            )?;
        let client_der = if trusted {
            client.serialize_der_with_signer(&ca)?
        } else {
            client.serialize_der()?
        };
        let client_config = ClientConfig::builder()
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(
                vec![CertificateDer::from(client_der)],
                PrivatePkcs8KeyDer::from(client.serialize_private_key_der()).into(),
            )?;
        let (tx, rx) = UnixStream::pair()?;
        let id = checkpoint.volume_id.clone();
        let dst = b.clone();
        let receiver = thread::spawn(move || {
            let conn = ServerConnection::new(Arc::new(server_config)).unwrap();
            transport::receive(&dst, &id, &mut StreamOwned::new(conn, rx)).is_ok()
        });
        let conn =
            ClientConnection::new(Arc::new(client_config), ServerName::try_from("localhost")?)?;
        let mut stream = StreamOwned::new(conn, tx);
        let sent = transport::send(&a, &mut stream);
        drop(stream);
        assert_eq!(sent.is_ok(), trusted);
        assert_eq!(receiver.join().unwrap(), trusted);
        assert_eq!(b.join("state.json").exists(), trusted);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn tcp_tls_disconnect_reconnect_and_repeated_publication() -> Result<()> {
    use std::net::{Shutdown, TcpListener, TcpStream};
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &vec![21; 1 << 20]).await?;
    let checkpoint = v.rolling_begin(8).await?;
    let mut params = rcgen::CertificateParams::new(vec![]);
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = rcgen::Certificate::from_params(params)?;
    let server = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let client = rcgen::generate_simple_self_signed(vec!["sender".into()])?;
    let ca_path = t.path().join("ca.pem");
    let server_cert = t.path().join("server.pem");
    let server_key = t.path().join("server-key.pem");
    let client_cert = t.path().join("client.pem");
    let client_key = t.path().join("client-key.pem");
    std::fs::write(&ca_path, ca.serialize_pem()?)?;
    std::fs::write(&server_cert, server.serialize_pem_with_signer(&ca)?)?;
    std::fs::write(&server_key, server.serialize_private_key_pem())?;
    std::fs::write(&client_cert, client.serialize_pem_with_signer(&ca)?)?;
    std::fs::write(&client_key, client.serialize_private_key_pem())?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    // Accept the interrupted connection, successful retry, then a lost-ack retry.
    let dst = b.clone();
    let id = checkpoint.volume_id.clone();
    let ca_file = ca_path.clone();
    let receiver = thread::spawn(move || {
        (0..3)
            .map(|_| {
                transport::receive_once_on(
                    &dst,
                    &listener,
                    &id,
                    &server_cert,
                    &server_key,
                    &ca_file,
                )
                .is_ok()
            })
            .collect::<Vec<_>>()
    });
    let proxy = TcpListener::bind("127.0.0.1:0")?;
    let proxy_addr = proxy.local_addr()?;
    let relay = thread::spawn(move || -> io::Result<()> {
        let (mut front, _) = proxy.accept()?;
        let mut back = TcpStream::connect(addr)?;
        let mut front_reply = front.try_clone()?;
        let mut back_reply = back.try_clone()?;
        let replies = thread::spawn(move || io::copy(&mut back_reply, &mut front_reply));
        io::copy(&mut (&mut front).take(150000), &mut back)?;
        let _ = front.shutdown(Shutdown::Both);
        let _ = back.shutdown(Shutdown::Both);
        let _ = replies.join();
        Ok(())
    });
    assert!(
        transport::push(
            &a,
            &proxy_addr.to_string(),
            "localhost",
            &client_cert,
            &client_key,
            &ca_path
        )
        .is_err()
    );
    relay.join().unwrap()?;
    assert!(!b.join("state.json").exists());
    assert!(a.join("pins/internal-rolling.json").exists());
    assert!(
        std::fs::read_dir(&b)?.filter_map(|e| e.ok()).any(|e| e
            .path()
            .extension()
            .is_some_and(|x| x == "partial")
            && e.metadata().is_ok_and(|m| m.len() > 0))
    );
    // Primary can keep writing after loss of the replication connection.
    v.write(0, &[22; 512]).await?;
    let ack = transport::push(
        &a,
        &addr.to_string(),
        "localhost",
        &client_cert,
        &client_key,
        &ca_path,
    )?;
    assert!(a.join("pins/internal-rolling.json").exists());
    let retry = transport::push(
        &a,
        &addr.to_string(),
        "localhost",
        &client_cert,
        &client_key,
        &ca_path,
    )?;
    assert_eq!(retry.checkpoint_seq, ack.checkpoint_seq);
    assert_eq!(receiver.join().unwrap(), vec![false, true, true]);
    v.rolling_ack(&retry)?;
    assert_eq!(Volume::open(&b)?.read(0, 512).await?, vec![21; 512]);
    assert_eq!(v.read(0, 512).await?, vec![22; 512]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn damaged_progress_preserves_published_checkpoint_and_source_pin() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &vec![1; 1 << 20]).await?;
    let first = v.rolling_begin(8).await?;
    let (sent, received) = transfer(&a, &b, &first.volume_id, usize::MAX, false);
    assert!(received);
    v.rolling_ack(&sent?)?;
    let published = std::fs::read(b.join("state.json"))?;
    v.write(0, &vec![2; 1 << 20]).await?;
    let next = v.rolling_begin(8).await?;
    let (sent, received) = transfer(&a, &b, &next.volume_id, 100000, false);
    assert!(sent.is_err());
    assert!(!received);
    let partial = std::fs::read_dir(&b)?
        .filter_map(|e| e.ok())
        .find(|e| e.path().extension().is_some_and(|x| x == "partial"))
        .unwrap()
        .path();
    let marker = partial.with_extension("partial.progress");
    let durable = std::fs::read(&marker)?;
    let len = std::fs::metadata(&partial)?.len();
    // A torn progress file fails closed, rather than trusting file length.
    std::fs::write(&marker, b"{")?;
    let (sent, received) = transfer(&a, &b, &next.volume_id, usize::MAX, false);
    assert!(sent.is_err());
    assert!(!received);
    assert_eq!(std::fs::metadata(&partial)?.len(), len);
    assert_eq!(std::fs::read(b.join("state.json"))?, published);
    std::fs::write(&marker, &durable)?;
    // Durable bytes unexpectedly missing is corruption, not an uncommitted tail.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&partial)?
        .set_len(len - 1)?;
    let (sent, received) = transfer(&a, &b, &next.volume_id, usize::MAX, false);
    assert!(sent.is_err());
    assert!(!received);
    assert_eq!(std::fs::read(b.join("state.json"))?, published);
    assert!(a.join("pins/internal-rolling.json").exists());
    assert_eq!(Volume::open(&b)?.read(0, 512).await?, vec![1; 512]);
    Ok(())
}
