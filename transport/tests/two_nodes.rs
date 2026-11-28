use std::{
    fs::{self, File},
    io::{self, BufReader},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering::SeqCst},
    },
    time::Duration,
};

use dmf_protocol::{self as wire, PAGE, batch};
use dmf_transport::{Link, Provider, configs};
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{ClientConfig, RootCertStore, ServerConfig},
};

fn tls(root: &Path, name: &str) -> (TlsConnector, TlsAcceptor) {
    let (client, server) = tls_configs(root, name);
    (client.into(), server.into())
}

fn tls_configs(root: &Path, name: &str) -> (Arc<ClientConfig>, Arc<ServerConfig>) {
    configs(
        &root.join("ca.pem"),
        &root.join(name).join("node.pem"),
        &root.join(name).join("node.key"),
    )
    .unwrap()
}

fn write_pki(root: &Path, names: &[&str]) {
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca, ca_key);
    fs::write(root.join("ca.pem"), ca_cert.pem()).unwrap();
    for name in names {
        let dir = root.join(name);
        fs::create_dir(&dir).unwrap();
        let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ClientAuth,
            ExtendedKeyUsagePurpose::ServerAuth,
        ];
        let key = KeyPair::generate().unwrap();
        fs::write(
            dir.join("node.pem"),
            params.signed_by(&key, &issuer).unwrap().pem(),
        )
        .unwrap();
        fs::write(dir.join("node.key"), key.serialize_pem()).unwrap();
    }
}

async fn until<T>(mut probe: impl FnMut() -> Option<T>) -> T {
    timeout(Duration::from_secs(6), async {
        loop {
            if let Some(value) = probe() {
                return value;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn mutually_authenticated_nodes_exchange_and_reclaim_ram() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    write_pki(root, &["a.dmf.test", "b.dmf.test"]);
    let (a_client, a_server) = tls(root, "a.dmf.test");
    let (b_client, b_server) = tls(root, "b.dmf.test");
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    let a_ram = Arc::new(Provider::new(2).unwrap());
    let b_ram = Arc::new(Provider::new(1).unwrap());
    let a_task = tokio::spawn(a_ram.clone().listen(a, a_server));
    let b_task = tokio::spawn(b_ram.clone().listen(b, b_server));
    let limit = Duration::from_secs(1);
    let bad = Link::new(
        "wrong.dmf.test".into(),
        vec![b_addr],
        None,
        a_client.clone(),
        limit,
    )
    .unwrap();
    let bad_task = tokio::spawn(bad.clone().monitor());
    until(|| (bad.snapshot().errors > 0).then_some(())).await;
    assert!(bad.snapshot().generation.is_none());
    bad_task.abort();

    let mut roots = RootCertStore::empty();
    let mut ca = BufReader::new(File::open(root.join("ca.pem")).unwrap());
    for cert in rustls_pemfile::certs(&mut ca) {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols.push(dmf_protocol::ALPN.to_vec());
    let unauthenticated = Link::new(
        "b.dmf.test".into(),
        vec![b_addr],
        None,
        TlsConnector::from(Arc::new(cfg)),
        limit,
    )
    .unwrap();
    assert!(unauthenticated.sample().await.is_err());
    assert!(unauthenticated.snapshot().generation.is_none());

    let a_to_b = Link::new("b.dmf.test".into(), vec![b_addr], None, a_client, limit).unwrap();
    let b_to_a = Link::new("a.dmf.test".into(), vec![a_addr], None, b_client, limit).unwrap();
    let a_monitor = tokio::spawn(a_to_b.clone().monitor());
    let b_monitor = tokio::spawn(b_to_a.clone().monitor());
    let a_generation = until(|| a_to_b.snapshot().generation).await;
    let b_generation = until(|| b_to_a.snapshot().generation).await;
    let sent = [0x9b; PAGE];
    assert!(a_to_b.put(a_generation, 17, &sent, true).await);
    assert_eq!(a_to_b.get(a_generation, 17).await, Some(sent));
    assert!(!a_to_b.put(a_generation, 19, &sent, true).await);
    assert!(b_to_a.put(b_generation, 17, &[0x33; PAGE], true).await);
    assert_eq!(b_to_a.get(b_generation, 17).await, Some([0x33; PAGE]));
    assert_eq!(a_to_b.get(a_generation, 17).await, Some(sent));
    assert_eq!(b_ram.capacity().free_pages, 0);
    a_monitor.abort();
    let _ = a_monitor.await;
    drop(a_to_b);
    until(|| (b_ram.capacity().free_pages == 1).then_some(())).await;
    b_to_a.free(b_generation, 17).await;
    assert_eq!(a_ram.capacity().free_pages, 2);
    b_monitor.abort();
    a_task.abort();
    b_task.abort();
}

#[tokio::test]
async fn partial_batches_and_concurrent_operations_work_with_both_alpn_versions() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    write_pki(root, &["a.dmf.test", "b.dmf.test"]);
    let (client, _) = tls(root, "a.dmf.test");

    for version in [1, 2] {
        let (_, mut server) = tls_configs(root, "b.dmf.test");
        if version == 1 {
            Arc::make_mut(&mut server).alpn_protocols = vec![wire::ALPN.to_vec()];
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let link = Link::new(
            "b.dmf.test".into(),
            vec![listener.local_addr().unwrap()],
            None,
            client.clone(),
            Duration::from_secs(1),
        )
        .unwrap();
        let provider = Arc::new(Provider::new(2).unwrap());
        let task = tokio::spawn(provider.clone().listen(listener, server.into()));
        let snapshot = link.sample().await.unwrap();
        let generation = snapshot.generation.unwrap();
        assert_eq!(snapshot.protocol_version, Some(version));

        let first = [0x11; PAGE];
        let second = [0x22; PAGE];
        let third = [0x33; PAGE];
        assert_eq!(
            link.put_batch(generation, &[(10, &first), (20, &second), (30, &third)])
                .await,
            Some(vec![true, true, false])
        );
        assert_eq!(
            link.put_batch(generation, &[(30, &first), (10, &third)])
                .await,
            Some(vec![false, true])
        );
        let (left, right) = tokio::join!(
            link.get_batch(generation, &[30, 10]),
            link.get_batch(generation, &[20, 10]),
        );
        assert_eq!(left, Some(vec![None, Some(third)]));
        assert_eq!(right, Some(vec![Some(second), Some(third)]));
        assert_eq!(provider.capacity().free_pages, 0);

        link.free_batch(generation, &[10, 31]).await;
        assert_eq!(provider.capacity().free_pages, 1);
        assert_eq!(
            link.get_batch(generation, &[10, 20]).await,
            Some(vec![None, Some(second)])
        );
        assert_eq!(
            link.put_batch(generation, &[(30, &third), (30, &second)])
                .await,
            None
        );
        assert_eq!(link.snapshot().generation, Some(generation));
        task.abort();
    }
}

#[derive(Default)]
struct Faults {
    block_probe: AtomicBool,
    probe_started: Notify,
    continue_probe: Notify,
    data_mode: AtomicU8,
    data_started: Notify,
    continue_data: Notify,
}

async fn serve_faults(
    connection: TcpStream,
    acceptor: TlsAcceptor,
    faults: Arc<Faults>,
) -> io::Result<()> {
    let mut stream = acceptor.accept(connection).await?;
    while let Ok(request) = wire::recv(&mut stream).await {
        let response = match request[0] {
            wire::PING => {
                let mut response = vec![wire::OK];
                response.extend_from_slice(&2u64.to_be_bytes());
                response.extend_from_slice(&2u64.to_be_bytes());
                response
            }
            wire::PROBE_DOWN => {
                if faults.block_probe.swap(false, SeqCst) {
                    faults.probe_started.notify_one();
                    faults.continue_probe.notified().await;
                }
                vec![wire::OK; wire::PROBE + 1]
            }
            wire::PROBE_UP => vec![wire::OK],
            batch::GET_BATCH => match faults.data_mode.swap(0, SeqCst) {
                1 => {
                    stream.write_u32(3).await?;
                    stream.write_all(&[2]).await?;
                    stream.flush().await?;
                    faults.data_started.notify_one();
                    // Leave a PARTIAL frame on the wire until the caller drops the TLS stream.
                    stream.read_u8().await?;
                    return Err(wire::invalid());
                }
                2 => vec![2, wire::MISSING],
                3 => {
                    faults.data_started.notify_one();
                    faults.continue_data.notified().await;
                    batch::encode_get_reply(&[None, None])?
                }
                _ => batch::encode_get_reply(&[None, None])?,
            },
            _ => return Err(wire::invalid()),
        };
        wire::send(&mut stream, &response).await?;
    }
    Ok(())
}

#[tokio::test]
async fn probe_isolation_and_cancellations_preserve_data_alignment() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    write_pki(root, &["a.dmf.test", "b.dmf.test"]);
    let (client, _) = tls(root, "a.dmf.test");
    let (_, acceptor) = tls(root, "b.dmf.test");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = Link::new(
        "b.dmf.test".into(),
        vec![listener.local_addr().unwrap()],
        None,
        client,
        Duration::from_millis(600),
    )
    .unwrap();
    let faults = Arc::new(Faults::default());
    let server_faults = faults.clone();
    let server = tokio::spawn(async move {
        let mut peers = JoinSet::new();
        loop {
            let (connection, _) = listener.accept().await.unwrap();
            peers.spawn(serve_faults(
                connection,
                acceptor.clone(),
                server_faults.clone(),
            ));
        }
    });
    let generation = link.sample().await.unwrap().generation.unwrap();

    faults.block_probe.store(true, SeqCst);
    let sample_link = link.clone();
    let sampling = tokio::spawn(async move { sample_link.sample().await });
    timeout(Duration::from_secs(1), faults.probe_started.notified())
        .await
        .unwrap();
    assert_eq!(
        link.get_batch(generation, &[1, 2]).await,
        Some(vec![None, None])
    );
    faults.continue_probe.notify_one();
    sampling.await.unwrap().unwrap();

    faults.data_mode.store(3, SeqCst);
    let active_link = link.clone();
    let active = tokio::spawn(async move { active_link.get_batch(generation, &[1, 2]).await });
    timeout(Duration::from_secs(1), faults.data_started.notified())
        .await
        .unwrap();
    let queued_link = link.clone();
    let queued = tokio::spawn(async move { queued_link.get_batch(generation, &[2, 3]).await });
    sleep(Duration::from_millis(10)).await;
    queued.abort();
    assert!(queued.await.unwrap_err().is_cancelled());
    assert_eq!(link.snapshot().generation, Some(generation));
    faults.continue_data.notify_one();
    assert_eq!(active.await.unwrap(), Some(vec![None, None]));

    faults.data_mode.store(1, SeqCst);
    let active_link = link.clone();
    let active = tokio::spawn(async move { active_link.get_batch(generation, &[1, 2]).await });
    timeout(Duration::from_secs(1), faults.data_started.notified())
        .await
        .unwrap();
    active.abort();
    assert!(active.await.unwrap_err().is_cancelled());
    assert!(link.snapshot().generation.is_none());

    let next = link.sample().await.unwrap().generation.unwrap();
    assert!(next > generation);
    assert_eq!(link.get_batch(generation, &[1, 2]).await, None);
    assert_eq!(link.get_batch(next, &[1, 2]).await, Some(vec![None, None]));
    faults.data_mode.store(2, SeqCst);
    assert_eq!(link.get_batch(next, &[1, 2]).await, None);
    assert!(link.snapshot().generation.is_none());

    let third = link.sample().await.unwrap().generation.unwrap();
    faults.data_mode.store(1, SeqCst);
    assert_eq!(link.get_batch(third, &[1, 2]).await, None);
    assert!(link.snapshot().generation.is_none());
    assert!(link.snapshot().last_error.unwrap().contains("timed out"));

    server.abort();
}
