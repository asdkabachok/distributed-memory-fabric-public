use std::{
    fs::{self, File},
    io::BufReader,
    path::Path,
    sync::Arc,
    time::Duration,
};

use dmf_protocol::PAGE;
use dmf_transport::{Link, Provider, configs};
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{ClientConfig, RootCertStore},
};

fn tls(root: &Path, name: &str) -> (TlsConnector, TlsAcceptor) {
    let (client, server) = configs(
        &root.join("ca.pem"),
        &root.join(name).join("node.pem"),
        &root.join(name).join("node.key"),
    )
    .unwrap();
    (client.into(), server.into())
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
    let (a_client, a_server) = tls(&root, "a.dmf.test");
    let (b_client, b_server) = tls(&root, "b.dmf.test");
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
