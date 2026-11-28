use super::*;

#[tokio::test]
async fn local_first_and_shadow_preserves_acknowledged_data() {
    let root = tempfile::tempdir_in(".").unwrap();
    let path = root.path().join("fresh");
    let mut pool = Pool::new(
        3 * PAGE as u64,
        1,
        vec![],
        &path,
        Duration::from_millis(100),
    )
    .unwrap();
    assert_eq!(pool.read(0, 3 * PAGE).await.unwrap(), vec![0; 3 * PAGE]);
    let mut data = vec![0x1a; PAGE];
    data.extend(vec![0xb2; PAGE]);
    pool.write(0, data.clone(), true).await.unwrap();
    assert_eq!(pool.read(0, 2 * PAGE).await.unwrap(), data);
    let report = pool.counters().report();
    assert_eq!(report.local_writes, 1);
    assert_eq!(report.local_reads, 1);
    assert_eq!(report.shadow_only_writes, 1);
    assert_eq!(report.shadow_reads, 4);
    assert!(pool.read(512, PAGE).await.is_err());
    assert!(pool.read(u64::MAX - PAGE as u64 + 1, PAGE).await.is_err());
    assert!(pool.write(0, vec![1; 512], false).await.is_err());
    pool.flush().await.unwrap();
    assert_eq!(&std::fs::read(&path).unwrap()[..2 * PAGE], data);
    assert!(Pool::new(3 * PAGE as u64, 0, vec![], &path, Duration::ZERO).is_err());
    assert_eq!(&std::fs::read(&path).unwrap()[..2 * PAGE], data);
}

#[tokio::test]
async fn promotes_hot_pages_with_bounded_eviction_and_correct_overwrites() {
    let root = tempfile::tempdir_in(".").unwrap();
    let mut pool = Pool::new(
        4 * PAGE as u64,
        1,
        vec![],
        &root.path().join("fresh"),
        Duration::from_millis(100),
    )
    .unwrap();
    let mut input = vec![0x13; PAGE];
    input.extend(vec![0x71; PAGE]);
    pool.write(0, input.clone(), true).await.unwrap();

    let cold = pool.read(PAGE as u64, PAGE).await.unwrap();
    assert_eq!(cold, &input[PAGE..]);
    assert_eq!(pool.counters().report().local_promotions, 0);
    assert_eq!(pool.read(PAGE as u64, PAGE).await.unwrap(), cold);
    let report = pool.counters().report();
    assert_eq!(report.local_promotions, 1);
    assert_eq!(report.local_evictions, 1);
    assert_eq!(report.local_slots, 1);
    assert_eq!(pool.read(PAGE as u64, PAGE).await.unwrap(), cold);
    assert_eq!(pool.counters().report().local_reads, 1);
    assert_eq!(pool.read(0, PAGE).await.unwrap(), &input[..PAGE]);

    pool.write(PAGE as u64, vec![0x4a; PAGE], true)
        .await
        .unwrap();
    assert_eq!(
        pool.read(PAGE as u64, PAGE).await.unwrap(),
        vec![0x4a; PAGE]
    );
}

#[tokio::test]
async fn failed_direct_write_fences_old_cached_bytes() {
    let root = tempfile::tempdir_in(".").unwrap();
    let path = root.path().join("fresh");
    let mut pool = Pool::new(2 * PAGE as u64, 1, vec![], &path, Duration::ZERO).unwrap();
    pool.write(0, vec![0x17; PAGE], true).await.unwrap();
    assert_eq!(pool.read(0, PAGE).await.unwrap(), vec![0x17; PAGE]);
    pool.shadow = Arc::new(Shadow::from_file(std::fs::File::open(&path).unwrap()));

    assert_eq!(
        pool.write(0, vec![0x81; PAGE], true)
            .await
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EBADF)
    );
    assert_eq!(
        pool.read(0, PAGE).await.unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(
        pool.flush().await.unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
}

async fn park_disk_worker() -> (std::sync::mpsc::Sender<()>, JoinHandle<()>) {
    let (ready, started) = tokio::sync::oneshot::channel();
    let (release, parked) = std::sync::mpsc::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        ready.send(()).unwrap();
        parked.recv_timeout(Duration::from_secs(4)).unwrap();
    });
    started.await.unwrap();
    (release, blocker)
}

#[test]
fn cancelled_write_or_flush_cannot_be_overtaken_by_later_io() {
    use std::{future::Future, task::Poll};
    let root = tempfile::tempdir_in(".").unwrap();
    let path = root.path().join("fresh");
    let mut pool = Pool::new(2 * PAGE as u64, 1, vec![], &path, Duration::ZERO).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        pool.write(0, vec![0x17; PAGE], true).await.unwrap();
        let (release, blocker) = park_disk_worker().await;
        let mut pending = Box::pin(pool.write(0, vec![0xae; PAGE], false));
        std::future::poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(pending);

        let mut flush = Box::pin(pool.flush());
        std::future::poll_fn(|cx| {
            assert!(flush.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        release.send(()).unwrap();
        blocker.await.unwrap();
        flush.await.unwrap();
        assert_eq!(pool.read(0, PAGE).await.unwrap(), vec![0xae; PAGE]);
        assert_eq!(&std::fs::read(&path).unwrap()[..PAGE], vec![0xae; PAGE]);

        let (release, blocker) = park_disk_worker().await;
        let mut flush = Box::pin(pool.flush());
        std::future::poll_fn(|cx| {
            assert!(flush.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(flush);
        assert!(pool.pending_disk.is_some());
        let mut next = Box::pin(pool.write(0, vec![0x03; PAGE], true));
        std::future::poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        release.send(()).unwrap();
        blocker.await.unwrap();
        next.await.unwrap();
        assert_eq!(pool.read(0, PAGE).await.unwrap(), vec![0x03; PAGE]);
    });
}

#[tokio::test]
async fn failed_flush_fences_previously_cached_pages() {
    let root = tempfile::tempdir_in(".").unwrap();
    let path = root.path().join("fresh");
    let mut pool = Pool::new(2 * PAGE as u64, 1, vec![], &path, Duration::ZERO).unwrap();
    pool.write(0, vec![0x17; PAGE], false).await.unwrap();
    pool.shadow = Arc::new(Shadow::from_file(std::fs::File::open("/dev/null").unwrap()));

    assert!(pool.flush().await.is_err());
    assert_eq!(
        pool.flush().await.unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(
        pool.read(0, PAGE).await.unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
}

#[tokio::test]
async fn concurrent_consumers_survive_partial_capacity_and_provider_loss() {
    use dmf_transport::{Provider, configs};
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        KeyUsagePurpose,
    };
    use tokio::net::TcpListener;

    let root = tempfile::tempdir_in(".").unwrap();
    let name = "peer.dmf.test";
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca_key = KeyPair::generate().unwrap();
    let ca_file = root.path().join("ca");
    std::fs::write(&ca_file, ca.self_signed(&ca_key).unwrap().pem()).unwrap();
    let issuer = Issuer::new(ca, ca_key);

    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let cert_file = root.path().join("cert");
    let key_file = root.path().join("key");
    std::fs::write(&key_file, key.serialize_pem()).unwrap();
    std::fs::write(&cert_file, params.signed_by(&key, &issuer).unwrap().pem()).unwrap();
    let (client, server) = configs(&ca_file, &cert_file, &key_file).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let provider = Arc::new(Provider::new(3).unwrap());
    let server_task = tokio::spawn(provider.clone().listen(listener, server.into()));
    let deadline = Duration::from_secs(1);
    let link_a = Link::new(
        name.to_string(),
        vec![addr],
        None,
        client.clone().into(),
        deadline,
    )
    .unwrap();
    let link_b = Link::new(name.to_string(), vec![addr], None, client.into(), deadline).unwrap();
    let (a_ready, b_ready) = tokio::join!(link_a.sample(), link_b.sample());
    assert!(a_ready.unwrap().generation.is_some());
    assert!(b_ready.unwrap().generation.is_some());

    let mut a = Pool::new(
        2 * PAGE as u64,
        0,
        vec![link_a],
        &root.path().join("a"),
        deadline,
    )
    .unwrap();
    let mut b = Pool::new(
        2 * PAGE as u64,
        0,
        vec![link_b],
        &root.path().join("b"),
        deadline,
    )
    .unwrap();
    let a_data = vec![0x32; 2 * PAGE];
    let b_data = vec![0x74; 2 * PAGE];
    let (a_write, b_write) = tokio::join!(
        a.write(0, a_data.clone(), true),
        b.write(0, b_data.clone(), true),
    );
    a_write.unwrap();
    b_write.unwrap();
    let a_metrics = a.counters().report();
    let b_metrics = b.counters().report();
    assert_eq!(a_metrics.remote_writes + b_metrics.remote_writes, 3);
    assert_eq!(
        a_metrics.shadow_only_writes + b_metrics.shadow_only_writes,
        1
    );
    assert_eq!(provider.capacity().free_pages, 0);

    let (a_read, b_read) = tokio::join!(a.read(0, 2 * PAGE), b.read(0, 2 * PAGE));
    assert_eq!(a_read.unwrap(), a_data);
    assert_eq!(b_read.unwrap(), b_data);
    assert_eq!(
        a.counters().report().remote_reads + b.counters().report().remote_reads,
        3
    );

    let (all_remote, expected) = if a_metrics.remote_writes == 2 {
        (&mut a, &a_data)
    } else {
        (&mut b, &b_data)
    };
    assert!(all_remote.disk_reads.estimate(2).is_none());
    assert_eq!(&all_remote.read(0, 2 * PAGE).await.unwrap(), expected);
    assert!(all_remote.disk_reads.estimate(2).is_some());
    assert_eq!(all_remote.counters().report().adaptive_disk_reads, 2);

    server_task.abort();
    let _ = server_task.await;
    let a_next = vec![0xa1; 2 * PAGE];
    let b_next = vec![0xb3; 2 * PAGE];
    let (a_write, b_write) = tokio::join!(
        a.write(0, a_next.clone(), false),
        b.write(0, b_next.clone(), true),
    );
    a_write.unwrap();
    b_write.unwrap();
    a.flush().await.unwrap();
    assert_eq!(a.read(0, 2 * PAGE).await.unwrap(), a_next);
    assert_eq!(b.read(0, 2 * PAGE).await.unwrap(), b_next);
    assert_eq!(std::fs::read(root.path().join("a")).unwrap(), a_next);
    assert_eq!(std::fs::read(root.path().join("b")).unwrap(), b_next);
}

#[tokio::test]
async fn repeated_scans_do_not_evict_resident_small_reads() {
    let root = tempfile::tempdir_in(".").unwrap();
    let mut pool = Pool::new(
        12 * PAGE as u64,
        1,
        vec![],
        &root.path().join("fresh"),
        Duration::from_millis(100),
    )
    .unwrap();
    pool.write(0, vec![0x4a; PAGE], true).await.unwrap();
    pool.write(PAGE as u64, vec![0x26; 9 * PAGE], true)
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            pool.read(PAGE as u64, 9 * PAGE).await.unwrap(),
            vec![0x26; 9 * PAGE]
        );
    }
    assert_eq!(pool.read(0, PAGE).await.unwrap(), vec![0x4a; PAGE]);
    let report = pool.counters().report();
    assert_eq!(report.local_reads, 1);
    assert_eq!(report.local_evictions, 0);
}
