use std::{path::Path, time::Duration};

use super::*;

const DISK_SIZE: u64 = (4 * PAGE) as u64;

fn pool(path: &Path) -> Pool {
    Pool::new(DISK_SIZE, 1, vec![], path, Duration::from_millis(1)).unwrap()
}

async fn connect(pool: Pool) -> (UnixStream, tokio::task::JoinHandle<(Pool, io::Result<()>)>) {
    let (mut client, server) = UnixStream::pair().unwrap();
    let task = tokio::spawn(async move {
        let mut pool = pool;
        let result = transmit(server, &mut pool).await;
        (pool, result)
    });
    let mut magic = [0; 8];
    client.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, LOCAL_MAGIC);
    assert_eq!(client.read_u64().await.unwrap(), DISK_SIZE);
    (client, task)
}

async fn request(
    client: &mut UnixStream,
    command: u16,
    flags: u16,
    cookie: u64,
    offset: u64,
    length: usize,
) {
    let mut header = [0; 28];
    header[..4].copy_from_slice(&REQUEST.to_be_bytes());
    header[4..6].copy_from_slice(&flags.to_be_bytes());
    header[6..8].copy_from_slice(&command.to_be_bytes());
    header[8..16].copy_from_slice(&cookie.to_be_bytes());
    header[16..24].copy_from_slice(&offset.to_be_bytes());
    header[24..].copy_from_slice(&(length as u32).to_be_bytes());
    client.write_all(&header).await.unwrap();
}

async fn reply(client: &mut UnixStream, cookie: u64, errno: i32) {
    assert_eq!(client.read_u32().await.unwrap(), REPLY);
    assert_eq!(client.read_u32().await.unwrap(), errno as u32);
    assert_eq!(client.read_u64().await.unwrap(), cookie);
}

#[tokio::test]
async fn pipelined_reads_follow_writes_and_flush_barriers() {
    let root = tempfile::tempdir_in(".").unwrap();
    let shadow = root.path().join("backup");
    let (mut client, task) = connect(pool(&shadow)).await;

    // Queue writes, a barrier and a read on the socket before waiting for any reply.
    let earlier = [0x16; PAGE];
    let latest = [0x47; PAGE];
    let disk_page = [0x39; PAGE];
    request(&mut client, WRITE, FUA, 17, 0, PAGE).await;
    client.write_all(&earlier).await.unwrap();
    request(&mut client, WRITE, 0, 29, 0, PAGE).await;
    client.write_all(&latest).await.unwrap();
    request(&mut client, WRITE, 0, 30, PAGE as u64, PAGE).await;
    client.write_all(&disk_page).await.unwrap();
    request(&mut client, FLUSH, 0, 43, 0, 0).await;
    request(&mut client, READ, 0, 53, 0, 2 * PAGE).await;
    request(&mut client, READ, 0, 54, (2 * PAGE) as u64, PAGE).await;

    for cookie in [17, 29, 30, 43, 53] {
        reply(&mut client, cookie, 0).await;
    }
    let mut output = [0; 2 * PAGE];
    client.read_exact(&mut output).await.unwrap();
    assert_eq!(output[..PAGE], latest);
    assert_eq!(output[PAGE..], disk_page);
    assert_eq!(std::fs::read(&shadow).unwrap()[..2 * PAGE], output);

    reply(&mut client, 54, 0).await;
    // This read can reuse a buffer that previously contained written data.
    client.read_exact(&mut output[..PAGE]).await.unwrap();
    assert!(output[..PAGE].iter().all(|&byte| byte == 0));

    request(&mut client, DISC, 0, 55, 0, 0).await;
    task.await.unwrap().1.unwrap();
    assert_eq!(client.read(&mut output).await.unwrap(), 0);
}

#[tokio::test]
async fn shadow_read_failure_sends_errno_without_uninitialized_payload() {
    let root = tempfile::tempdir_in(".").unwrap();
    let shadow = root.path().join("backup");
    let (mut client, task) = connect(pool(&shadow)).await;
    OpenOptions::new()
        .write(true)
        .open(&shadow)
        .unwrap()
        .set_len(0)
        .unwrap();
    request(&mut client, READ, 0, 1, 0, PAGE).await;
    request(&mut client, FLUSH, 0, 2, 0, 0).await;
    reply(&mut client, 1, libc::EIO).await;
    reply(&mut client, 2, 0).await;

    request(&mut client, DISC, 0, 3, 0, 0).await;
    let (pool, result) = task.await.unwrap();
    result.unwrap();
    assert_eq!(pool.counters().report().io_errors, 1);
}

#[tokio::test]
async fn rejected_and_truncated_payloads_preserve_the_previous_page() {
    let root = tempfile::tempdir_in(".").unwrap();
    let shadow = root.path().join("backup");
    let (mut client, task) = connect(pool(&shadow)).await;
    let committed = [0x24; PAGE];
    request(&mut client, WRITE, FUA, 1, 0, PAGE).await;
    client.write_all(&committed).await.unwrap();
    reply(&mut client, 1, 0).await;

    request(&mut client, WRITE, 0x8000, 3, 0, PAGE).await;
    client.write_all(&[0x65; PAGE]).await.unwrap();
    request(&mut client, WRITE, 0, 4, 7, PAGE + 21).await;
    client.write_all(&[0x78; PAGE + 21]).await.unwrap();
    request(&mut client, READ, 0, 6, 0, PAGE).await;
    reply(&mut client, 3, libc::EINVAL).await;
    reply(&mut client, 4, libc::EINVAL).await;
    reply(&mut client, 6, 0).await;
    let mut output = [0; PAGE];
    client.read_exact(&mut output).await.unwrap();
    assert_eq!(output, committed);

    request(&mut client, WRITE, FUA, 7, 0, PAGE).await;
    client.write_all(&[0x55; PAGE / 2]).await.unwrap();
    drop(client);
    let (pool, error) = task.await.unwrap();
    assert_eq!(error.unwrap_err().kind(), ErrorKind::UnexpectedEof);

    let (mut client, task) = connect(pool).await;
    request(&mut client, READ, 0, 9, 0, PAGE).await;
    reply(&mut client, 9, 0).await;
    client.read_exact(&mut output).await.unwrap();
    assert_eq!(output, committed);
    assert_eq!(std::fs::read(&shadow).unwrap()[..PAGE], committed);
    request(&mut client, DISC, 0, 10, 0, 0).await;
    task.await.unwrap().1.unwrap();
}

#[tokio::test]
async fn oversized_write_frame_is_refused_without_its_payload() {
    let root = tempfile::tempdir_in(".").unwrap();
    let (mut client, task) = connect(pool(&root.path().join("backup"))).await;
    request(&mut client, WRITE, 0, 4, 0, MAX_REQUEST + PAGE).await;
    // Keep the connection open. Acceptance must not wait for the oversized payload.
    let (_, result) = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
}
