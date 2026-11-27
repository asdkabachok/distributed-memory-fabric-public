use std::{
    fs::{self, OpenOptions},
    net::SocketAddr,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, FileTypeExt, MetadataExt, OpenOptionsExt},
    },
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::{Args, Subcommand};
use dmf_protocol::PAGE;
use dmf_transport::Link;
use memmap2::MmapMut;
use serde::Serialize;

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Benchmark TLS page RTT and a 256 KiB bandwidth probe.
    Link(LinkArgs),
    /// Measure a fresh file or overwrite an unused NBD/zram test device.
    Block(BlockArgs),
}

#[derive(Args)]
pub(crate) struct LinkArgs {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    peer: String,
    #[arg(long)]
    endpoint: SocketAddr,
    #[arg(long, default_value_t = 1024, value_parser = clap::value_parser!(u32).range(1..=100000))]
    operations: u32,
}

#[derive(Args)]
pub(crate) struct BlockArgs {
    /// New file on the NVMe filesystem. Fails if it exists.
    #[arg(
        long,
        conflicts_with = "scratch_device",
        required_unless_present = "scratch_device"
    )]
    file: Option<PathBuf>,
    /// Contents will be overwritten. Accepts only unused whole NBD or zram.
    #[arg(long)]
    scratch_device: Option<PathBuf>,
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u32).range(1..=1024))]
    mib: u32,
    #[arg(long, default_value = "4", value_parser = ["4", "128"])]
    block_kib: String,
    /// Fill pages with repeating data to exercise LZ4 compression.
    #[arg(long)]
    compressible: bool,
}

#[derive(Serialize)]
struct Sample {
    operations: usize,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    mib_per_sec: f64,
}

fn sample(mut times: Vec<Duration>, block: usize) -> Sample {
    let elapsed: Duration = times.iter().sum();
    times.sort_unstable();
    let quantile = |p: usize| {
        let index = (times.len() * p).div_ceil(100) - 1;
        times[index].as_secs_f64() * 1e6
    };
    Sample {
        operations: times.len(),
        p50_us: quantile(50),
        p95_us: quantile(95),
        p99_us: quantile(99),
        mib_per_sec: (times.len() * block) as f64 / elapsed.as_secs_f64() / (1024.0 * 1024.0),
    }
}

pub(crate) async fn link(args: LinkArgs) -> Result<()> {
    let config = crate::Config::load(&args.config)?;
    let (connector, _) = config.tls()?;
    let link = Link::new(
        args.peer,
        vec![args.endpoint],
        None,
        connector,
        Duration::from_millis(config.peer_timeout_ms),
    )?;
    let status = link.sample().await?;
    ensure!(
        status
            .capacity
            .as_ref()
            .is_some_and(|cap| cap.free_pages > 0),
        "peer has no free page for benchmark"
    );
    let generation = status.generation.context("peer is offline")?;
    let mut page = [0; PAGE];
    let mut write = Vec::new();
    let mut read = Vec::new();
    for index in 0..args.operations {
        pattern(&mut page, index as u64, false);
        let start = Instant::now();
        ensure!(
            link.put(generation, 0, &page, index == 0).await,
            "remote write failed"
        );
        write.push(start.elapsed());
        let start = Instant::now();
        let actual = link
            .get(generation, 0)
            .await
            .context("remote read failed")?;
        read.push(start.elapsed());
        ensure!(actual == page, "page mismatch at operation {index}");
    }
    link.free(generation, 0).await;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "peer": status, "page_bytes": PAGE,
            "tls_write": sample(write, PAGE), "tls_read": sample(read, PAGE),
        }))?
    );
    Ok(())
}

pub(crate) fn block(args: BlockArgs) -> Result<()> {
    let block = args.block_kib.parse::<usize>()? * 1024;
    let length = args.mib as u64 * 1024 * 1024;
    let (target, file) = if let Some(path) = &args.file {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_DIRECT)
            .open(path)?;
        // SAFETY: file remains open and length is bounded by CLI validation.
        let error = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, length as libc::off_t) };
        if error != 0 {
            return Err(std::io::Error::from_raw_os_error(error).into());
        }
        (path, file)
    } else {
        let path = args.scratch_device.as_ref().unwrap();
        // O_EXCL uses Linux block device claiming, preventing use of mounted or active swap devices.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT | libc::O_EXCL)
            .open(path)?;
        let metadata = file.metadata()?;
        ensure!(
            metadata.file_type().is_block_device(),
            "expected a block device"
        );
        let sysfs = PathBuf::from(format!(
            "/sys/dev/block/{}:{}",
            libc::major(metadata.rdev()),
            libc::minor(metadata.rdev())
        ));
        let uevent = fs::read_to_string(sysfs.join("uevent"))?;
        let name = uevent
            .lines()
            .find_map(|line| line.strip_prefix("DEVNAME="))
            .context("missing block name")?;
        ensure!(
            uevent.lines().any(|line| line == "DEVTYPE=disk")
                && ["nbd", "zram"]
                    .iter()
                    .any(|prefix| name
                        .strip_prefix(prefix)
                        .is_some_and(|suffix| !suffix.is_empty()
                            && suffix.bytes().all(|d| d.is_ascii_digit()))),
            "only whole NBD and zram devices are supported"
        );
        let sectors: u64 = fs::read_to_string(sysfs.join("size"))?.trim().parse()?;
        ensure!(
            length <= sectors.saturating_mul(512),
            "target is smaller than the benchmark"
        );
        (path, file)
    };

    let mut data = MmapMut::map_anon(block)?;
    let mut expected = vec![0; block];
    let count = (length / block as u64) as usize;
    let mut order = (0..count as u64).collect::<Vec<_>>();
    if block == PAGE {
        let mut seed = 45;
        for index in (1..order.len()).rev() {
            order.swap(index, next(&mut seed) as usize % (index + 1));
        }
    }
    let mut write = Vec::with_capacity(count);
    let mut read = Vec::with_capacity(count);
    for &index in &order {
        pattern(&mut data, index, args.compressible);
        let start = Instant::now();
        file.write_all_at(&data, index * block as u64)?;
        write.push(start.elapsed());
    }
    let start = Instant::now();
    file.sync_all()?;
    let flush_us = start.elapsed().as_secs_f64() * 1e6;
    for &index in &order {
        let start = Instant::now();
        file.read_exact_at(&mut data, index * block as u64)?;
        read.push(start.elapsed());
        pattern(&mut expected, index, args.compressible);
        ensure!(data[..] == expected, "data mismatch at block {index}");
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "target": target, "block_bytes": block, "working_set_bytes": length,
            "order": if block == PAGE { "random" } else { "sequential" },
            "compressible": args.compressible, "queue_depth": 1, "direct": true,
            "write": sample(write, block), "flush_us": flush_us, "read": sample(read, block),
        }))?
    );
    Ok(())
}

fn pattern(out: &mut [u8], index: u64, compressible: bool) {
    if compressible {
        out.fill(index as u8);
        out[..8].copy_from_slice(&index.to_le_bytes());
        return;
    }
    let mut state = index.wrapping_add(0xcbf29ce484222325);
    for chunk in out.as_chunks_mut::<8>().0 {
        chunk.copy_from_slice(&next(&mut state).to_le_bytes());
    }
}

fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
