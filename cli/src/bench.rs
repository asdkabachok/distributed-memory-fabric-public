use std::{
    net::SocketAddr,
    path::PathBuf,
    time::{Duration, Instant},
};

#[cfg(target_os = "linux")]
mod block;
#[cfg(target_os = "linux")]
pub(crate) use block::{BlockArgs, block};

use anyhow::{Context, Result, ensure};
use clap::{Args, Subcommand};
use dmf_protocol::PAGE;
use dmf_transport::Link;
use serde::Serialize;

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Benchmark TLS page RTT and a 256 KiB bandwidth probe.
    Link(LinkArgs),
    #[cfg(target_os = "linux")]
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

#[derive(Serialize)]
struct Sample {
    operations: usize,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    iops: f64,
    mib_per_sec: f64,
}

fn sample(mut times: Vec<Duration>, block: usize) -> Sample {
    let elapsed: Duration = times.iter().sum();
    let iops = times.len() as f64 / elapsed.as_secs_f64();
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
        iops,
        mib_per_sec: iops * block as f64 / (1024.0 * 1024.0),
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
