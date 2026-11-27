use std::{
    fs::{self, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, FileTypeExt, MetadataExt, OpenOptionsExt},
    },
    path::PathBuf,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use clap::Args;
use dmf_protocol::PAGE;
use memmap2::MmapMut;

use super::{next, pattern, sample};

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
