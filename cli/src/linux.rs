use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use dmf_allocator::{Counters, Pool};
use dmf_protocol::PAGE;
use dmf_transport::Link;
use serde::Deserialize;
use tokio::{
    net::{UnixListener, UnixStream},
    task::JoinSet,
};

use crate::bytes;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Export {
    socket: PathBuf,
    shadow: PathBuf,
    size_mib: u64,
    pub(crate) local_mib: u64,
    #[serde(default = "network_budget")]
    network_budget_ms: u64,
}

fn network_budget() -> u64 {
    1000
}

pub(crate) struct SocketPath {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl SocketPath {
    pub(crate) fn bind(path: &Path) -> io::Result<(UnixListener, Self)> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let meta = fs::metadata(parent)?;
        // SAFETY: geteuid takes no arguments.
        if meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Unix socket parent must be private and owned by the service user",
            ));
        }
        let listener = UnixListener::bind(path)?;
        let meta = fs::symlink_metadata(path)?;
        Ok((
            listener,
            Self {
                path: path.into(),
                device: meta.dev(),
                inode: meta.ino(),
            },
        ))
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.dev() == self.device && m.ino() == self.inode)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) fn available_ram() -> Result<u64> {
    let meminfo = fs::read_to_string("/proc/meminfo")?;
    let available_kib = meminfo
        .lines()
        .find_map(|line| {
            line.strip_prefix("MemAvailable:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
        .context("MemAvailable missing from /proc/meminfo")?;
    Ok(available_kib * 1024)
}

pub(crate) async fn status_stream(path: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(path).await
}

pub(crate) fn start_export(
    export: Option<Export>,
    links: &[Arc<Link>],
    tasks: &mut JoinSet<io::Result<()>>,
) -> Result<(Option<SocketPath>, Option<Arc<Counters>>)> {
    if let Some(export) = export {
        ensure!(
            (1..=5000).contains(&export.network_budget_ms),
            "network_budget_ms must be 1..=5000"
        );
        let (listener, path) = SocketPath::bind(&export.socket)?;
        let pool = Pool::new(
            bytes(export.size_mib)?,
            (bytes(export.local_mib)? / PAGE as u64).try_into()?,
            links.to_vec(),
            &export.shadow,
            Duration::from_millis(export.network_budget_ms),
        )
        .context("prepare locked RAM and preallocated O_DIRECT backup")?;
        let counters = pool.counters();
        tasks.spawn(dmf_nbd::serve(listener, pool));
        Ok((Some(path), Some(counters)))
    } else {
        Ok((None, None))
    }
}

pub(crate) async fn terminate() -> io::Result<()> {
    let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    signal.recv().await;
    Ok(())
}
