mod bench;

use std::{
    collections::BTreeMap,
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use dmf_allocator::Pool;
use dmf_protocol::PAGE;
use dmf_transport::{Discovery, Link, Provider};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixListener, UnixStream},
    time::timeout,
};

#[derive(Parser)]
#[command(version, about = "Distributed Memory Fabric for Linux")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a RAM provider, with an optional local NBD export.
    Serve {
        #[arg(long)]
        config: PathBuf,
    },
    /// Read this node's real capacity, peer measurements and I/O counters.
    Status {
        #[arg(long)]
        socket: PathBuf,
    },
    /// Attach a whole, unused Linux NBD block device. Runs in the foreground.
    Attach {
        #[arg(long)]
        socket: PathBuf,
        device: PathBuf,
    },
    /// Detach a Linux NBD block device after swapoff.
    Detach { device: PathBuf },
    /// Measure a peer or benchmark a disposable local block target.
    #[command(subcommand)]
    Bench(bench::Command),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    name: String,
    listen: SocketAddr,
    provider_mib: u64,
    reserve_mib: u64,
    #[serde(default = "peer_timeout")]
    peer_timeout_ms: u64,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
    status_socket: PathBuf,
    #[serde(default)]
    peers: BTreeMap<String, Vec<SocketAddr>>,
    mdns: Option<Mdns>,
    export: Option<Export>,
}

fn peer_timeout() -> u64 {
    750
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mdns {
    interface: String,
    addresses: Vec<Ipv4Addr>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Export {
    socket: PathBuf,
    shadow: PathBuf,
    size_mib: u64,
    local_mib: u64,
    #[serde(default = "network_budget")]
    network_budget_ms: u64,
}

fn network_budget() -> u64 {
    1000
}

impl Config {
    fn load(path: &Path) -> Result<Self> {
        let config: Self = toml::from_str(&fs::read_to_string(path)?)
            .with_context(|| format!("read {}", path.display()))?;
        ensure!(
            (50..=3000).contains(&config.peer_timeout_ms),
            "peer_timeout_ms must be 50..=3000"
        );
        ensure!(
            config.listen.port() > 0,
            "listen must have a fixed, non-zero port"
        );
        ensure!(
            config.peers.len() <= 32 && !config.peers.contains_key(&config.name),
            "peers may contain up to 32 identities, excluding this node"
        );
        ensure!(
            config.peers.values().all(|seeds| seeds.len() <= 4),
            "at most four endpoints per peer"
        );
        if let Some(mdns) = &config.mdns {
            ensure!(
                !mdns.addresses.is_empty() && !mdns.interface.is_empty(),
                "mDNS needs a LAN interface and addresses"
            );
        }
        Ok(config)
    }

    fn tls(&self) -> Result<(tokio_rustls::TlsConnector, tokio_rustls::TlsAcceptor)> {
        let (client, server) = dmf_transport::configs(&self.ca, &self.cert, &self.key)?;
        Ok((client.into(), server.into()))
    }
}

struct SocketPath {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl SocketPath {
    fn bind(path: &Path) -> io::Result<(UnixListener, Self)> {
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

fn bytes(mib: u64) -> Result<u64> {
    mib.checked_mul(1024 * 1024).context("MiB value overflow")
}

fn check_ram(mib: u64) -> Result<()> {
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
    ensure!(
        bytes(mib)? / 1024 <= available_kib,
        "RAM budgets plus reserve exceed MemAvailable"
    );
    Ok(())
}

async fn serve(config: Config) -> Result<()> {
    let requested = config
        .provider_mib
        .checked_add(config.reserve_mib)
        .and_then(|sum| sum.checked_add(config.export.as_ref().map_or(0, |exp| exp.local_mib)))
        .context("RAM budget overflow")?;
    check_ram(requested)?;
    let (connector, acceptor) = config.tls()?;
    let provider = Arc::new(
        Provider::new((bytes(config.provider_mib)? / PAGE as u64).try_into()?)
            .context("reserve and mlock provider RAM (check LimitMEMLOCK)")?,
    );
    let tcp = TcpListener::bind(config.listen).await?;
    let (status_listener, _status_path) = SocketPath::bind(&config.status_socket)?;
    let discovery = config
        .mdns
        .as_ref()
        .map(|mdns| {
            Discovery::start(
                &config.name,
                &mdns.addresses,
                config.listen.port(),
                &mdns.interface,
            )
        })
        .transpose()?;
    let mut links = Vec::new();
    for (name, seeds) in &config.peers {
        links.push(Link::new(
            name.clone(),
            seeds.clone(),
            discovery.clone(),
            connector.clone(),
            Duration::from_millis(config.peer_timeout_ms),
        )?);
    }
    let (nbd, nbd_path, counters) = if let Some(export) = config.export {
        ensure!(
            (1..=5000).contains(&export.network_budget_ms),
            "network_budget_ms must be 1..=5000"
        );
        let (listener, path) = SocketPath::bind(&export.socket)?;
        let pool = Pool::new(
            bytes(export.size_mib)?,
            (bytes(export.local_mib)? / PAGE as u64).try_into()?,
            links.clone(),
            &export.shadow,
            Duration::from_millis(export.network_budget_ms),
        )
        .context("prepare locked RAM and preallocated O_DIRECT backup")?;
        let counters = pool.counters();
        (Some((listener, pool)), Some(path), Some(counters))
    } else {
        (None, None, None)
    };
    let _nbd_path = nbd_path;

    let mut tasks = tokio::task::JoinSet::new();
    for link in &links {
        let link = link.clone();
        tasks.spawn(async move {
            link.monitor().await;
            Ok(())
        });
    }
    tasks.spawn(provider.clone().listen(tcp, acceptor));
    if let Some((listener, pool)) = nbd {
        tasks.spawn(dmf_nbd::serve(listener, pool));
    }
    tasks.spawn(async move {
        loop {
            let (mut client, _) = status_listener.accept().await?;
            let status = json!({
                "node": config.name, "listen": config.listen,
                "provider": provider.capacity(),
                "peers": links.iter().map(|link| link.snapshot()).collect::<Vec<_>>(),
                "export": counters.as_ref().map(|counters| counters.report()),
            });
            let _ = timeout(
                Duration::from_secs(1),
                client.write_all(status.to_string().as_bytes()),
            )
            .await;
        }
    });

    eprintln!("DMF ready");
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => Ok(()),
        _ = term.recv() => Ok(()),
        exited = tasks.join_next() => {
            exited.context("no services running")???;
            bail!("cluster service exited unexpectedly")
        }
    }
}

async fn status(socket: &Path) -> Result<()> {
    let bytes = timeout(Duration::from_secs(3), async {
        let mut stream = UnixStream::connect(socket).await?.take(256 * 1024);
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await?;
        Ok::<_, io::Error>(bytes)
    })
    .await??;
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}

fn main() -> Result<()> {
    // SAFETY: set the file-creation mask once before starting any threads.
    unsafe { libc::umask(0o077) };
    let args = Args::parse();
    match args.command {
        Command::Attach { socket, device } => {
            dmf_nbd::attach(&socket, &device).context("NBD attach")
        }
        Command::Detach { device } => dmf_nbd::detach(&device).context("NBD detach"),
        Command::Bench(bench::Command::Block(args)) => bench::block(args),
        command => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(4)
                .enable_all()
                .build()?;
            runtime.block_on(async {
                match command {
                    Command::Serve { config } => serve(Config::load(&config)?).await,
                    Command::Status { socket } => status(&socket).await,
                    Command::Bench(bench::Command::Link(args)) => bench::link(args).await,
                    _ => unreachable!(),
                }
            })
        }
    }
}
