mod bench;
mod dashboard;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(windows)]
mod windows;

#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(windows)]
use windows as platform;

use std::{
    collections::BTreeMap,
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use dmf_protocol::PAGE;
use dmf_transport::{Discovery, Link, Provider};
use serde::Deserialize;
use serde_json::json;
#[cfg(target_os = "linux")]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{net::TcpListener, time::timeout};

#[derive(Parser)]
#[command(version, about = "Distributed Memory Fabric")]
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
    /// Open a local dashboard for this node.
    Dashboard {
        #[arg(long)]
        socket: PathBuf,
        #[arg(long, default_value_t = 8765)]
        port: u16,
    },
    #[cfg(target_os = "linux")]
    /// Attach a whole, unused Linux NBD block device. Runs in the foreground.
    Attach {
        #[arg(long)]
        socket: PathBuf,
        device: PathBuf,
    },
    #[cfg(target_os = "linux")]
    /// Detach a Linux NBD block device after swapoff.
    Detach { device: PathBuf },
    /// Measure a peer or run an available block benchmark.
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
    #[cfg(target_os = "linux")]
    export: Option<platform::Export>,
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

fn bytes(mib: u64) -> Result<u64> {
    mib.checked_mul(1024 * 1024).context("MiB value overflow")
}

async fn serve(config: Config) -> Result<()> {
    #[cfg(target_os = "linux")]
    let local_mib = config.export.as_ref().map_or(0, |export| export.local_mib);
    #[cfg(windows)]
    let local_mib = 0;
    let requested = config
        .provider_mib
        .checked_add(config.reserve_mib)
        .and_then(|sum| sum.checked_add(local_mib))
        .context("RAM budget overflow")?;
    ensure!(
        bytes(requested)? <= platform::available_ram()?,
        "RAM budgets plus reserve exceed available physical memory"
    );
    let (connector, acceptor) = config.tls()?;
    let provider = Arc::new(
        Provider::new((bytes(config.provider_mib)? / PAGE as u64).try_into()?).context(
            "reserve and lock provider RAM (check the system working-set or memlock limit)",
        )?,
    );
    let tcp = TcpListener::bind(config.listen).await?;
    #[cfg(target_os = "linux")]
    let (status_listener, _status_path) = platform::SocketPath::bind(&config.status_socket)?;
    #[cfg(windows)]
    let mut status_listener = platform::status_listener(&config.status_socket)?;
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
    let mut tasks = tokio::task::JoinSet::new();
    #[cfg(target_os = "linux")]
    let (_nbd_path, counters) = platform::start_export(config.export, &links, &mut tasks)?;
    for link in &links {
        let link = link.clone();
        tasks.spawn(async move {
            link.monitor().await;
            Ok(())
        });
    }
    tasks.spawn(provider.clone().listen(tcp, acceptor));

    tasks.spawn(async move {
        loop {
            #[cfg(target_os = "linux")]
            let (mut client, _) = status_listener.accept().await?;
            #[cfg(windows)]
            status_listener.connect().await?;
            #[cfg(target_os = "linux")]
            let export = counters.as_ref().map(|counters| counters.report());
            #[cfg(windows)]
            let export = serde_json::Value::Null;
            let status = json!({
                "node": config.name, "listen": config.listen,
                "provider": provider.capacity(),
                "peers": links.iter().map(|link| link.snapshot()).collect::<Vec<_>>(),
                "export": export,
            });
            #[cfg(target_os = "linux")]
            let _ = timeout(
                Duration::from_secs(1),
                client.write_all(status.to_string().as_bytes()),
            )
            .await;
            #[cfg(windows)]
            platform::send_status(&mut status_listener, status.to_string().as_bytes()).await?;
        }
    });

    eprintln!("DMF ready");
    #[cfg(target_os = "linux")]
    let terminate = platform::terminate();
    #[cfg(windows)]
    let terminate = std::future::pending::<io::Result<()>>();
    tokio::select! {
        result = tokio::signal::ctrl_c() => Ok(result?),
        result = terminate => Ok(result?),
        exited = tasks.join_next() => {
            exited.context("no services running")???;
            bail!("cluster service exited unexpectedly")
        }
    }
}

async fn read_status(socket: &Path) -> Result<serde_json::Value> {
    #[cfg(target_os = "linux")]
    let bytes = timeout(Duration::from_secs(3), async {
        let mut stream = platform::status_stream(socket).await?.take(256 * 1024);
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await?;
        Ok::<_, io::Error>(bytes)
    })
    .await??;
    #[cfg(windows)]
    let bytes = timeout(Duration::from_secs(3), platform::read_status(socket)).await??;
    Ok(serde_json::from_slice(&bytes)?)
}

async fn status(socket: &Path) -> Result<()> {
    let value = read_status(socket).await?;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}

fn main() -> Result<()> {
    #[cfg(target_os = "linux")]
    // SAFETY: set the file-creation mask once before starting any threads.
    unsafe {
        libc::umask(0o077)
    };
    let args = Args::parse();
    match args.command {
        #[cfg(target_os = "linux")]
        Command::Attach { socket, device } => {
            dmf_nbd::attach(&socket, &device).context("NBD attach")
        }
        #[cfg(target_os = "linux")]
        Command::Detach { device } => dmf_nbd::detach(&device).context("NBD detach"),
        #[cfg(target_os = "linux")]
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
                    Command::Dashboard { socket, port } => dashboard::run(socket, port).await,
                    #[cfg(target_os = "linux")]
                    _ => unreachable!(),
                }
            })
        }
    }
}
