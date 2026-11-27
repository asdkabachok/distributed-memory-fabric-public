use std::{
    io::{self, Read},
    net::SocketAddr,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use dmf_protocol as wire;
use serde::Serialize;
use tokio::{net::TcpStream, sync::Mutex, time::timeout};
use tokio_rustls::{TlsConnector, client::TlsStream, rustls::pki_types::ServerName};

use crate::{Capacity, Discovery};

#[derive(Clone, Serialize, Default)]
pub struct LinkSnapshot {
    pub name: String,
    pub endpoint: Option<SocketAddr>,
    pub generation: Option<u64>,
    pub capacity: Option<Capacity>,
    pub rtt_us: Option<u64>,
    pub upload_bytes_per_sec: Option<u64>,
    pub download_bytes_per_sec: Option<u64>,
    pub errors: u64,
    pub last_error: Option<String>,
}

pub struct Link {
    name: ServerName<'static>,
    seeds: Vec<SocketAddr>,
    discovery: Option<Discovery>,
    connector: TlsConnector,
    deadline: Duration,
    state: Mutex<State>,
    snapshot: RwLock<LinkSnapshot>,
}

#[derive(Default)]
struct State {
    generation: u64,
    stream: Option<TlsStream<TcpStream>>,
}

impl Link {
    pub fn new(
        name: String,
        seeds: Vec<SocketAddr>,
        discovery: Option<Discovery>,
        connector: TlsConnector,
        deadline: Duration,
    ) -> io::Result<Arc<Self>> {
        let identity = ServerName::try_from(name.clone()).map_err(|_| wire::invalid())?;
        Ok(Arc::new(Self {
            name: identity,
            seeds,
            discovery,
            connector,
            deadline,
            state: Mutex::default(),
            snapshot: RwLock::new(LinkSnapshot {
                name,
                ..Default::default()
            }),
        }))
    }

    pub fn snapshot(&self) -> LinkSnapshot {
        self.snapshot.read().unwrap().clone()
    }

    async fn exchange(
        &self,
        stream: &mut TlsStream<TcpStream>,
        request: &[u8],
    ) -> io::Result<Vec<u8>> {
        timeout(self.deadline, async {
            wire::send(stream, request).await?;
            wire::recv(stream).await
        })
        .await?
    }

    async fn refresh(&self, probe: &[u8], measure: bool) -> io::Result<()> {
        let mut state = self.state.lock().await;
        let result = self.refresh_locked(&mut state, probe, measure).await;
        if let Err(error) = &result {
            self.disconnect(&mut state, error);
        }
        result
    }

    async fn refresh_locked(
        &self,
        state: &mut State,
        probe: &[u8],
        measure: bool,
    ) -> io::Result<()> {
        if state.stream.is_none() {
            let name = self.snapshot().name;
            let mut choices = self
                .discovery
                .as_ref()
                .map_or_else(Vec::new, |d| d.addresses(&name));
            choices.extend(
                self.seeds
                    .iter()
                    .filter(|address| !choices.contains(address))
                    .copied()
                    .collect::<Vec<_>>(),
            );
            let mut error = io::Error::new(
                io::ErrorKind::NotConnected,
                "no discovered or configured address",
            );
            for endpoint in choices {
                let connect = timeout(self.deadline, async {
                    let tcp = TcpStream::connect(endpoint).await?;
                    tcp.set_nodelay(true)?;
                    let tls = self.connector.connect(self.name.clone(), tcp).await?;
                    if tls.get_ref().1.alpn_protocol() != Some(wire::ALPN) {
                        return Err(wire::invalid());
                    }
                    Ok::<_, io::Error>(tls)
                })
                .await
                .unwrap_or_else(|e| Err(e.into()));
                match connect {
                    Ok(stream) => {
                        state.generation += 1;
                        state.stream = Some(stream);
                        self.snapshot.write().unwrap().endpoint = Some(endpoint);
                        break;
                    }
                    Err(e) => error = e,
                }
            }
            if state.stream.is_none() {
                return Err(error);
            }
        }
        let generation = state.generation;
        let stream = state.stream.as_mut().unwrap();
        let start = Instant::now();
        let response = self.exchange(stream, &[wire::PING]).await?;
        let rtt_us = start.elapsed().as_micros().max(1) as u64;
        if response.len() != 17 || response[0] != wire::OK {
            return Err(wire::invalid());
        }
        let total_pages = u64::from_be_bytes(response[1..9].try_into().unwrap());
        let free_pages = u64::from_be_bytes(response[9..17].try_into().unwrap());
        if free_pages > total_pages {
            return Err(wire::invalid());
        }
        let throughput = if measure || self.snapshot().generation != Some(generation) {
            let started = Instant::now();
            let down = self.exchange(stream, &[wire::PROBE_DOWN]).await?;
            let download = rate(started);
            let started = Instant::now();
            let up = self.exchange(stream, probe).await?;
            let upload = rate(started);
            if down.len() != wire::PROBE + 1 || down[0] != wire::OK || up != [wire::OK] {
                return Err(wire::invalid());
            }
            Some((upload, download))
        } else {
            None
        };
        let mut status = self.snapshot.write().unwrap();
        status.generation = Some(generation);
        status.rtt_us = Some(rtt_us);
        status.capacity = Some(Capacity {
            total_pages,
            free_pages,
        });
        if let Some((up, down)) = throughput {
            status.upload_bytes_per_sec = Some(up);
            status.download_bytes_per_sec = Some(down);
        }
        Ok(())
    }

    fn disconnect(&self, state: &mut State, reason: &io::Error) {
        state.stream = None;
        let mut status = self.snapshot.write().unwrap();
        *status = LinkSnapshot {
            name: status.name.clone(),
            errors: status.errors + 1,
            last_error: Some(reason.to_string()),
            ..Default::default()
        };
    }

    pub async fn sample(&self) -> io::Result<LinkSnapshot> {
        let probe = probe_payload()?;
        self.refresh(&probe, true).await?;
        Ok(self.snapshot())
    }

    pub async fn monitor(self: Arc<Self>) {
        let probe = match probe_payload() {
            Ok(probe) => probe,
            Err(error) => {
                self.disconnect(&mut *self.state.lock().await, &error);
                return;
            }
        };
        let mut last_measure = None::<Instant>;
        loop {
            let measure = last_measure.is_none_or(|last| last.elapsed() >= Duration::from_secs(30));
            if self.refresh(&probe, measure).await.is_ok() && measure {
                last_measure = Some(Instant::now());
            }
            tokio::time::sleep(Duration::from_secs(4)).await;
        }
    }

    async fn page_exchange<T>(
        &self,
        generation: u64,
        request: &[u8],
        parse: impl FnOnce(&[u8]) -> io::Result<T>,
    ) -> Option<T> {
        // Monitoring and an in-flight request can make this link temporarily busy.
        let mut state = self.state.try_lock().ok()?;
        if state.generation != generation {
            return None;
        }
        let stream = state.stream.as_mut()?;
        let result = self
            .exchange(stream, request)
            .await
            .and_then(|reply| parse(&reply));
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.disconnect(&mut state, &error);
                None
            }
        }
    }

    pub async fn put(&self, generation: u64, index: u64, page: &[u8], new_page: bool) -> bool {
        let mut request = vec![wire::PUT];
        request.extend_from_slice(&index.to_be_bytes());
        wire::encode_page(page, &mut request);
        self.page_exchange(generation, &request, |reply| match reply {
            [wire::OK] => Ok(true),
            [wire::FULL] => Ok(false),
            _ => Err(wire::invalid()),
        })
        .await
        .is_some_and(|stored| {
            if let Some(capacity) = self.snapshot.write().unwrap().capacity.as_mut() {
                if !stored {
                    capacity.free_pages = 0;
                } else if new_page {
                    capacity.free_pages = capacity.free_pages.saturating_sub(1);
                }
            }
            stored
        })
    }

    pub async fn get(&self, generation: u64, index: u64) -> Option<[u8; wire::PAGE]> {
        let mut request = vec![wire::GET];
        request.extend_from_slice(&index.to_be_bytes());
        self.page_exchange(generation, &request, |reply| match reply {
            [wire::MISSING] => Ok(None),
            [wire::OK, page @ ..] => wire::decode_page(page).map(Some),
            _ => Err(wire::invalid()),
        })
        .await
        .flatten()
    }

    pub async fn free(&self, generation: u64, index: u64) {
        let mut request = vec![wire::FREE];
        request.extend_from_slice(&index.to_be_bytes());
        // A failed release cannot cause stale reads. A dropped lease frees every slot.
        if self
            .page_exchange(generation, &request, |reply| {
                if reply == [wire::OK] {
                    Ok(())
                } else {
                    Err(wire::invalid())
                }
            })
            .await
            .is_some()
            && let Some(capacity) = self.snapshot.write().unwrap().capacity.as_mut()
        {
            capacity.free_pages = (capacity.free_pages + 1).min(capacity.total_pages);
        }
    }
}

fn rate(started: Instant) -> u64 {
    (wire::PROBE as f64 / started.elapsed().as_secs_f64().max(1e-9)) as u64
}

fn probe_payload() -> io::Result<Vec<u8>> {
    let mut probe = vec![wire::PROBE_UP; wire::PROBE + 1];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut probe[1..])?;
    Ok(probe)
}
