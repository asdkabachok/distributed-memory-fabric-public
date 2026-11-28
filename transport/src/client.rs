use std::{
    io,
    net::SocketAddr,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use dmf_protocol::{self as wire, batch};
use serde::Serialize;
use tokio::{
    net::TcpStream,
    sync::{Mutex, MutexGuard},
    time::{Instant, timeout, timeout_at},
};
use tokio_rustls::{TlsConnector, client::TlsStream, rustls::pki_types::ServerName};

use crate::{Capacity, Discovery};

const POLL_INTERVAL: Duration = Duration::from_secs(4);
const RATE_INTERVAL: Duration = Duration::from_secs(30);
const KEEPALIVE_IDLE: Duration = Duration::from_secs(20);

#[derive(Clone, Serialize, Default)]
pub struct LinkSnapshot {
    pub name: String,
    pub endpoint: Option<SocketAddr>,
    pub generation: Option<u64>,
    pub protocol_version: Option<u8>,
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
    probe: Mutex<Option<Probe>>,
    capacity_revision: AtomicU64,
    snapshot: RwLock<LinkSnapshot>,
}

#[derive(Default)]
struct State {
    generation: u64,
    session: Option<Session>,
}

struct Session {
    stream: TlsStream<TcpStream>,
    version: u8,
    last_io: Instant,
}

struct Probe {
    generation: u64,
    session: Session,
}

struct DataExchange<'a> {
    link: &'a Link,
    state: MutexGuard<'a, State>,
    session: Option<Session>,
    until: Instant,
    failure: Option<io::Error>,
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
            probe: Mutex::default(),
            capacity_revision: AtomicU64::new(0),
            snapshot: RwLock::new(LinkSnapshot {
                name,
                ..Default::default()
            }),
        }))
    }

    pub fn snapshot(&self) -> LinkSnapshot {
        self.snapshot.read().unwrap().clone()
    }

    /// v1 sends each page separately, so avoid spending the entire RPC deadline
    /// in a long fallback sequence on a high-RTT link.
    pub fn batch_limit(&self) -> usize {
        let status = self.snapshot.read().unwrap();
        if status.protocol_version != Some(1) {
            return wire::MAX_BATCH;
        }
        let throughput = status
            .upload_bytes_per_sec
            .zip(status.download_bytes_per_sec)
            .map(|(upload, download)| upload.min(download));
        legacy_batch_limit(self.deadline, status.rtt_us, throughput)
    }

    async fn connect(&self, endpoint: SocketAddr) -> io::Result<Session> {
        timeout(self.deadline, async {
            let socket = TcpStream::connect(endpoint).await?;
            socket.set_nodelay(true)?;
            let stream = self.connector.connect(self.name.clone(), socket).await?;
            let version = wire::negotiated_version(stream.get_ref().1.alpn_protocol())?;
            Ok(Session {
                stream,
                version,
                last_io: Instant::now(),
            })
        })
        .await?
    }

    async fn ensure_data(&self) -> io::Result<(u64, SocketAddr)> {
        let snapshot = self.snapshot();
        if let (Some(generation), Some(endpoint)) = (snapshot.generation, snapshot.endpoint) {
            return Ok((generation, endpoint));
        }

        let mut state = self.state.lock().await;
        let snapshot = self.snapshot();
        if let (Some(generation), Some(endpoint)) = (snapshot.generation, snapshot.endpoint) {
            return Ok((generation, endpoint));
        }
        let mut choices = self
            .discovery
            .as_ref()
            .map_or_else(Vec::new, |discovery| discovery.addresses(&snapshot.name));
        for endpoint in &self.seeds {
            if !choices.contains(endpoint) {
                choices.push(*endpoint);
            }
        }
        let mut last_error = io::Error::new(
            io::ErrorKind::NotConnected,
            "no discovered or configured address",
        );
        for endpoint in choices {
            let ready = async {
                let mut session = self.connect(endpoint).await?;
                let started = Instant::now();
                // Some TLS clients finish their side of the handshake before the server sends a
                // client-auth failure. Publish the lease only after a valid application reply.
                let capacity = ping(&mut session, started + self.deadline).await?;
                Ok::<_, io::Error>((session, capacity, started.elapsed()))
            }
            .await;
            match ready {
                Ok((session, capacity, elapsed)) => {
                    let generation = state.generation + 1;
                    let version = session.version;
                    state.generation = generation;
                    state.session = Some(session);

                    let mut status = self.snapshot.write().unwrap();
                    status.endpoint = Some(endpoint);
                    status.protocol_version = Some(version);
                    status.capacity = Some(capacity);
                    status.rtt_us = Some(micros(elapsed));
                    status.generation = Some(generation);
                    return Ok((generation, endpoint));
                }
                Err(error) => last_error = error,
            }
        }
        Err(last_error)
    }

    async fn refresh(&self, payload: &[u8], force_rate: bool) -> io::Result<bool> {
        let (generation, endpoint) = self.ensure_data().await?;
        let mut guard = self.probe.lock().await;
        // A failed or cancelled exchange cannot leave a reusable, partially consumed stream.
        let mut session = match guard.take() {
            Some(probe) if probe.generation == generation => probe.session,
            _ => self.connect(endpoint).await?,
        };

        let revision = self.capacity_revision.load(Relaxed);
        let start = Instant::now();
        let capacity = ping(&mut session, start + self.deadline).await?;
        let rtt_us = micros(start.elapsed());
        let missing_rate = {
            let status = self.snapshot.read().unwrap();
            status.upload_bytes_per_sec.is_none() || status.download_bytes_per_sec.is_none()
        };
        let rates = if force_rate || missing_rate {
            let start = Instant::now();
            let down = session
                .exchange(&[wire::PROBE_DOWN], start + self.deadline)
                .await?;
            let download = rate(start);
            let start = Instant::now();
            let up = session.exchange(payload, start + self.deadline).await?;
            let upload = rate(start);
            if down.len() != wire::PROBE + 1 || down[0] != wire::OK || up != [wire::OK] {
                return Err(wire::invalid());
            }
            Some((upload, download))
        } else {
            None
        };

        let mut status = self.snapshot.write().unwrap();
        if status.generation == Some(generation) {
            status.rtt_us = Some(rtt_us);
            if self.capacity_revision.load(Relaxed) == revision {
                status.capacity = Some(capacity);
            }
            if let Some((upload, download)) = rates {
                status.upload_bytes_per_sec = Some(upload);
                status.download_bytes_per_sec = Some(download);
            }
            *guard = Some(Probe {
                generation,
                session,
            });
        }
        Ok(rates.is_some())
    }

    fn error(&self, reason: &io::Error) {
        let mut status = self.snapshot.write().unwrap();
        status.last_error = Some(reason.to_string());
        status.errors += 1;
    }

    pub async fn sample(&self) -> io::Result<LinkSnapshot> {
        let probe = crate::probe_payload(wire::PROBE_UP)?;
        if let Err(error) = self.refresh(&probe, true).await {
            self.error(&error);
            return Err(error);
        }
        Ok(self.snapshot())
    }

    pub async fn monitor(self: Arc<Self>) {
        let probe = match crate::probe_payload(wire::PROBE_UP) {
            Ok(probe) => probe,
            Err(error) => {
                self.error(&error);
                return;
            }
        };
        let mut last_rates = None::<Instant>;
        let measure = async {
            loop {
                let due = last_rates.is_none_or(|when| when.elapsed() >= RATE_INTERVAL);
                match self.refresh(&probe, due).await {
                    Ok(true) => last_rates = Some(Instant::now()),
                    Ok(false) => {}
                    Err(error) => {
                        self.error(&error);
                        // A probe failure alone cannot discard valid pages on an active data lease.
                        self.keepalive(true).await;
                    }
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        };
        let keepalive = async {
            loop {
                tokio::time::sleep(POLL_INTERVAL).await;
                self.keepalive(false).await;
            }
        };
        tokio::join!(measure, keepalive);
    }

    async fn keepalive(&self, force: bool) {
        let Ok(state) = self.state.try_lock() else {
            return;
        };
        let Some(session) = state.session.as_ref() else {
            return;
        };
        let idle = if force { POLL_INTERVAL } else { KEEPALIVE_IDLE };
        if session.last_io.elapsed() < idle {
            return;
        }
        let until = Instant::now() + self.deadline;
        if let Some(mut exchange) = DataExchange::begin(self, state, until) {
            let result = ping(exchange.session.as_mut().unwrap(), until).await;
            exchange.finish(result);
        }
    }

    async fn begin(&self, generation: u64) -> Option<DataExchange<'_>> {
        let until = Instant::now() + self.deadline;
        let state = timeout_at(until, self.state.lock()).await.ok()?;
        if state.generation != generation {
            return None;
        }
        DataExchange::begin(self, state, until)
    }

    pub async fn get_batch(
        &self,
        generation: u64,
        keys: &[u64],
    ) -> Option<Vec<Option<batch::Page>>> {
        let request = batch::encode_keys(batch::GET_BATCH, keys).ok()?;
        let mut exchange = self.begin(generation).await?;
        let result = async {
            if exchange.version() == 2 && keys.len() > 1 {
                let reply = exchange.exchange(&request).await?;
                return batch::decode_get_reply(&reply, keys.len());
            }
            let mut result = Vec::with_capacity(keys.len());
            for &key in keys {
                let reply = exchange.exchange(&single_key(wire::GET, key)).await?;
                result.push(match reply.as_slice() {
                    [wire::MISSING] => None,
                    [wire::OK, page @ ..] => Some(wire::decode_page(page)?),
                    _ => return Err(wire::invalid()),
                });
            }
            Ok(result)
        }
        .await;
        exchange.finish(result)
    }

    pub async fn put_batch(
        &self,
        generation: u64,
        pages: &[(u64, &batch::Page)],
    ) -> Option<Vec<bool>> {
        self.put_batch_inner(generation, pages, None).await
    }

    async fn put_batch_inner(
        &self,
        generation: u64,
        pages: &[(u64, &batch::Page)],
        new_page: Option<bool>,
    ) -> Option<Vec<bool>> {
        if !(1..=batch::MAX_BATCH).contains(&pages.len()) || batch::repeated_put_key(pages) {
            return None;
        }
        let mut exchange = self.begin(generation).await?;
        let result = async {
            if exchange.version() == 2 {
                let request = batch::encode_put(pages)?;
                let reply = exchange.exchange(&request).await?;
                let (stored, free) = batch::decode_status_reply(&reply, pages.len(), wire::FULL)?;
                exchange.update_free_pages(free)?;
                return Ok(stored);
            }
            let mut stores = Vec::with_capacity(pages.len());
            let mut request = Vec::with_capacity(9 + wire::PAGE + 1);
            for &(key, page) in pages {
                request.clear();
                request.extend_from_slice(&single_key(wire::PUT, key));
                wire::encode_page(page, &mut request);
                let reply = exchange.exchange(&request).await?;
                stores.push(match reply.as_slice() {
                    [wire::OK] => true,
                    [wire::FULL] => false,
                    _ => return Err(wire::invalid()),
                });
            }
            exchange.update_legacy_put(&stores, new_page);
            Ok(stores)
        }
        .await;
        exchange.finish(result)
    }

    pub async fn free_batch(&self, generation: u64, keys: &[u64]) {
        let Ok(request) = batch::encode_keys(batch::FREE_BATCH, keys) else {
            return;
        };
        let Some(mut exchange) = self.begin(generation).await else {
            return;
        };
        let result = async {
            if exchange.version() == 2 {
                let reply = exchange.exchange(&request).await?;
                let (_, free) = batch::decode_status_reply(&reply, keys.len(), wire::MISSING)?;
                return exchange.update_free_pages(free);
            }
            for &key in keys {
                let reply = exchange.exchange(&single_key(wire::FREE, key)).await?;
                if reply != [wire::OK] {
                    return Err(wire::invalid());
                }
            }
            Ok(())
        }
        .await;
        exchange.finish(result);
    }

    pub async fn get(&self, generation: u64, index: u64) -> Option<batch::Page> {
        self.get_batch(generation, &[index]).await?.pop().flatten()
    }

    pub async fn put(&self, generation: u64, index: u64, page: &[u8], new_page: bool) -> bool {
        let Ok(page) = page.try_into() else {
            return false;
        };
        self.put_batch_inner(generation, &[(index, page)], Some(new_page))
            .await
            .is_some_and(|stored| stored[0])
    }

    pub async fn free(&self, generation: u64, index: u64) {
        self.free_batch(generation, &[index]).await
    }
}

impl Session {
    async fn exchange(&mut self, request: &[u8], until: Instant) -> io::Result<Vec<u8>> {
        timeout_at(until, async {
            wire::send(&mut self.stream, request).await?;
            wire::recv(&mut self.stream).await
        })
        .await?
    }
}

impl<'a> DataExchange<'a> {
    fn begin(link: &'a Link, mut state: MutexGuard<'a, State>, until: Instant) -> Option<Self> {
        let session = Some(state.session.take()?);
        Some(Self {
            link,
            state,
            session,
            until,
            failure: None,
        })
    }

    fn version(&self) -> u8 {
        self.session.as_ref().unwrap().version
    }

    async fn exchange(&mut self, request: &[u8]) -> io::Result<Vec<u8>> {
        self.session
            .as_mut()
            .unwrap()
            .exchange(request, self.until)
            .await
    }

    fn update_free_pages(&self, free_pages: u64) -> io::Result<()> {
        if let Some(capacity) = self.link.snapshot.write().unwrap().capacity.as_mut() {
            if free_pages > capacity.total_pages {
                return Err(wire::invalid());
            }
            capacity.free_pages = free_pages;
            self.link.capacity_revision.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    fn update_legacy_put(&self, stores: &[bool], new_page: Option<bool>) {
        if let Some(capacity) = self.link.snapshot.write().unwrap().capacity.as_mut() {
            if stores.contains(&false) {
                capacity.free_pages = 0;
            } else if new_page == Some(true) {
                capacity.free_pages = capacity.free_pages.saturating_sub(1);
            } else {
                return;
            }
            self.link.capacity_revision.fetch_add(1, Relaxed);
        }
    }

    fn finish<T>(mut self, result: io::Result<T>) -> Option<T> {
        match result {
            Ok(value) => {
                let mut session = self.session.take().unwrap();
                session.last_io = Instant::now();
                self.state.session = Some(session);
                Some(value)
            }
            Err(error) => {
                self.failure = Some(error);
                None
            }
        }
    }
}

impl Drop for DataExchange<'_> {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            drop(session);
            // Failure and cancellation both make request/reply alignment uncertain. No caller
            // may reuse this lease or read any page formerly associated with its generation.
            let error = self.failure.take().unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::Interrupted, "cancelled data exchange")
            });
            let mut status = self.link.snapshot.write().unwrap();
            *status = LinkSnapshot {
                name: status.name.clone(),
                errors: status.errors + 1,
                last_error: Some(error.to_string()),
                ..Default::default()
            };
        }
    }
}

async fn ping(session: &mut Session, until: Instant) -> io::Result<Capacity> {
    let response = session.exchange(&[wire::PING], until).await?;
    if response.len() != 17 || response[0] != wire::OK {
        return Err(wire::invalid());
    }
    let total_pages = u64::from_be_bytes(response[1..9].try_into().unwrap());
    let free_pages = u64::from_be_bytes(response[9..17].try_into().unwrap());
    if free_pages > total_pages {
        return Err(wire::invalid());
    }
    Ok(Capacity {
        total_pages,
        free_pages,
    })
}

fn single_key(operation: u8, key: u64) -> [u8; 9] {
    let mut message = [operation; 9];
    message[1..].copy_from_slice(&key.to_be_bytes());
    message
}

fn legacy_batch_limit(timeout: Duration, rtt_us: Option<u64>, throughput: Option<u64>) -> usize {
    let Some(rtt_us) = rtt_us else {
        return 1;
    };
    let transfer_us = throughput.filter(|rate| *rate > 0).map_or(0, |rate| {
        (wire::PAGE as u128 * 1_000_000).div_ceil(rate as u128)
    });
    let trip_us = u128::from(rtt_us.max(1)) + transfer_us;
    (timeout.as_micros() * 3 / 4 / trip_us).clamp(1, wire::MAX_BATCH as u128) as usize
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().max(1) as u64
}

fn rate(started: Instant) -> u64 {
    (wire::PROBE as f64 / started.elapsed().as_secs_f64().max(1e-9)) as u64
}

#[cfg(test)]
mod batch_limit_tests {
    use super::*;

    #[test]
    fn v1_wave_fits_estimated_deadline_with_headroom() {
        let timeout = Duration::from_millis(750);
        assert_eq!(
            legacy_batch_limit(timeout, Some(300), Some(10_000_000)),
            wire::MAX_BATCH
        );
        assert_eq!(
            legacy_batch_limit(timeout, Some(100_000), Some(1_000_000)),
            5
        );
        assert_eq!(legacy_batch_limit(timeout, Some(900_000), None), 1);
        assert_eq!(legacy_batch_limit(timeout, None, None), 1);
    }
}
