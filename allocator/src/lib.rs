#![cfg(target_os = "linux")]

mod buffer;
mod cache;
mod shadow;

use std::{
    collections::{HashMap, VecDeque},
    io::{self, ErrorKind},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use buffer::BufferPool;
pub use buffer::IoBuffer;
use cache::LocalCache;
use dmf_protocol::{MAX_BATCH, PAGE};
use dmf_scheduler::{Latency, prefer_remote};
use dmf_transport::{Link, LinkSnapshot};
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::Serialize;
use shadow::Shadow;
use tokio::task::JoinHandle;

pub const MAX_REQUEST: usize = 32 * 1024 * 1024;
const IN_FLIGHT_PEERS: usize = 4;
const EXPLORE_EVERY: u64 = 128;
const MAX_PROMOTION_PAGES: usize = 8;
const MAX_WRITE_ROUNDS: usize = 3;

#[derive(Default)]
pub struct Counters {
    local_slots: AtomicU64,
    local_reads: AtomicU64,
    local_writes: AtomicU64,
    remote_reads: AtomicU64,
    remote_writes: AtomicU64,
    shadow_reads: AtomicU64,
    shadow_only_writes: AtomicU64,
    io_errors: AtomicU64,
    local_promotions: AtomicU64,
    local_evictions: AtomicU64,
    adaptive_disk_reads: AtomicU64,
}

#[derive(Serialize)]
pub struct Metrics {
    pub local_slots: u64,
    pub local_reads: u64,
    pub local_writes: u64,
    pub remote_reads: u64,
    pub remote_writes: u64,
    pub shadow_reads: u64,
    pub shadow_only_writes: u64,
    pub io_errors: u64,
    pub local_promotions: u64,
    pub local_evictions: u64,
    pub adaptive_disk_reads: u64,
}

impl Counters {
    pub fn report(&self) -> Metrics {
        Metrics {
            local_slots: self.local_slots.load(Relaxed),
            local_reads: self.local_reads.load(Relaxed),
            local_writes: self.local_writes.load(Relaxed),
            remote_reads: self.remote_reads.load(Relaxed),
            remote_writes: self.remote_writes.load(Relaxed),
            shadow_reads: self.shadow_reads.load(Relaxed),
            shadow_only_writes: self.shadow_only_writes.load(Relaxed),
            io_errors: self.io_errors.load(Relaxed),
            local_promotions: self.local_promotions.load(Relaxed),
            local_evictions: self.local_evictions.load(Relaxed),
            adaptive_disk_reads: self.adaptive_disk_reads.load(Relaxed),
        }
    }

    pub fn record_error(&self) {
        self.io_errors.fetch_add(1, Relaxed);
    }
}

#[derive(Clone, Copy)]
struct Remote {
    peer: usize,
    generation: u64,
    current: bool,
}

#[derive(Default)]
struct ReadCosts([Latency; 3]);

impl ReadCosts {
    fn class(pages: usize) -> usize {
        match pages {
            1 => 0,
            2..=8 => 1,
            _ => 2,
        }
    }

    fn observe(&mut self, pages: usize, elapsed: Duration) {
        self.0[Self::class(pages)].observe(elapsed / pages as u32);
    }

    fn estimate(&self, pages: usize) -> Option<Duration> {
        self.0[Self::class(pages)].estimate()
    }
}

pub struct Pool {
    local: Option<LocalCache>,
    remote: HashMap<u64, Remote>,
    links: Vec<Arc<Link>>,
    generations: Vec<Option<u64>>,
    remote_reads: Vec<ReadCosts>,
    disk_reads: ReadCosts,
    read_sequence: u64,
    shadow: Arc<Shadow>,
    pending_disk: Option<JoinHandle<io::Result<Option<IoBuffer>>>>,
    shadow_failed: bool,
    buffers: BufferPool,
    counters: Arc<Counters>,
    size: u64,
    network_budget: Duration,
}

impl Pool {
    pub fn new(
        size: u64,
        local_pages: usize,
        links: Vec<Arc<Link>>,
        shadow_path: &Path,
        network_budget: Duration,
    ) -> io::Result<Self> {
        if size == 0 || !size.is_multiple_of(PAGE as u64) || local_pages as u64 > size / PAGE as u64
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid export or local RAM size",
            ));
        }
        let local = (local_pages > 0)
            .then(|| LocalCache::new(local_pages))
            .transpose()?;
        Ok(Self {
            local,
            remote: HashMap::new(),
            generations: vec![None; links.len()],
            remote_reads: (0..links.len()).map(|_| ReadCosts::default()).collect(),
            links,
            disk_reads: ReadCosts::default(),
            read_sequence: 0,
            shadow: Arc::new(Shadow::create(shadow_path, size)?),
            pending_disk: None,
            shadow_failed: false,
            buffers: BufferPool::default(),
            counters: Arc::new(Counters::default()),
            size,
            network_budget,
        })
    }

    pub fn counters(&self) -> Arc<Counters> {
        self.counters.clone()
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn validate(&self, offset: u64, length: usize) -> io::Result<()> {
        if length == 0
            || length > MAX_REQUEST
            || !length.is_multiple_of(PAGE)
            || !offset.is_multiple_of(PAGE as u64)
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > self.size)
        {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        Ok(())
    }

    pub fn buffer(&self, length: usize) -> io::Result<IoBuffer> {
        self.buffers.take(length)
    }

    // Join the write or durability barrier even if its original caller was
    // cancelled. No later I/O can overtake it.
    async fn finish_disk(&mut self) -> io::Result<Option<IoBuffer>> {
        if self.shadow_failed {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        let Some(handle) = self.pending_disk.as_mut() else {
            return Ok(None);
        };
        let result = handle.await;
        self.pending_disk = None;
        let result = result.map_err(io::Error::from).and_then(|result| result);
        // A failed write or durability barrier leaves the canonical backup
        // untrusted. Fence the export, including previously cached pages.
        self.shadow_failed = result.is_err();
        result
    }

    fn link_snapshots(&mut self) -> Vec<LinkSnapshot> {
        let snapshots = self
            .links
            .iter()
            .map(|link| link.snapshot())
            .collect::<Vec<_>>();
        let mut changed = false;
        for (peer, snapshot) in snapshots.iter().enumerate() {
            if snapshot.generation != self.generations[peer] {
                self.generations[peer] = snapshot.generation;
                self.remote_reads[peer] = ReadCosts::default();
                changed = true;
            }
        }
        if changed {
            self.remote
                .retain(|_, copy| Some(copy.generation) == self.generations[copy.peer]);
        }
        snapshots
    }

    pub async fn read(&mut self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.validate(offset, length)?;
        Ok(self.read_into(offset, self.buffer(length)?).await?.to_vec())
    }

    pub async fn read_into(&mut self, offset: u64, mut output: IoBuffer) -> io::Result<IoBuffer> {
        self.validate(offset, output.len())?;
        self.finish_disk().await?;
        let base = offset / PAGE as u64;
        let (pages, _) = output.as_chunks_mut::<PAGE>();
        let count = pages.len();
        if count == 1
            && let Some(local) = &mut self.local
            && local.copy(base, &mut pages[0])
        {
            self.counters.local_reads.fetch_add(1, Relaxed);
            return Ok(output);
        }
        self.link_snapshots();
        self.read_sequence = self.read_sequence.wrapping_add(1);
        let mut missing = vec![true; count];
        let mut local_hits = vec![false; count];
        let mut queues = (0..self.links.len())
            .map(|_| VecDeque::new())
            .collect::<Vec<_>>();
        for (index, page) in output.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
            let key = base + index as u64;
            if self
                .local
                .as_mut()
                .is_some_and(|local| local.copy(key, page))
            {
                missing[index] = false;
                local_hits[index] = true;
            } else if let Some(copy) = self.remote.get(&key).filter(|copy| copy.current) {
                queues[copy.peer].push_back(index);
            }
        }
        self.counters.local_reads.fetch_add(
            local_hits.iter().filter(|&&hit| hit).count() as u64,
            Relaxed,
        );
        self.read_remote(base, &mut queues, &mut output, &mut missing)
            .await;
        let ranges = missing_ranges(&missing);
        if !ranges.is_empty() {
            let shadow = self.shadow.clone();
            let submitted = Instant::now();
            let (buffer, times) = tokio::task::spawn_blocking(move || {
                let mut times = Vec::with_capacity(ranges.len());
                for range in ranges {
                    let start = if times.is_empty() {
                        submitted
                    } else {
                        Instant::now()
                    };
                    shadow.read(offset + range.start as u64, &mut output[range.clone()])?;
                    times.push((range.len() / PAGE, start.elapsed()));
                }
                Ok::<_, io::Error>((output, times))
            })
            .await??;
            output = buffer;
            for (pages, elapsed) in times {
                self.disk_reads.observe(pages, elapsed);
                self.counters.shadow_reads.fetch_add(pages as u64, Relaxed);
            }
        }

        // Large sequential requests cannot train the hot-page cache. A scan
        // should not evict a frequently faulted page from a small local arena.
        if count <= MAX_PROMOTION_PAGES
            && let Some(local) = &mut self.local
        {
            for (index, page) in output.as_chunks::<PAGE>().0.iter().enumerate() {
                if !local_hits[index]
                    && let Some(evicted) = local.promote(base + index as u64, page)
                {
                    self.counters.local_promotions.fetch_add(1, Relaxed);
                    self.counters
                        .local_evictions
                        .fetch_add(u64::from(evicted), Relaxed);
                }
            }
            self.counters
                .local_slots
                .store(local.slots() as u64, Relaxed);
        }
        Ok(output)
    }

    async fn read_remote(
        &mut self,
        base: u64,
        queues: &mut [VecDeque<usize>],
        output: &mut IoBuffer,
        missing: &mut [bool],
    ) {
        let deadline = Instant::now() + self.network_budget;
        let explore = self.read_sequence.is_multiple_of(EXPLORE_EVERY);
        let mut disk_calibrated = [false; 3];
        let mut ready = nonempty_peers(queues);
        let mut active = FuturesUnordered::new();
        loop {
            while active.len() < IN_FLIGHT_PEERS && Instant::now() < deadline {
                let Some(peer) = ready.pop_front() else { break };
                let Some(generation) = self.generations[peer] else {
                    continue;
                };
                let indices = take_batch(&mut queues[peer], self.links[peer].batch_limit());
                let pages = indices.len();
                let remote = self.remote_reads[peer].estimate(pages);
                let disk = self.disk_reads.estimate(pages);
                let class = ReadCosts::class(pages);
                // Admit an actual direct-I/O sample even when all previously
                // remote reads hit. Calibrate at most one batch per class.
                let calibrate =
                    !explore && remote.is_some() && disk.is_none() && !disk_calibrated[class];
                disk_calibrated[class] |= calibrate;
                if !calibrate && prefer_remote(remote, disk, explore) {
                    active.push(fetch_batch(
                        &self.links[peer],
                        peer,
                        generation,
                        base,
                        indices,
                    ));
                } else {
                    self.counters
                        .adaptive_disk_reads
                        .fetch_add(pages as u64, Relaxed);
                    if !queues[peer].is_empty() {
                        ready.push_back(peer);
                    }
                }
            }
            let Some((peer, indices, elapsed, response)) = active.next().await else {
                break;
            };
            let Some(pages) = response.filter(|pages| pages.len() == indices.len()) else {
                continue;
            };
            self.remote_reads[peer].observe(indices.len(), elapsed);
            for (index, page) in indices.into_iter().zip(pages) {
                if let Some(page) = page {
                    output[index * PAGE..(index + 1) * PAGE].copy_from_slice(&page);
                    missing[index] = false;
                    self.counters.remote_reads.fetch_add(1, Relaxed);
                } else if let Some(copy) = self.remote.get_mut(&(base + index as u64)) {
                    copy.current = false;
                }
            }
            if !queues[peer].is_empty() {
                ready.push_back(peer);
            }
        }
    }

    pub async fn write(&mut self, offset: u64, input: Vec<u8>, fua: bool) -> io::Result<()> {
        self.validate(offset, input.len())?;
        let mut buffer = self.buffer(input.len())?;
        buffer.copy_from_slice(&input);
        self.write_buffer(offset, buffer, fua).await
    }

    pub async fn write_buffer(
        &mut self,
        offset: u64,
        buffer: IoBuffer,
        fua: bool,
    ) -> io::Result<()> {
        self.validate(offset, buffer.len())?;
        self.finish_disk().await?;
        self.link_snapshots();
        let base = offset / PAGE as u64;
        let count = buffer.len() / PAGE;

        // A failed O_DIRECT write can change part of its range. Remove all
        // affected RAM bytes from consideration before allowing disk I/O.
        for key in base..base + count as u64 {
            if let Some(local) = &mut self.local {
                local.invalidate(key);
            }
            if let Some(copy) = self.remote.get_mut(&key) {
                copy.current = false;
            }
        }
        let shadow = self.shadow.clone();
        self.pending_disk = Some(tokio::task::spawn_blocking(move || {
            shadow.write(offset, &buffer, fua)?;
            Ok(Some(buffer))
        }));
        let buffer = self.finish_disk().await?.unwrap();
        let pages = buffer.as_chunks::<PAGE>().0;
        let mut remote = Vec::new();
        for (index, page) in pages.iter().enumerate() {
            let key = base + index as u64;
            if self
                .local
                .as_mut()
                .is_some_and(|local| local.write(key, page))
            {
                self.counters.local_writes.fetch_add(1, Relaxed);
            } else {
                remote.push(index);
            }
        }
        if let Some(local) = &self.local {
            self.counters
                .local_slots
                .store(local.slots() as u64, Relaxed);
        }
        let remote_count = remote.len();
        let stored = self.write_remote(base, pages, remote).await;
        self.counters
            .remote_writes
            .fetch_add(stored as u64, Relaxed);
        self.counters
            .shadow_only_writes
            .fetch_add((remote_count - stored) as u64, Relaxed);
        Ok(())
    }

    async fn write_remote(
        &mut self,
        base: u64,
        pages: &[[u8; PAGE]],
        mut pending: Vec<usize>,
    ) -> usize {
        let deadline = Instant::now() + self.network_budget;
        let mut failed = vec![false; self.links.len()];
        let mut stored = 0;
        for _ in 0..MAX_WRITE_ROUNDS {
            if pending.is_empty() || Instant::now() >= deadline {
                break;
            }
            let mut queues = self.plan_writes(base, pending, &failed);
            let mut ready = nonempty_peers(&queues);
            let mut active = FuturesUnordered::new();
            pending = Vec::new();
            loop {
                while active.len() < IN_FLIGHT_PEERS && Instant::now() < deadline {
                    let Some(peer) = ready.pop_front() else { break };
                    let Some(generation) = self.generations[peer] else {
                        continue;
                    };
                    active.push(store_batch(
                        &self.links[peer],
                        peer,
                        generation,
                        base,
                        pages,
                        take_batch(&mut queues[peer], self.links[peer].batch_limit()),
                    ));
                }
                let Some((peer, generation, indices, reply)) = active.next().await else {
                    break;
                };
                let mut accepts_more = true;
                if let Some(results) = reply.filter(|results| results.len() == indices.len()) {
                    for (index, success) in indices.into_iter().zip(results) {
                        if success {
                            self.remote.insert(
                                base + index as u64,
                                Remote {
                                    peer,
                                    generation,
                                    current: true,
                                },
                            );
                            stored += 1;
                        } else {
                            pending.push(index);
                            accepts_more = false;
                        }
                    }
                } else {
                    pending.extend(indices);
                    accepts_more = false;
                }
                if accepts_more && !queues[peer].is_empty() {
                    ready.push_back(peer);
                } else if !accepts_more {
                    failed[peer] = true;
                    pending.extend(queues[peer].drain(..));
                }
            }
        }
        stored
    }

    fn plan_writes(
        &mut self,
        base: u64,
        indices: Vec<usize>,
        failed: &[bool],
    ) -> Vec<VecDeque<usize>> {
        let snapshots = self.link_snapshots();
        let mut budget = snapshots
            .iter()
            .map(|status| status.capacity.as_ref().map_or(0, |cap| cap.free_pages))
            .collect::<Vec<_>>();
        let candidates =
            dmf_scheduler::rank_snapshots(&snapshots, indices.len().min(MAX_BATCH) * PAGE);
        let mut queues = (0..self.links.len())
            .map(|_| VecDeque::new())
            .collect::<Vec<_>>();
        let mut fresh = VecDeque::new();

        for index in indices {
            let key = base + index as u64;
            if let Some(copy) = self.remote.get(&key) {
                // Reuse an existing slot. If its update is ambiguous and the
                // generation still lives, keep ownership for the next write.
                if !failed[copy.peer] {
                    queues[copy.peer].push_back(index);
                }
            } else {
                fresh.push_back(index);
            }
        }
        while !fresh.is_empty() {
            let peer = candidates
                .iter()
                .filter(|c| {
                    !failed[c.index]
                        && budget[c.index] > 0
                        && self.generations[c.index] == Some(c.generation)
                })
                .min_by(|left, right| {
                    let projected = |candidate: &dmf_scheduler::Candidate| {
                        candidate.cost_us * (queues[candidate.index].len() / MAX_BATCH + 1) as f64
                    };
                    projected(left).total_cmp(&projected(right))
                })
                .map(|candidate| candidate.index);
            let Some(peer) = peer else { break };
            let available = MAX_BATCH - queues[peer].len() % MAX_BATCH;
            let take = available
                .min(fresh.len())
                .min(budget[peer].try_into().unwrap_or(usize::MAX));
            queues[peer].extend(fresh.drain(..take));
            budget[peer] -= take as u64;
        }
        queues
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        self.finish_disk().await?;
        let shadow = self.shadow.clone();
        self.pending_disk = Some(tokio::task::spawn_blocking(move || {
            shadow.flush().map(|()| None)
        }));
        self.finish_disk().await.map(|_| ())
    }
}

fn missing_ranges(missing: &[bool]) -> Vec<std::ops::Range<usize>> {
    let mut ranges = Vec::<std::ops::Range<usize>>::new();
    for (index, &absent) in missing.iter().enumerate() {
        if !absent {
            continue;
        }
        let start = index * PAGE;
        if let Some(last) = ranges.last_mut().filter(|range| range.end == start) {
            last.end += PAGE;
        } else {
            ranges.push(start..start + PAGE);
        }
    }
    ranges
}

fn nonempty_peers(queues: &[VecDeque<usize>]) -> VecDeque<usize> {
    queues
        .iter()
        .enumerate()
        .filter_map(|(peer, indices)| (!indices.is_empty()).then_some(peer))
        .collect()
}

fn take_batch(queue: &mut VecDeque<usize>, limit: usize) -> Vec<usize> {
    queue.drain(..queue.len().min(limit)).collect()
}

async fn fetch_batch(
    link: &Link,
    peer: usize,
    generation: u64,
    base: u64,
    indices: Vec<usize>,
) -> (usize, Vec<usize>, Duration, Option<Vec<Option<[u8; PAGE]>>>) {
    let keys = indices
        .iter()
        .map(|&index| base + index as u64)
        .collect::<Vec<_>>();
    let start = Instant::now();
    let result = link.get_batch(generation, &keys).await;
    (peer, indices, start.elapsed(), result)
}

async fn store_batch(
    link: &Link,
    peer: usize,
    generation: u64,
    base: u64,
    pages: &[[u8; PAGE]],
    indices: Vec<usize>,
) -> (usize, u64, Vec<usize>, Option<Vec<bool>>) {
    let input = indices
        .iter()
        .map(|&index| (base + index as u64, &pages[index]))
        .collect::<Vec<_>>();
    let result = link.put_batch(generation, &input).await;
    (peer, generation, indices, result)
}

#[cfg(test)]
mod tests;
