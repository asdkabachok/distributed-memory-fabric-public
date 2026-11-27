#![cfg(target_os = "linux")]

mod shadow;

use std::{
    collections::HashMap,
    io::{self, ErrorKind},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use dmf_protocol::PAGE;
use dmf_transport::Link;
use memmap2::MmapMut;
use serde::Serialize;
use shadow::Shadow;

pub const MAX_REQUEST: usize = 32 * 1024 * 1024;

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
        }
    }

    pub fn record_error(&self) {
        self.io_errors.fetch_add(1, Relaxed);
    }
}

#[derive(Clone, Copy)]
struct Remote {
    link: usize,
    generation: u64,
    current: bool,
}

enum CopyLocation {
    Local(usize),
    Remote(Remote),
}

pub struct Pool {
    cache: HashMap<u64, CopyLocation>,
    local: Option<MmapMut>,
    local_used: usize,
    links: Vec<Arc<Link>>,
    shadow: Arc<Shadow>,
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
        let local = if local_pages > 0 {
            let bytes = local_pages
                .checked_mul(PAGE)
                .ok_or_else(dmf_protocol::invalid)?;
            let mut local = MmapMut::map_anon(bytes)?;
            local.lock()?;
            local.fill(0);
            Some(local)
        } else {
            None
        };
        Ok(Self {
            cache: HashMap::new(),
            local,
            local_used: 0,
            links,
            shadow: Arc::new(Shadow::create(shadow_path, size)?),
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

    pub async fn read(&mut self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.validate(offset, length)?;
        let deadline = Instant::now() + self.network_budget;
        let mut output = vec![0; length];
        let mut holes: Vec<std::ops::Range<usize>> = Vec::new();
        for (index, page) in output.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
            let key = offset / PAGE as u64 + index as u64;
            let from_cache = match self.cache.get(&key) {
                Some(CopyLocation::Local(slot)) => {
                    let start = slot * PAGE;
                    page.copy_from_slice(&self.local.as_ref().unwrap()[start..start + PAGE]);
                    self.counters.local_reads.fetch_add(1, Relaxed);
                    true
                }
                Some(CopyLocation::Remote(copy)) if copy.current && Instant::now() < deadline => {
                    if let Some(data) = self.links[copy.link].get(copy.generation, key).await {
                        page.copy_from_slice(&data);
                        self.counters.remote_reads.fetch_add(1, Relaxed);
                        true
                    } else {
                        false
                    }
                }
                _ => false,
            };
            if !from_cache {
                let start = index * PAGE;
                if let Some(last) = holes.last_mut().filter(|range| range.end == start) {
                    last.end += PAGE;
                } else {
                    holes.push(start..start + PAGE);
                }
            }
        }
        if holes.is_empty() {
            return Ok(output);
        }
        let shadow = self.shadow.clone();
        let counters = self.counters.clone();
        tokio::task::spawn_blocking(move || {
            for range in holes {
                let pages = range.len() / PAGE;
                shadow.read(offset + range.start as u64, &mut output[range])?;
                counters.shadow_reads.fetch_add(pages as u64, Relaxed);
            }
            Ok(output)
        })
        .await?
    }

    pub async fn write(&mut self, offset: u64, input: Vec<u8>, fua: bool) -> io::Result<()> {
        self.validate(offset, input.len())?;
        let shadow = self.shadow.clone();
        // NBD processes a single request at a time. Publish RAM copies after the backup write.
        let input = tokio::task::spawn_blocking(move || {
            shadow.write(offset, &input, fua)?;
            Ok::<_, io::Error>(input)
        })
        .await??;

        let deadline = Instant::now() + self.network_budget;
        for (index, page) in input.as_chunks::<PAGE>().0.iter().enumerate() {
            let key = offset / PAGE as u64 + index as u64;
            if self.store_local(key, page) {
                self.counters.local_writes.fetch_add(1, Relaxed);
            } else if self.store_remote(key, page, deadline).await {
                self.counters.remote_writes.fetch_add(1, Relaxed);
            } else {
                self.counters.shadow_only_writes.fetch_add(1, Relaxed);
            }
        }
        Ok(())
    }

    fn store_local(&mut self, key: u64, page: &[u8]) -> bool {
        let Some(local) = self.local.as_mut() else {
            return false;
        };
        let index = match self.cache.get(&key) {
            Some(CopyLocation::Local(index)) => *index,
            _ if self.local_used < local.len() / PAGE => {
                let index = self.local_used;
                self.local_used += 1;
                self.counters
                    .local_slots
                    .store(self.local_used as u64, Relaxed);
                self.cache.insert(key, CopyLocation::Local(index));
                index
            }
            _ => return false,
        };
        local[index * PAGE..(index + 1) * PAGE].copy_from_slice(page);
        true
    }

    async fn store_remote(&mut self, key: u64, page: &[u8], deadline: Instant) -> bool {
        if let Some(CopyLocation::Remote(copy)) = self.cache.get_mut(&key) {
            copy.current = false;
            let link = &self.links[copy.link];
            if link.snapshot().generation == Some(copy.generation) {
                // Keep ownership of this slot even when a probe holds the link.
                // The outdated copy cannot be read until a new PUT succeeds.
                copy.current =
                    Instant::now() < deadline && link.put(copy.generation, key, page, false).await;
                return copy.current;
            }
            self.cache.remove(&key);
        }
        if Instant::now() >= deadline {
            return false;
        }
        for (link, generation) in dmf_scheduler::rank(&self.links, PAGE) {
            if Instant::now() >= deadline {
                break;
            }
            if self.links[link].put(generation, key, page, true).await {
                self.cache.insert(
                    key,
                    CopyLocation::Remote(Remote {
                        link,
                        generation,
                        current: true,
                    }),
                );
                return true;
            }
        }
        false
    }

    pub async fn flush(&self) -> io::Result<()> {
        let shadow = self.shadow.clone();
        tokio::task::spawn_blocking(move || shadow.flush()).await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_first_and_shadow_preserves_acknowledged_data() {
        let root = tempfile::tempdir_in(".").unwrap();
        let path = root.path().join("fresh");
        let mut pool = Pool::new(
            3 * PAGE as u64,
            1,
            vec![],
            &path,
            Duration::from_millis(100),
        )
        .unwrap();
        assert_eq!(pool.read(0, 3 * PAGE).await.unwrap(), vec![0; 3 * PAGE]);
        let mut data = vec![0x1a; PAGE];
        data.extend(vec![0xb2; PAGE]);
        pool.write(0, data.clone(), true).await.unwrap();
        assert_eq!(pool.read(0, 2 * PAGE).await.unwrap(), data);
        let report = pool.counters().report();
        assert_eq!(report.local_writes, 1);
        assert_eq!(report.local_reads, 1);
        assert_eq!(report.shadow_only_writes, 1);
        assert_eq!(report.shadow_reads, 4);
        assert!(pool.read(512, PAGE).await.is_err());
        assert!(pool.read(u64::MAX - PAGE as u64 + 1, PAGE).await.is_err());
        assert!(pool.write(0, vec![1; 512], false).await.is_err());
        pool.flush().await.unwrap();
        assert_eq!(&std::fs::read(&path).unwrap()[..2 * PAGE], data);
        assert!(Pool::new(3 * PAGE as u64, 0, vec![], &path, Duration::ZERO).is_err());
        assert_eq!(&std::fs::read(&path).unwrap()[..2 * PAGE], data);
    }
}
