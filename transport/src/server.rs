use std::{
    collections::HashMap,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

use dmf_protocol::{self as wire, batch};
use memmap2::MmapMut;
use serde::Serialize;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

#[derive(Clone, Serialize)]
pub struct Capacity {
    pub total_pages: u64,
    pub free_pages: u64,
}

pub struct Provider {
    arena: Mutex<Arena>,
    total: usize,
    free_count: AtomicUsize,
    probe: Vec<u8>,
}

struct Arena {
    ram: MmapMut,
    free: Vec<usize>,
}

struct Lease<'a> {
    backing: &'a Provider,
    pages: HashMap<u64, usize>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if self.pages.is_empty() {
            return;
        }
        let mut arena = self.backing.arena.lock().unwrap();
        arena.free.extend(self.pages.values().copied());
        self.backing.free_count.store(arena.free.len(), Relaxed);
    }
}

impl Provider {
    pub fn new(pages: usize) -> io::Result<Self> {
        let bytes = pages.checked_mul(wire::PAGE).ok_or_else(wire::invalid)?;
        let mut ram = MmapMut::map_anon(bytes.max(wire::PAGE))?;
        lock_ram(&mut ram)?;
        ram.fill(0);
        let probe = crate::probe_payload(wire::OK)?;
        Ok(Self {
            arena: Mutex::new(Arena {
                ram,
                free: (0..pages).rev().collect(),
            }),
            total: pages,
            free_count: AtomicUsize::new(pages),
            probe,
        })
    }

    pub fn capacity(&self) -> Capacity {
        Capacity {
            total_pages: self.total as u64,
            free_pages: self.free_count.load(Relaxed) as u64,
        }
    }

    pub async fn listen(
        self: Arc<Self>,
        listener: TcpListener,
        acceptor: TlsAcceptor,
    ) -> io::Result<()> {
        let limit = Arc::new(Semaphore::new(64));
        let mut sessions = JoinSet::new();
        loop {
            tokio::select! {
                connection = listener.accept() => {
                    let (socket, _) = connection?;
                    let Ok(permit) = limit.clone().try_acquire_owned() else {
                        continue;
                    };
                    let provider = self.clone();
                    let acceptor = acceptor.clone();
                    sessions.spawn(async move {
                        let _permit = permit;
                        let _ = provider.serve(socket, acceptor).await;
                    });
                }
                _ = sessions.join_next(), if !sessions.is_empty() => {}
            }
        }
    }

    async fn serve(&self, socket: TcpStream, acceptor: TlsAcceptor) -> io::Result<()> {
        socket.set_nodelay(true)?;
        let mut stream = timeout(Duration::from_secs(5), acceptor.accept(socket)).await??;
        let version = wire::negotiated_version(stream.get_ref().1.alpn_protocol())?;
        let mut lease = Lease {
            backing: self,
            pages: HashMap::new(),
        };
        loop {
            let message = timeout(Duration::from_secs(45), wire::recv(&mut stream)).await??;
            if message[0] == wire::PROBE_DOWN && message.len() == 1 {
                timeout(Duration::from_secs(5), wire::send(&mut stream, &self.probe)).await??;
                continue;
            }
            let reply = lease.handle(version, &message)?;
            timeout(Duration::from_secs(5), wire::send(&mut stream, &reply)).await??;
        }
    }
}

#[cfg(unix)]
fn lock_ram(ram: &mut MmapMut) -> io::Result<()> {
    ram.lock()
}

#[cfg(windows)]
fn lock_ram(ram: &mut MmapMut) -> io::Result<()> {
    use windows_sys::Win32::System::{
        Memory::VirtualLock,
        Threading::{GetCurrentProcess, GetProcessWorkingSetSize, SetProcessWorkingSetSize},
    };

    // SAFETY: the mapping is writable and stays alive for both lock attempts.
    let lock = || unsafe { VirtualLock(ram.as_ptr().cast(), ram.len()) } != 0;
    if lock() {
        return Ok(());
    }
    let (mut minimum, mut maximum) = (0, 0);
    // SAFETY: the pseudo handle is valid and the output pointers are writable.
    let process = unsafe { GetCurrentProcess() };
    if unsafe { GetProcessWorkingSetSize(process, &mut minimum, &mut maximum) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let minimum = minimum
        .checked_add(ram.len())
        .and_then(|size| size.checked_add(1024 * 1024))
        .ok_or_else(wire::invalid)?;
    // SAFETY: only the current process is affected.
    if unsafe { SetProcessWorkingSetSize(process, minimum, maximum.max(minimum)) } == 0 || !lock() {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl Lease<'_> {
    fn handle(&mut self, version: u8, message: &[u8]) -> io::Result<Vec<u8>> {
        match message[0] {
            wire::PING if message.len() == 1 => {
                let capacity = self.backing.capacity();
                let mut reply = vec![wire::OK];
                reply.extend_from_slice(&capacity.total_pages.to_be_bytes());
                reply.extend_from_slice(&capacity.free_pages.to_be_bytes());
                return Ok(reply);
            }
            wire::PROBE_UP if message.len() == wire::PROBE + 1 => return Ok(vec![wire::OK]),
            batch::GET_BATCH | batch::PUT_BATCH | batch::FREE_BATCH if version == 2 => {
                return self.handle_batch(batch::decode_request(message)?);
            }
            _ => {}
        }
        let key = u64::from_be_bytes(
            message
                .get(1..9)
                .ok_or_else(wire::invalid)?
                .try_into()
                .unwrap(),
        );
        match message[0] {
            wire::PUT => {
                let page = wire::decode_page(&message[9..])?;
                let mut arena = self.backing.arena.lock().unwrap();
                let stored = arena.put(&mut self.pages, key, &page);
                self.backing.free_count.store(arena.free.len(), Relaxed);
                Ok(vec![if stored { wire::OK } else { wire::FULL }])
            }
            wire::GET if message.len() == 9 => {
                let Some(page) = self.backing.arena.lock().unwrap().get(&self.pages, key) else {
                    return Ok(vec![wire::MISSING]);
                };
                let mut reply = vec![wire::OK];
                wire::encode_page(&page, &mut reply);
                Ok(reply)
            }
            wire::FREE if message.len() == 9 => {
                let mut arena = self.backing.arena.lock().unwrap();
                arena.release(&mut self.pages, key);
                self.backing.free_count.store(arena.free.len(), Relaxed);
                Ok(vec![wire::OK])
            }
            _ => Err(wire::invalid()),
        }
    }

    fn handle_batch(&mut self, request: batch::Request) -> io::Result<Vec<u8>> {
        match request {
            batch::Request::Get(keys) => {
                let pages = {
                    let arena = self.backing.arena.lock().unwrap();
                    keys.into_iter()
                        .map(|key| arena.get(&self.pages, key))
                        .collect::<Vec<_>>()
                };
                batch::encode_get_reply(&pages)
            }
            batch::Request::Put(pages) => {
                let mut arena = self.backing.arena.lock().unwrap();
                let stores = pages
                    .iter()
                    .map(|(key, page)| arena.put(&mut self.pages, *key, page))
                    .collect::<Vec<_>>();
                let free = arena.free.len();
                self.backing.free_count.store(free, Relaxed);
                batch::encode_status_reply(&stores, wire::FULL, free as u64)
            }
            batch::Request::Free(keys) => {
                let mut arena = self.backing.arena.lock().unwrap();
                let freed = keys
                    .into_iter()
                    .map(|key| arena.release(&mut self.pages, key))
                    .collect::<Vec<_>>();
                let free = arena.free.len();
                self.backing.free_count.store(free, Relaxed);
                batch::encode_status_reply(&freed, wire::MISSING, free as u64)
            }
        }
    }
}

impl Arena {
    fn put(&mut self, pages: &mut HashMap<u64, usize>, key: u64, page: &batch::Page) -> bool {
        let index = match pages.entry(key) {
            std::collections::hash_map::Entry::Occupied(slot) => *slot.get(),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let Some(index) = self.free.pop() else {
                    return false;
                };
                *slot.insert(index)
            }
        };
        let offset = index * wire::PAGE;
        self.ram[offset..offset + wire::PAGE].copy_from_slice(page);
        true
    }

    fn get(&self, pages: &HashMap<u64, usize>, key: u64) -> Option<batch::Page> {
        let offset = *pages.get(&key)? * wire::PAGE;
        Some(self.ram[offset..offset + wire::PAGE].try_into().unwrap())
    }

    fn release(&mut self, pages: &mut HashMap<u64, usize>, key: u64) -> bool {
        if let Some(index) = pages.remove(&key) {
            self.free.push(index);
            true
        } else {
            false
        }
    }
}
