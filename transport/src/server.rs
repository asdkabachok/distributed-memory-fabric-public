use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use dmf_protocol as wire;
use memmap2::MmapMut;
use serde::Serialize;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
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
    probe: Vec<u8>,
}

struct Arena {
    ram: MmapMut,
    free: Vec<usize>,
    total: usize,
}

struct Lease<'a> {
    backing: &'a Provider,
    pages: HashMap<u64, usize>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.backing
            .arena
            .lock()
            .unwrap()
            .free
            .extend(self.pages.values().copied());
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
                total: pages,
            }),
            probe,
        })
    }

    pub fn capacity(&self) -> Capacity {
        let arena = self.arena.lock().unwrap();
        Capacity {
            total_pages: arena.total as u64,
            free_pages: arena.free.len() as u64,
        }
    }

    pub async fn listen(
        self: Arc<Self>,
        listener: TcpListener,
        acceptor: TlsAcceptor,
    ) -> io::Result<()> {
        let limit = Arc::new(Semaphore::new(64));
        loop {
            let (socket, _) = listener.accept().await?;
            let Ok(permit) = limit.clone().try_acquire_owned() else {
                continue;
            };
            let provider = self.clone();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = provider.serve(socket, acceptor).await;
            });
        }
    }

    async fn serve(&self, socket: TcpStream, acceptor: TlsAcceptor) -> io::Result<()> {
        socket.set_nodelay(true)?;
        let mut stream = timeout(Duration::from_secs(5), acceptor.accept(socket)).await??;
        if stream.get_ref().1.alpn_protocol() != Some(wire::ALPN) {
            return Err(wire::invalid());
        }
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
            let reply = lease.handle(&message)?;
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
    fn handle(&mut self, message: &[u8]) -> io::Result<Vec<u8>> {
        match message[0] {
            wire::PING if message.len() == 1 => {
                let capacity = self.backing.capacity();
                let mut reply = vec![wire::OK];
                reply.extend_from_slice(&capacity.total_pages.to_be_bytes());
                reply.extend_from_slice(&capacity.free_pages.to_be_bytes());
                return Ok(reply);
            }
            wire::PROBE_UP if message.len() == wire::PROBE + 1 => return Ok(vec![wire::OK]),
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
                let index = match self.pages.get(&key).copied() {
                    Some(index) => index,
                    None => {
                        let Some(index) = arena.free.pop() else {
                            return Ok(vec![wire::FULL]);
                        };
                        self.pages.insert(key, index);
                        index
                    }
                };
                let offset = index * wire::PAGE;
                arena.ram[offset..offset + wire::PAGE].copy_from_slice(&page);
                Ok(vec![wire::OK])
            }
            wire::GET if message.len() == 9 => {
                let Some(index) = self.pages.get(&key) else {
                    return Ok(vec![wire::MISSING]);
                };
                let mut reply = vec![wire::OK];
                let offset = index * wire::PAGE;
                let mut page = [0; wire::PAGE];
                page.copy_from_slice(
                    &self.backing.arena.lock().unwrap().ram[offset..offset + wire::PAGE],
                );
                wire::encode_page(&page, &mut reply);
                Ok(reply)
            }
            wire::FREE if message.len() == 9 => {
                if let Some(index) = self.pages.remove(&key) {
                    self.backing.arena.lock().unwrap().free.push(index);
                }
                Ok(vec![wire::OK])
            }
            _ => Err(wire::invalid()),
        }
    }
}
