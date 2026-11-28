#![cfg(target_os = "linux")]

#[cfg(test)]
mod tests;

use std::{
    fs::{File, OpenOptions},
    io::{self, ErrorKind, Read},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{FileTypeExt, MetadataExt},
            net::UnixStream as StdStream,
        },
    },
    path::Path,
};

use dmf_allocator::{MAX_REQUEST, Pool};
use dmf_protocol::PAGE;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};

const LOCAL_MAGIC: &[u8; 8] = b"DMFNBD01";
const REQUEST: u32 = 0x25609513;
const REPLY: u32 = 0x67446698;
const READ: u16 = 0;
const WRITE: u16 = 1;
const DISC: u16 = 2;
const FLUSH: u16 = 3;
const FUA: u16 = 1;
const FLAGS: libc::c_ulong = 1 | 4 | 8; // HAS_FLAGS, SEND_FLUSH, SEND_FUA

pub async fn serve(listener: UnixListener, mut pool: Pool) -> io::Result<()> {
    loop {
        let (socket, _) = listener.accept().await?;
        if let Err(error) = transmit(socket, &mut pool).await {
            eprintln!("NBD connection ended: {error}");
        }
    }
}

async fn transmit(mut socket: UnixStream, pool: &mut Pool) -> io::Result<()> {
    socket.write_all(LOCAL_MAGIC).await?;
    socket.write_u64(pool.size()).await?;
    loop {
        let mut header = [0; 28];
        socket.read_exact(&mut header).await?;
        if u32::from_be_bytes(header[..4].try_into().unwrap()) != REQUEST {
            return Err(dmf_protocol::invalid());
        }
        let flags = u16::from_be_bytes(header[4..6].try_into().unwrap());
        let command = u16::from_be_bytes(header[6..8].try_into().unwrap());
        let offset = u64::from_be_bytes(header[16..24].try_into().unwrap());
        let length = u32::from_be_bytes(header[24..].try_into().unwrap()) as usize;
        let result = match command {
            DISC => return Ok(()), // protocol defines no reply
            READ if flags == 0 => match pool
                .validate(offset, length)
                .and_then(|()| pool.buffer(length))
            {
                Ok(buffer) => pool.read_into(offset, buffer).await.map(Some),
                Err(error) => Err(error),
            },
            WRITE => {
                if length > MAX_REQUEST {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("NBD write too large: {length} bytes"),
                    ));
                }
                let buffer = if flags & !FUA == 0 {
                    pool.validate(offset, length)
                        .and_then(|()| pool.buffer(length))
                } else {
                    Err(io::Error::from_raw_os_error(libc::EINVAL))
                };
                match buffer {
                    Ok(mut input) => {
                        // Do not publish anything from a truncated request.
                        socket.read_exact(&mut input).await?;
                        pool.write_buffer(offset, input, flags & FUA != 0)
                            .await
                            .map(|()| None)
                    }
                    Err(error) => {
                        discard_payload(&mut socket, length).await?;
                        Err(error)
                    }
                }
            }
            FLUSH if flags == 0 && offset == 0 && length == 0 => pool.flush().await.map(|()| None),
            _ => Err(io::Error::from_raw_os_error(libc::EINVAL)),
        };
        let (errno, data) = match result {
            Ok(data) => (0, data),
            Err(error) => {
                eprintln!(
                    "NBD command {command} flags={flags:#x} offset={offset} length={length}: {error}"
                );
                pool.counters().record_error();
                (
                    if error.raw_os_error() == Some(libc::EINVAL) {
                        libc::EINVAL
                    } else {
                        libc::EIO
                    },
                    None,
                )
            }
        };
        let mut reply = [0; 16];
        reply[..4].copy_from_slice(&REPLY.to_be_bytes());
        reply[4..8].copy_from_slice(&(errno as u32).to_be_bytes());
        reply[8..].copy_from_slice(&header[8..16]);
        socket.write_all(&reply).await?;
        if let Some(data) = data {
            socket.write_all(&data).await?;
        }
    }
}

async fn discard_payload(socket: &mut UnixStream, mut remaining: usize) -> io::Result<()> {
    let mut scratch = [0; PAGE];
    while remaining != 0 {
        let length = remaining.min(scratch.len());
        socket.read_exact(&mut scratch[..length]).await?;
        remaining -= length;
    }
    Ok(())
}

const SET_SOCK: libc::c_ulong = 0xab00;
const SET_BLKSIZE: libc::c_ulong = 0xab01;
const DO_IT: libc::c_ulong = 0xab03;
const CLEAR_SOCK: libc::c_ulong = 0xab04;
const SET_SIZE_BLOCKS: libc::c_ulong = 0xab07;
const DISCONNECT: libc::c_ulong = 0xab08;
const SET_TIMEOUT: libc::c_ulong = 0xab09;
const SET_FLAGS: libc::c_ulong = 0xab0a;

struct Attached<'a>(&'a File);

impl Drop for Attached<'_> {
    fn drop(&mut self) {
        let _ = ioctl(self.0, CLEAR_SOCK, 0);
    }
}

pub fn attach(socket: &Path, device: &Path) -> io::Result<()> {
    let disk = open_device(device)?;
    if in_swap(&disk)? {
        return Err(io::Error::new(
            ErrorKind::ResourceBusy,
            "device is active swap",
        ));
    }
    let mut stream = StdStream::connect(socket)?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
    let mut hello = [0; 16];
    stream.read_exact(&mut hello)?;
    if &hello[..8] != LOCAL_MAGIC {
        return Err(dmf_protocol::invalid());
    }
    let size = u64::from_be_bytes(hello[8..].try_into().unwrap());
    if size == 0 || !size.is_multiple_of(PAGE as u64) {
        return Err(dmf_protocol::invalid());
    }
    let blocks =
        libc::c_ulong::try_from(size / PAGE as u64).map_err(|_| dmf_protocol::invalid())?;
    stream.set_read_timeout(None)?;
    ioctl(&disk, SET_SOCK, stream.as_raw_fd() as libc::c_ulong)?;
    let _cleanup = Attached(&disk);
    ioctl(&disk, SET_BLKSIZE, PAGE as libc::c_ulong)?;
    ioctl(&disk, SET_SIZE_BLOCKS, blocks)?;
    ioctl(&disk, SET_TIMEOUT, 20)?;
    ioctl(&disk, SET_FLAGS, FLAGS)?;
    match ioctl(&disk, DO_IT, 0) {
        Err(error) if error.raw_os_error() == Some(libc::EPIPE) => Ok(()),
        result => result,
    }
}

pub fn detach(device: &Path) -> io::Result<()> {
    let disk = open_device(device)?;
    if in_swap(&disk)? {
        return Err(io::Error::new(
            ErrorKind::ResourceBusy,
            "run swapoff before detaching",
        ));
    }
    ioctl(&disk, DISCONNECT, 0)
}

fn open_device(path: &Path) -> io::Result<File> {
    let disk = OpenOptions::new().read(true).write(true).open(path)?;
    let metadata = disk.metadata()?;
    if !metadata.file_type().is_block_device() || libc::major(metadata.rdev()) != 43 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "expected a Linux NBD block device",
        ));
    }
    // NBD devices can have partitions. The whole disk has no 'partition' attribute.
    let sysfs = format!("/sys/dev/block/43:{}", libc::minor(metadata.rdev()));
    if !Path::new(&sysfs).exists() || Path::new(&sysfs).join("partition").exists() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "expected a whole NBD block device",
        ));
    }
    Ok(disk)
}

fn in_swap(disk: &File) -> io::Result<bool> {
    let rdev = disk.metadata()?.rdev();
    Ok(std::fs::read_to_string("/proc/swaps")?
        .lines()
        .skip(1)
        .filter_map(|line| line.split_whitespace().next())
        .filter_map(|path| std::fs::metadata(path).ok())
        .any(|meta| meta.file_type().is_block_device() && meta.rdev() == rdev))
}

fn ioctl(disk: &File, request: libc::c_ulong, argument: libc::c_ulong) -> io::Result<()> {
    // SAFETY: the device is open and every supported NBD ioctl receives an integer argument.
    let result = unsafe { libc::ioctl(disk.as_raw_fd(), request, argument) };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
