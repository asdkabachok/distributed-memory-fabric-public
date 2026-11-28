use std::{
    collections::VecDeque,
    io,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex, Weak},
};

use dmf_protocol::PAGE;
use memmap2::MmapMut;

const MAX_RETAINED_BYTES: usize = 8 * 1024 * 1024;
const MAX_RETAINED_BUFFERS: usize = 8;
const MAX_REUSABLE_BUFFER: usize = 2 * 1024 * 1024;

#[derive(Default)]
pub struct BufferPool {
    idle: Arc<Mutex<Idle>>,
}

#[derive(Default)]
struct Idle {
    buffers: VecDeque<MmapMut>,
    bytes: usize,
}

impl BufferPool {
    /// Returns an exclusive page-aligned buffer containing unspecified bytes.
    /// Callers must initialize the requested range before exposing it.
    pub fn take(&self, size: usize) -> io::Result<IoBuffer> {
        if size == 0 || !size.is_multiple_of(PAGE) || size > crate::MAX_REQUEST {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        let capacity = if size <= MAX_REUSABLE_BUFFER {
            size.next_power_of_two()
        } else {
            size
        };
        let cached = if capacity <= MAX_REUSABLE_BUFFER {
            let mut idle = self.idle.lock().unwrap();
            let found = idle
                .buffers
                .iter()
                .position(|mapping| mapping.len() == capacity);
            found.map(|index| {
                idle.bytes -= capacity;
                idle.buffers.remove(index).unwrap()
            })
        } else {
            None
        };
        let mapping = match cached {
            Some(mapping) => mapping,
            None => MmapMut::map_anon(capacity)?,
        };
        Ok(IoBuffer {
            mapping: Some(mapping),
            size,
            idle: Arc::downgrade(&self.idle),
        })
    }
}

pub struct IoBuffer {
    mapping: Option<MmapMut>,
    size: usize,
    idle: Weak<Mutex<Idle>>,
}

impl Deref for IoBuffer {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.mapping.as_ref().unwrap()[..self.size]
    }
}

impl DerefMut for IoBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.mapping.as_mut().unwrap()[..self.size]
    }
}

impl Drop for IoBuffer {
    fn drop(&mut self) {
        let mapping = self.mapping.take().unwrap();
        if mapping.len() > MAX_REUSABLE_BUFFER {
            return;
        }
        let Some(owner) = self.idle.upgrade() else {
            return;
        };
        let mut idle = owner.lock().unwrap();
        while idle.bytes + mapping.len() > MAX_RETAINED_BYTES
            || idle.buffers.len() >= MAX_RETAINED_BUFFERS
        {
            let oldest = idle.buffers.pop_front().unwrap();
            idle.bytes -= oldest.len();
        }
        idle.bytes += mapping.len();
        idle.buffers.push_back(mapping);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_buffers_are_exclusive_and_reused_at_the_request_length() {
        let pool = BufferPool::default();
        let mut first = pool.take(3 * PAGE).unwrap();
        let mut second = pool.take(4 * PAGE).unwrap();
        assert_eq!(first.as_ptr().addr() % PAGE, 0);
        assert_eq!(second.as_ptr().addr() % PAGE, 0);
        assert_ne!(first.as_ptr(), second.as_ptr());
        first.fill(0x41);
        second.fill(0x72);
        assert!(first.iter().all(|&byte| byte == 0x41));
        let first_address = first.as_ptr();
        drop(first);
        assert_eq!(pool.idle.lock().unwrap().bytes, 4 * PAGE);
        let reused = pool.take(3 * PAGE).unwrap();
        assert_eq!(reused.as_ptr(), first_address);
        assert_eq!(reused.len(), 3 * PAGE);
        assert_eq!(pool.idle.lock().unwrap().bytes, 0);
    }

    #[test]
    fn keeping_idle_buffers_respects_byte_and_count_limits() {
        let pool = BufferPool::default();
        assert!(pool.take(0).is_err());
        assert!(pool.take(PAGE - 1).is_err());
        assert!(pool.take(crate::MAX_REQUEST + PAGE).is_err());
        let big = pool.take(MAX_REUSABLE_BUFFER + PAGE).unwrap();
        drop(big);
        assert!(pool.idle.lock().unwrap().buffers.is_empty());

        let buffers = (0..MAX_RETAINED_BUFFERS + 2)
            .map(|_| pool.take(PAGE).unwrap())
            .collect::<Vec<_>>();
        drop(buffers);
        assert_eq!(
            pool.idle.lock().unwrap().buffers.len(),
            MAX_RETAINED_BUFFERS
        );

        let buffers = (0..(MAX_RETAINED_BYTES / MAX_REUSABLE_BUFFER) + 2)
            .map(|_| pool.take(MAX_REUSABLE_BUFFER).unwrap())
            .collect::<Vec<_>>();
        drop(buffers);
        let idle = pool.idle.lock().unwrap();
        assert_eq!(idle.bytes, MAX_RETAINED_BYTES);
        assert_eq!(idle.buffers.len(), MAX_RETAINED_BYTES / MAX_REUSABLE_BUFFER);
    }
}
