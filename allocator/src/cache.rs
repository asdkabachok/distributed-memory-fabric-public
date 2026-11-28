use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
};

use dmf_protocol::PAGE;
use memmap2::MmapMut;

pub(crate) struct LocalCache {
    arena: MmapMut,
    indices: HashMap<u64, usize>,
    slots: Vec<Slot>,
    hand: usize,
    recent: Recent,
}

struct Slot {
    key: u64,
    valid: bool,
    referenced: bool,
}

struct Recent {
    capacity: usize,
    keys: HashSet<u64>,
    order: VecDeque<u64>,
}

impl Recent {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            keys: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    fn seen(&mut self, key: u64) -> bool {
        if !self.keys.insert(key) {
            return true;
        }
        if self.order.len() == self.capacity {
            self.keys.remove(&self.order.pop_front().unwrap());
        }
        self.order.push_back(key);
        false
    }
}

impl LocalCache {
    pub(crate) fn new(pages: usize) -> io::Result<Self> {
        let bytes = pages.checked_mul(PAGE).ok_or_else(dmf_protocol::invalid)?;
        let mut arena = MmapMut::map_anon(bytes)?;
        arena.lock()?;
        arena.fill(0);
        Ok(Self {
            arena,
            indices: HashMap::new(),
            slots: Vec::new(),
            hand: 0,
            recent: Recent::new(pages.saturating_mul(2).clamp(64, 8192)),
        })
    }

    pub(crate) fn slots(&self) -> usize {
        self.slots.len()
    }

    pub(crate) fn invalidate(&mut self, key: u64) {
        if let Some(&index) = self.indices.get(&key) {
            self.slots[index].valid = false;
        }
    }

    pub(crate) fn copy(&mut self, key: u64, page: &mut [u8; PAGE]) -> bool {
        let Some(&index) = self.indices.get(&key) else {
            return false;
        };
        let slot = &mut self.slots[index];
        if !slot.valid {
            return false;
        }
        page.copy_from_slice(&self.arena[index * PAGE..(index + 1) * PAGE]);
        slot.referenced = true;
        true
    }

    pub(crate) fn write(&mut self, key: u64, page: &[u8; PAGE]) -> bool {
        self.store(key, page, false).is_some()
    }

    /// Avoid filling the arena from a cold sequential read. Admit a page after
    /// a second access within the bounded ghost queue.
    pub(crate) fn promote(&mut self, key: u64, page: &[u8; PAGE]) -> Option<bool> {
        if !self.recent.seen(key) {
            return None;
        }
        self.store(key, page, true)
    }

    fn store(&mut self, key: u64, page: &[u8; PAGE], evict: bool) -> Option<bool> {
        let (index, evicted) = if let Some(&index) = self.indices.get(&key) {
            (index, false)
        } else if self.slots.len() < self.arena.len() / PAGE {
            let index = self.slots.len();
            self.slots.push(Slot {
                key,
                valid: false,
                referenced: false,
            });
            (index, false)
        } else if evict {
            let index = self.victim();
            self.indices.remove(&self.slots[index].key);
            self.slots[index] = Slot {
                key,
                valid: false,
                referenced: true,
            };
            (index, true)
        } else {
            return None;
        };
        self.indices.insert(key, index);
        self.arena[index * PAGE..(index + 1) * PAGE].copy_from_slice(page);
        self.slots[index].valid = true;
        Some(evicted)
    }

    fn victim(&mut self) -> usize {
        loop {
            let index = self.hand;
            self.hand = (self.hand + 1) % self.slots.len();
            let slot = &mut self.slots[index];
            if !slot.valid || !std::mem::replace(&mut slot.referenced, false) {
                return index;
            }
        }
    }
}
