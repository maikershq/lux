//! Lock-free-hit SIEVE (USENIX NSDI 2024) bounded cache with exact entry and byte-weight caps.
//!
//! Cache hits only flip an `AtomicBool` visited flag inside `DashMap` with zero mutex contention.
//! Insertions, removals, and evictions update a compact arena-indexed doubly-linked FIFO queue
//! swept by SIEVE's moving `hand` pointer, evicting untouched one-hit entries before hot keys.

use std::{
    hash::Hash,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use dashmap::DashMap;

struct Node<K> {
    key: K,
    visited: Arc<AtomicBool>,
    weight: usize,
    prev: Option<usize>,
    next: Option<usize>,
    alive: bool,
}

struct SieveEntry<V> {
    value: V,
    visited: Arc<AtomicBool>,
    node_idx: usize,
    weight: usize,
}

struct QueueState<K> {
    nodes: Vec<Node<K>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    hand: Option<usize>,
}

impl<K> QueueState<K> {
    fn new() -> Self {
        Self {
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            hand: None,
        }
    }

    fn push_head(&mut self, key: K, visited: Arc<AtomicBool>, weight: usize) -> usize {
        let old_head = self.head;
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Node {
                key,
                visited,
                weight,
                prev: None,
                next: old_head,
                alive: true,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Node {
                key,
                visited,
                weight,
                prev: None,
                next: old_head,
                alive: true,
            });
            slot
        };
        if let Some(h) = old_head {
            self.nodes[h].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
        idx
    }

    fn unlink(&mut self, idx: usize) -> Option<(K, usize)>
    where
        K: Clone,
    {
        let node = self.nodes.get_mut(idx)?;
        if !node.alive {
            return None;
        }
        node.alive = false;
        let prev = node.prev;
        let next = node.next;
        let key = node.key.clone();
        let weight = node.weight;

        if self.hand == Some(idx) {
            self.hand = prev;
        }
        match prev {
            Some(p) => self.nodes[p].next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.nodes[n].prev = prev,
            None => self.tail = prev,
        }
        self.free.push(idx);
        Some((key, weight))
    }

    /// Runs one SIEVE eviction sweep from `hand` (wrapping to `tail`), clearing visited bits in place
    /// and evicting the first unvisited node.
    fn evict_one(&mut self) -> Option<(K, usize)>
    where
        K: Clone,
    {
        let mut cursor = self.hand.or(self.tail)?;
        // At most 2 full passes: pass 1 clears visited bits, pass 2 evicts.
        let max_steps = self.nodes.len().saturating_mul(2).max(1);
        for _ in 0..max_steps {
            let node = &self.nodes[cursor];
            if !node.alive {
                cursor = node.prev.or(self.tail)?;
                continue;
            }
            if node.visited.swap(false, Ordering::Relaxed) {
                cursor = node.prev.or(self.tail)?;
            } else {
                self.hand = node.prev;
                return self.unlink(cursor);
            }
        }
        let tail = self.tail?;
        self.unlink(tail)
    }
}

/// Concurrent SIEVE cache with lock-free reads and dual entry + byte-weight eviction bounds.
pub struct SieveCache<K: Eq + Hash + Clone, V> {
    map: DashMap<K, SieveEntry<V>>,
    queue: Mutex<QueueState<K>>,
    max_entries: usize,
    max_bytes: usize,
    bytes_used: AtomicU64,
}

impl<K: Eq + Hash + Clone, V> SieveCache<K, V> {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        let cap = max_entries.max(64);
        Self {
            map: DashMap::with_capacity(cap.min(4096)),
            queue: Mutex::new(QueueState::new()),
            max_entries: cap,
            max_bytes: max_bytes.max(64 * 1024),
            bytes_used: AtomicU64::new(0),
        }
    }

    /// Lock-free lookup: marks the entry visited with a single relaxed atomic store.
    pub fn get_with<R>(&self, key: &K, f: impl FnOnce(&V) -> R) -> Option<R> {
        let entry = self.map.get(key)?;
        entry.visited.store(true, Ordering::Relaxed);
        Some(f(&entry.value))
    }

    /// Inserts or updates `key` with byte `weight`, returning any evicted keys for index cleanup.
    pub fn upsert(
        &self,
        key: K,
        value: V,
        weight: usize,
        should_replace: impl FnOnce(&V) -> bool,
    ) -> Vec<K> {
        let mut q = self.queue.lock().expect("sieve queue lock");
        let mut evicted = Vec::new();

        if let Some(mut existing) = self.map.get_mut(&key) {
            if !should_replace(&existing.value) {
                return evicted;
            }
            let old_w = existing.weight;
            existing.value = value;
            existing.weight = weight;
            existing.visited.store(true, Ordering::Relaxed);
            if let Some(node) = q.nodes.get_mut(existing.node_idx) {
                node.weight = weight;
            }
            drop(existing);
            self.adjust_bytes(old_w, weight);
            self.enforce_limits(&mut q, Some(&key), &mut evicted);
            return evicted;
        }

        // Enforce room before inserting the new node.
        while self.map.len() >= self.max_entries
            || (self.bytes_used.load(Ordering::Relaxed) as usize).saturating_add(weight)
                > self.max_bytes
        {
            let Some((ek, ew)) = q.evict_one() else {
                break;
            };
            if self.map.remove(&ek).is_some() {
                self.sub_bytes(ew);
                evicted.push(ek);
            }
        }

        let visited = Arc::new(AtomicBool::new(false));
        let node_idx = q.push_head(key.clone(), visited.clone(), weight);
        self.map.insert(
            key,
            SieveEntry {
                value,
                visited,
                node_idx,
                weight,
            },
        );
        self.bytes_used.fetch_add(weight as u64, Ordering::Relaxed);
        evicted
    }

    pub fn remove(&self, key: &K) -> bool {
        let mut q = self.queue.lock().expect("sieve queue lock");
        if let Some((_, entry)) = self.map.remove(key) {
            let _ = q.unlink(entry.node_idx);
            self.sub_bytes(entry.weight);
            return true;
        }
        false
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn bytes_used(&self) -> u64 {
        self.bytes_used.load(Ordering::Relaxed)
    }

    fn adjust_bytes(&self, old_w: usize, new_w: usize) {
        if new_w >= old_w {
            self.bytes_used
                .fetch_add((new_w - old_w) as u64, Ordering::Relaxed);
        } else {
            self.sub_bytes(old_w - new_w);
        }
    }

    fn sub_bytes(&self, delta: usize) {
        let cur = self.bytes_used.load(Ordering::Relaxed);
        self.bytes_used
            .store(cur.saturating_sub(delta as u64), Ordering::Relaxed);
    }

    fn enforce_limits(&self, q: &mut QueueState<K>, keep: Option<&K>, evicted: &mut Vec<K>) {
        let mut attempts = 0usize;
        let limit = self.map.len().saturating_add(1);
        while (self.map.len() > self.max_entries
            || (self.bytes_used.load(Ordering::Relaxed) as usize) > self.max_bytes)
            && attempts < limit
        {
            attempts += 1;
            let Some((ek, ew)) = q.evict_one() else {
                break;
            };
            if keep.is_some_and(|k| *k == ek) {
                let visited = Arc::new(AtomicBool::new(true));
                let idx = q.push_head(ek.clone(), visited.clone(), ew);
                if let Some(mut e) = self.map.get_mut(&ek) {
                    e.node_idx = idx;
                    e.visited = visited;
                }
                break;
            }
            if self.map.remove(&ek).is_some() {
                self.sub_bytes(ew);
                evicted.push(ek);
            }
        }
    }
}
