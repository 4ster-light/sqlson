//! A small LRU buffer pool for decoded pages of written tables.
//!
//! Written tables are kept as immutable page snapshots. The buffer pool caches
//! the decoded [`Batch`] for a `(table generation, page, projection)` key and
//! evicts the least recently used entry when it is full. Active scans hold an
//! `Arc` to the cached batch, so eviction never invalidates a reader's page.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use sqlson_types::{Batch, Error, Result};

/// Cache key for one decoded page and projection.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct PageKey {
    pub(crate) table_id: u64,
    pub(crate) page: usize,
    pub(crate) projection: Vec<usize>,
}

#[derive(Debug)]
struct Frame {
    batch: Arc<Batch>,
    last_used: u64,
}

#[derive(Debug, Default)]
struct PoolState {
    frames: HashMap<PageKey, Frame>,
    tick: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

/// Bounded cache of decoded page batches.
#[derive(Debug)]
pub(crate) struct BufferPool {
    capacity: usize,
    state: Mutex<PoolState>,
}

impl BufferPool {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: Mutex::new(PoolState::default()),
        }
    }

    /// Returns the cached batch for `key`, decoding it with `load` on a miss.
    pub(crate) fn get_or_load<F>(&self, key: PageKey, load: F) -> Result<Arc<Batch>>
    where
        F: FnOnce() -> Result<Batch>,
    {
        {
            let mut state = self.lock_state()?;
            state.tick += 1;
            let tick = state.tick;
            if let Some(frame) = state.frames.get_mut(&key) {
                frame.last_used = tick;
                let batch = Arc::clone(&frame.batch);
                state.hits += 1;
                return Ok(batch);
            }
            state.misses += 1;
        }

        let batch = Arc::new(load()?);

        let mut state = self.lock_state()?;
        state.tick += 1;
        let tick = state.tick;
        if let Some(frame) = state.frames.get_mut(&key) {
            frame.last_used = tick;
            let batch = Arc::clone(&frame.batch);
            state.hits += 1;
            return Ok(batch);
        }
        if state.frames.len() >= self.capacity {
            let mut oldest_key: Option<PageKey> = None;
            let mut oldest_tick = u64::MAX;
            for (candidate, frame) in &state.frames {
                if frame.last_used < oldest_tick {
                    oldest_tick = frame.last_used;
                    oldest_key = Some(candidate.clone());
                }
            }
            if let Some(oldest) = oldest_key {
                state.frames.remove(&oldest);
                state.evictions += 1;
            }
        }
        state.frames.insert(
            key,
            Frame {
                batch: Arc::clone(&batch),
                last_used: tick,
            },
        );
        Ok(batch)
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, PoolState>> {
        self.state
            .lock()
            .map_err(|_| Error::Internal("buffer pool lock was poisoned".to_string()))
    }

    #[cfg(test)]
    pub(crate) fn stats(&self) -> (u64, u64, u64, usize) {
        match self.state.lock() {
            Ok(state) => (
                state.hits,
                state.misses,
                state.evictions,
                state.frames.len(),
            ),
            Err(_) => (0, 0, 0, 0),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_types::Schema;

    fn key(page: usize) -> PageKey {
        PageKey {
            table_id: 1,
            page,
            projection: vec![0],
        }
    }

    fn batch() -> Batch {
        let schema = Arc::new(Schema::new(vec![sqlson_types::Field::new(
            "a",
            sqlson_types::DataType::Int64,
            true,
        )]));
        Batch::empty(schema)
    }

    #[test]
    fn caches_and_evicts_least_recently_used_pages() {
        let pool = BufferPool::new(2);
        let first = pool.get_or_load(key(0), || Ok(batch())).unwrap();
        let second = pool.get_or_load(key(1), || Ok(batch())).unwrap();
        // Touch page 0 so page 1 becomes the least recently used entry.
        let first_again = pool.get_or_load(key(0), || Ok(batch())).unwrap();
        assert!(Arc::ptr_eq(&first, &first_again));
        assert_eq!(pool.stats(), (1, 2, 0, 2));

        pool.get_or_load(key(2), || Ok(batch())).unwrap();
        assert_eq!(pool.stats(), (1, 3, 1, 2));
        // Page 1 was evicted; page 0 and page 2 remain.
        pool.get_or_load(key(0), || Ok(batch())).unwrap();
        let stats = pool.stats();
        assert_eq!(stats.0, 2, "page 0 should still be cached");
        assert!(!Arc::ptr_eq(
            &second,
            &pool.get_or_load(key(1), || Ok(batch())).unwrap()
        ));
    }

    #[test]
    fn eviction_keeps_reader_arc_alive() {
        let pool = BufferPool::new(1);
        let held = pool.get_or_load(key(0), || Ok(batch())).unwrap();
        pool.get_or_load(key(1), || Ok(batch())).unwrap();
        assert_eq!(pool.stats().2, 1);
        assert_eq!(held.num_rows(), 0);
    }
}
