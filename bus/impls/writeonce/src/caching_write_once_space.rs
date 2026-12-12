/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::time::Duration;

use agentbus_api::Clock;
use agentbus_api::Environment;
use agentbus_api::MonotonicInstant;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use bytes::Bytes;
use lru::LruCache;

/// Caches confirmed immutable values from a backing write-once space.
///
/// Clones share a bounded LRU cache and clone the backing space, whose clones
/// must address the same storage. Space IDs and addresses must not be reused or
/// deleted while cached values may remain reachable. For expiring backends,
/// `with_write_ttl` restricts caching to confirmed writes with expiry deadlines.
#[derive(Clone)]
pub struct CachingWriteOnceSpace<W> {
    inner: W,
    cache: Rc<RefCell<Cache>>,
}

const DEFAULT_MAX_ENTRY_VALUE_BYTES: usize = 64 * 1024;

struct CachedValue {
    value: Bytes,
    expires_at: Option<MonotonicInstant>,
}

/// Limits for a [`CachingWriteOnceSpace`]. Any zero limit disables caching.
#[derive(Clone, Copy, Debug, Default)]
pub struct WriteOnceCacheLimits {
    pub max_entries: usize,
    pub max_value_bytes: usize,
    pub max_entry_value_bytes: usize,
}

struct WriteTtl {
    ttl: Duration,
    now: Rc<dyn Fn() -> MonotonicInstant>,
}

struct Cache {
    write_ttl: Option<WriteTtl>,
    values: LruCache<(String, u64), CachedValue>,
    value_bytes: usize,
    max_entries: usize,
    max_value_bytes: usize,
    max_entry_value_bytes: usize,
}

impl Cache {
    fn now(&self) -> Option<MonotonicInstant> {
        self.write_ttl.as_ref().map(|write_ttl| (write_ttl.now)())
    }

    fn get(
        &mut self,
        space_id: &str,
        address: u64,
        now: Option<MonotonicInstant>,
    ) -> Option<Bytes> {
        self.values
            .get(&(space_id.to_owned(), address))
            .filter(|entry| match (entry.expires_at, now) {
                (Some(deadline), Some(now)) => now < deadline,
                _ => true,
            })
            .map(|entry| entry.value.clone())
    }

    fn insert(
        &mut self,
        space_id: &str,
        address: u64,
        value: Bytes,
        expires_at: Option<MonotonicInstant>,
    ) {
        let key = (space_id.to_owned(), address);
        if self.max_entries == 0
            || self.max_value_bytes == 0
            || self.max_entry_value_bytes == 0
            || value.len() > self.max_value_bytes
            || value.len() > self.max_entry_value_bytes
            || self.values.contains(&key)
        {
            return;
        }

        while value.len() > self.max_value_bytes.saturating_sub(self.value_bytes) {
            let Some((_, removed)) = self.values.pop_lru() else {
                return;
            };
            self.value_bytes -= removed.value.len();
        }
        self.value_bytes += value.len();
        if let Some((_, removed)) = self.values.push(key, CachedValue { value, expires_at }) {
            self.value_bytes -= removed.value.len();
        }
    }
}

impl<W> CachingWriteOnceSpace<W> {
    /// Wrap `inner` with entry-count and total-value-byte limits, and a 64 KiB
    /// per-entry limit. Either supplied limit being zero disables caching.
    /// Cache hits refresh LRU eviction order.
    pub fn new(inner: W, max_entries: usize, max_value_bytes: usize) -> Self {
        Self::new_with_entry_limit(
            inner,
            WriteOnceCacheLimits {
                max_entries,
                max_value_bytes,
                max_entry_value_bytes: DEFAULT_MAX_ENTRY_VALUE_BYTES,
            },
        )
    }

    /// Wrap `inner` with explicit entry-count, total-value-byte, and per-entry
    /// value-byte limits. Any zero limit disables caching. Oversized values
    /// bypass the cache without evicting existing entries.
    pub fn new_with_entry_limit(inner: W, limits: WriteOnceCacheLimits) -> Self {
        let WriteOnceCacheLimits {
            max_entries,
            max_value_bytes,
            max_entry_value_bytes,
        } = limits;
        Self {
            inner,
            cache: Rc::new(RefCell::new(Cache {
                write_ttl: None,
                values: LruCache::new(NonZeroUsize::new(max_entries).unwrap_or(NonZeroUsize::MIN)),
                value_bytes: 0,
                max_entries,
                max_value_bytes,
                max_entry_value_bytes,
            })),
        }
    }

    /// Cache only confirmed writes, expiring them after the backing write TTL on
    /// the environment's monotonic clock. Positive backing reads are not cached
    /// because their remaining TTL is unknown. The backing TTL must begin no earlier
    /// than the start of `write`.
    pub fn with_write_ttl<E: Environment + 'static>(
        self,
        environment: Rc<E>,
        ttl: Duration,
    ) -> Self {
        {
            let mut cache = self.cache.borrow_mut();
            cache.write_ttl = Some(WriteTtl {
                ttl,
                now: Rc::new(move || environment.with_clock(|clock| clock.monotonic_time())),
            });
            cache.values.clear();
            cache.value_bytes = 0;
        }
        self
    }
}

impl<W: WriteOnceSpace> WriteOnceSpace for CachingWriteOnceSpace<W> {
    fn window_size(&self) -> NonZeroU64 {
        self.inner.window_size()
    }

    async fn tail(&self, space_id: &str) -> WriteOnceResult<u64> {
        self.inner.tail(space_id).await
    }

    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        let expires_at = {
            let cache = self.cache.borrow();
            cache
                .now()
                .zip(cache.write_ttl.as_ref())
                .map(|(now, write_ttl)| now + write_ttl.ttl)
        };
        self.inner.write(space_id, address, value.clone()).await?;
        self.cache
            .borrow_mut()
            .insert(space_id, address, value, expires_at);
        Ok(())
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        let cached = {
            let mut cache = self.cache.borrow_mut();
            let now = cache.now();
            cache.get(space_id, address, now)
        };
        if let Some(value) = cached {
            return Ok(Some(value));
        }
        let Some(value) = self.inner.read(space_id, address).await? else {
            return Ok(None);
        };
        if self.cache.borrow().write_ttl.is_none() {
            self.cache
                .borrow_mut()
                .insert(space_id, address, value.clone(), None);
        }
        Ok(Some(value))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use agentbus_api::RealEnvironment;
    use agentbus_api::WriteOnceError;
    use futures::executor::block_on;

    use super::*;
    use crate::InMemoryWriteOnceSpace;

    #[derive(Clone)]
    struct CountingSpace {
        inner: InMemoryWriteOnceSpace,
        reads: Rc<Cell<usize>>,
        writes: Rc<Cell<usize>>,
        tails: Rc<Cell<usize>>,
        fail_next_write: Rc<Cell<Option<bool>>>,
        fail_next_read: Rc<Cell<bool>>,
    }

    impl Default for CountingSpace {
        fn default() -> Self {
            Self {
                inner: InMemoryWriteOnceSpace::new(crate::WindowedSequencer::WINDOW_SIZE),
                reads: Rc::default(),
                writes: Rc::default(),
                tails: Rc::default(),
                fail_next_write: Rc::default(),
                fail_next_read: Rc::default(),
            }
        }
    }

    impl WriteOnceSpace for CountingSpace {
        fn window_size(&self) -> NonZeroU64 {
            self.inner.window_size()
        }

        async fn tail(&self, space_id: &str) -> WriteOnceResult<u64> {
            self.tails.set(self.tails.get() + 1);
            self.inner.tail(space_id).await
        }

        async fn write(
            &mut self,
            space_id: &str,
            address: u64,
            value: Bytes,
        ) -> WriteOnceResult<()> {
            self.writes.set(self.writes.get() + 1);
            match self.fail_next_write.take() {
                Some(commit) => {
                    if commit {
                        self.inner.write(space_id, address, value).await?;
                    }
                    Err(WriteOnceError::Timeout(anyhow::anyhow!("injected timeout")))
                }
                None => self.inner.write(space_id, address, value).await,
            }
        }

        async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
            self.reads.set(self.reads.get() + 1);
            if self.fail_next_read.replace(false) {
                return Err(WriteOnceError::Timeout(anyhow::anyhow!(
                    "injected read timeout"
                )));
            }
            self.inner.read(space_id, address).await
        }
    }

    #[test]
    fn failed_reads_do_not_populate_the_cache() {
        block_on(async {
            let mut backing = CountingSpace::default();
            backing.write("a", 0, Bytes::from("value")).await.unwrap();
            let space = CachingWriteOnceSpace::new(backing.clone(), 16, 1024);
            backing.fail_next_read.set(true);
            assert!(matches!(
                space.read("a", 0).await,
                Err(WriteOnceError::Timeout(_))
            ));
            assert_eq!(
                space.read("a", 0).await.unwrap(),
                Some(Bytes::from("value"))
            );
            assert_eq!(backing.reads.get(), 2);
            backing.fail_next_read.set(true);
            assert_eq!(
                space.read("a", 0).await.unwrap(),
                Some(Bytes::from("value"))
            );
            assert_eq!(
                backing.reads.get(),
                2,
                "a cache hit must not reach the failing backend"
            );
            assert!(matches!(
                space.read("a", 1).await,
                Err(WriteOnceError::Timeout(_))
            ));
            assert_eq!(space.read("a", 1).await.unwrap(), None);
        });
    }

    #[test]
    fn ttl_cache_retains_local_writes_but_not_remote_reads() {
        block_on(async {
            let mut backing = CountingSpace::default();
            backing.write("a", 0, Bytes::from("remote")).await.unwrap();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 1024)
                .with_write_ttl(Rc::new(RealEnvironment::new()), Duration::from_secs(60));
            for _ in 0..2 {
                assert_eq!(
                    space.read("a", 0).await.unwrap(),
                    Some(Bytes::from("remote"))
                );
            }
            assert_eq!(backing.reads.get(), 2);
            space.write("a", 1, Bytes::from("local")).await.unwrap();
            assert_eq!(
                space.clone().read("a", 1).await.unwrap(),
                Some(Bytes::from("local"))
            );
            assert_eq!(backing.reads.get(), 2);

            let deadline = space
                .cache
                .borrow()
                .values
                .peek(&("a".to_owned(), 1))
                .expect("confirmed write should be cached")
                .expires_at
                .expect("TTL cache should attach a deadline");
            let origin = MonotonicInstant::from_duration_since_clock_origin(Duration::ZERO);
            let just_before = MonotonicInstant::from_duration_since_clock_origin(
                deadline.duration_since(origin) - Duration::from_nanos(1),
            );
            assert_eq!(
                space.cache.borrow_mut().get("a", 1, Some(just_before)),
                Some(Bytes::from("local"))
            );
            assert_eq!(space.cache.borrow_mut().get("a", 1, Some(deadline)), None);
        });
    }

    #[test]
    fn expired_local_write_is_read_from_backing_again() {
        block_on(async {
            let backing = CountingSpace::default();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 1024)
                .with_write_ttl(Rc::new(RealEnvironment::new()), Duration::ZERO);
            space.write("a", 0, Bytes::from("local")).await.unwrap();
            for _ in 0..2 {
                assert_eq!(
                    space.read("a", 0).await.unwrap(),
                    Some(Bytes::from("local"))
                );
            }
            assert_eq!(backing.reads.get(), 2);
        });
    }

    #[test]
    fn clones_share_cached_values_but_new_wrappers_do_not() {
        block_on(async {
            let mut backing = CountingSpace::default();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 1024);
            space.write("a", 7, Bytes::from("local")).await.unwrap();
            assert_eq!(
                space.clone().read("a", 7).await.unwrap(),
                Some(Bytes::from("local"))
            );
            assert_eq!(
                backing.reads.get(),
                0,
                "a confirmed write avoids its first backing read"
            );

            backing.write("a", 6, Bytes::from("remote")).await.unwrap();
            assert_eq!(
                space.read("a", 6).await.unwrap(),
                Some(Bytes::from("remote"))
            );
            assert_eq!(
                space.clone().read("a", 6).await.unwrap(),
                Some(Bytes::from("remote"))
            );
            assert_eq!(
                backing.reads.get(),
                1,
                "a positive backing read populates the shared cache"
            );
            assert_eq!(
                space.read("a", 7).await.unwrap(),
                Some(Bytes::from("local"))
            );

            let independent = CachingWriteOnceSpace::new(backing.clone(), 16, 1024);
            assert_eq!(
                independent.read("a", 7).await.unwrap(),
                Some(Bytes::from("local"))
            );
            assert_eq!(
                backing.reads.get(),
                2,
                "separately constructed wrappers have separate caches"
            );

            assert_eq!(space.tail("a").await.unwrap(), 0);
            assert_eq!(backing.tails.get(), 1, "tail discovery is delegated");
        });
    }

    #[test]
    fn empty_reads_and_failed_writes_do_not_populate_the_cache() {
        block_on(async {
            let mut backing = CountingSpace::default();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 1024);
            assert_eq!(space.read("a", 0).await.unwrap(), None);
            assert_eq!(space.read("a", 0).await.unwrap(), None);
            backing.write("a", 0, Bytes::from("winner")).await.unwrap();
            assert!(matches!(
                space.write("a", 0, Bytes::from("loser")).await,
                Err(WriteOnceError::AddressAlreadyExists(0))
            ));
            assert_eq!(
                space.read("a", 0).await.unwrap(),
                Some(Bytes::from("winner"))
            );
            assert_eq!(
                backing.reads.get(),
                3,
                "misses and rejected writes cannot hide a later value"
            );
            assert!(matches!(
                space.write("a", 0, Bytes::from("loser")).await,
                Err(WriteOnceError::AddressAlreadyExists(0))
            ));
            assert_eq!(
                space.read("a", 0).await.unwrap(),
                Some(Bytes::from("winner"))
            );
            assert_eq!(backing.reads.get(), 3);

            for commit in [false, true] {
                let address = if commit { 9 } else { 8 };
                backing.fail_next_write.set(Some(commit));
                assert!(matches!(
                    space.write("a", address, Bytes::from("uncertain")).await,
                    Err(WriteOnceError::Timeout(_))
                ));
                let reads = backing.reads.get();
                assert_eq!(
                    space.read("a", address).await.unwrap(),
                    commit.then(|| Bytes::from("uncertain"))
                );
                assert_eq!(
                    backing.reads.get(),
                    reads + 1,
                    "a failed write must be resolved by a backing read"
                );
            }
        });
    }

    #[test]
    fn hits_keep_recent_values_for_entry_and_byte_eviction() {
        block_on(async {
            for (entries, bytes) in [(2, 1024), (16, 4)] {
                let backing = CountingSpace::default();
                let mut space = CachingWriteOnceSpace::new(backing.clone(), entries, bytes);
                space.write("a", 0, Bytes::from("aa")).await.unwrap();
                space.write("a", 1, Bytes::from("bb")).await.unwrap();
                assert_eq!(space.read("a", 0).await.unwrap(), Some(Bytes::from("aa")));
                space.write("a", 2, Bytes::from("cc")).await.unwrap();
                assert_eq!(space.read("a", 0).await.unwrap(), Some(Bytes::from("aa")));
                assert_eq!(space.read("a", 2).await.unwrap(), Some(Bytes::from("cc")));
                assert_eq!(
                    backing.reads.get(),
                    0,
                    "recently used values should remain cached"
                );
                assert_eq!(space.read("a", 1).await.unwrap(), Some(Bytes::from("bb")));
                assert_eq!(
                    backing.reads.get(),
                    1,
                    "the least recently used value should be evicted"
                );
                let cache = space.cache.borrow();
                assert!(cache.values.len() <= entries);
                assert!(cache.value_bytes <= bytes);
            }
        });
    }

    /// Cached addresses from least to most recently used, after checking that
    /// `value_bytes` is the sum of the cached values' lengths.
    fn cached_addresses(space: &CachingWriteOnceSpace<CountingSpace>) -> Vec<u64> {
        let cache = space.cache.borrow();
        let bytes: usize = cache
            .values
            .iter()
            .map(|(_, entry)| entry.value.len())
            .sum();
        assert_eq!(cache.value_bytes, bytes);
        cache
            .values
            .iter()
            .rev()
            .map(|((_, address), _)| *address)
            .collect()
    }

    #[test]
    fn byte_limit_evicts_as_many_lru_values_as_needed() {
        block_on(async {
            let backing = CountingSpace::default();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 4);
            for address in 0..4 {
                space.write("a", address, Bytes::from("x")).await.unwrap();
            }
            space.read("a", 0).await.unwrap();
            assert_eq!(cached_addresses(&space), [1, 2, 3, 0]);
            space.write("a", 4, Bytes::from("yyy")).await.unwrap();
            assert_eq!(cached_addresses(&space), [0, 4]);
            space.write("a", 5, Bytes::from("zzzz")).await.unwrap();
            assert_eq!(
                cached_addresses(&space),
                [5],
                "a value of exactly the byte limit evicts everything else"
            );
            assert_eq!(backing.reads.get(), 0);
        });
    }

    #[test]
    fn byte_accounting_tracks_byte_and_entry_evictions() {
        block_on(async {
            let mut space = CachingWriteOnceSpace::new(CountingSpace::default(), 3, 8);
            for (address, value) in [(0, "aaa"), (1, "bbb"), (2, "cc")] {
                space.write("a", address, Bytes::from(value)).await.unwrap();
            }
            assert_eq!(cached_addresses(&space), [0, 1, 2]);
            space.write("a", 3, Bytes::from("d")).await.unwrap();
            assert_eq!(cached_addresses(&space), [1, 2, 3], "byte limit evicts 0");
            space.write("a", 4, Bytes::from("ee")).await.unwrap();
            assert_eq!(cached_addresses(&space), [2, 3, 4], "entry limit evicts 1");
            assert_eq!(space.cache.borrow().value_bytes, 5);
        });
    }

    #[test]
    fn per_entry_limit_bypasses_large_values_without_evicting_small_ones() {
        block_on(async {
            let backing = CountingSpace::default();
            let limits = WriteOnceCacheLimits {
                max_entries: 16,
                max_value_bytes: 32,
                max_entry_value_bytes: 4,
            };
            let mut space = CachingWriteOnceSpace::new_with_entry_limit(backing.clone(), limits);
            space.write("a", 0, Bytes::from("aa")).await.unwrap();
            space.write("a", 1, Bytes::from("bb")).await.unwrap();
            space.write("a", 2, Bytes::from("large")).await.unwrap();
            assert_eq!(
                space.read("a", 2).await.unwrap(),
                Some(Bytes::from("large"))
            );
            assert_eq!(
                space.read("a", 2).await.unwrap(),
                Some(Bytes::from("large"))
            );
            assert_eq!(space.read("a", 0).await.unwrap(), Some(Bytes::from("aa")));
            assert_eq!(space.read("a", 1).await.unwrap(), Some(Bytes::from("bb")));
            assert_eq!(backing.reads.get(), 2);
            space.write("a", 3, Bytes::from("four")).await.unwrap();
            assert_eq!(space.read("a", 3).await.unwrap(), Some(Bytes::from("four")));
            assert_eq!(
                backing.reads.get(),
                2,
                "values exactly at the entry limit should be cached"
            );

            let mut disabled = CachingWriteOnceSpace::new_with_entry_limit(
                backing.clone(),
                WriteOnceCacheLimits {
                    max_entry_value_bytes: 0,
                    ..limits
                },
            );
            disabled.write("b", 0, Bytes::new()).await.unwrap();
            assert_eq!(disabled.read("b", 0).await.unwrap(), Some(Bytes::new()));
            assert_eq!(
                backing.reads.get(),
                3,
                "a zero entry limit disables even empty-value caching"
            );
        });
    }

    #[test]
    fn default_entry_limit_is_independent_of_the_total_byte_budget() {
        block_on(async {
            let backing = CountingSpace::default();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 1024 * 1024);
            let small = Bytes::from(vec![0; DEFAULT_MAX_ENTRY_VALUE_BYTES]);
            let large = Bytes::from(vec![1; DEFAULT_MAX_ENTRY_VALUE_BYTES + 1]);
            space.write("a", 0, small.clone()).await.unwrap();
            space.write("a", 1, large.clone()).await.unwrap();
            assert_eq!(space.read("a", 0).await.unwrap(), Some(small));
            assert_eq!(backing.reads.get(), 0);
            assert_eq!(space.read("a", 1).await.unwrap(), Some(large));
            assert_eq!(backing.reads.get(), 1);
        });
    }

    #[test]
    fn capacity_limits_evict_or_bypass_without_changing_values() {
        block_on(async {
            for (entries, bytes) in [(1, 1024), (16, 3), (0, 1024), (16, 0)] {
                let backing = CountingSpace::default();
                let mut space = CachingWriteOnceSpace::new(backing.clone(), entries, bytes);
                space.write("a", 0, Bytes::from("aa")).await.unwrap();
                space.write("a", 1, Bytes::from("bb")).await.unwrap();
                assert_eq!(space.read("a", 0).await.unwrap(), Some(Bytes::from("aa")));
                assert_eq!(
                    backing.reads.get(),
                    1,
                    "the oldest entry is evicted or caching is disabled"
                );
            }
            let backing = CountingSpace::default();
            let mut space = CachingWriteOnceSpace::new(backing.clone(), 16, 3);
            space.write("a", 0, Bytes::from("aa")).await.unwrap();
            space.write("a", 1, Bytes::from("oversized")).await.unwrap();
            assert_eq!(
                space.read("a", 1).await.unwrap(),
                Some(Bytes::from("oversized"))
            );
            assert_eq!(
                space.read("a", 1).await.unwrap(),
                Some(Bytes::from("oversized"))
            );
            assert_eq!(space.read("a", 0).await.unwrap(), Some(Bytes::from("aa")));
            assert_eq!(
                backing.reads.get(),
                2,
                "oversized values bypass without evicting cached values"
            );
        });
    }
}
