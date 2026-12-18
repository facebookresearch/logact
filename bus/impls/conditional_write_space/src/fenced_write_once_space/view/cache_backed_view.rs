/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::Duration;

use agentbus_api::ConditionalWriteResult;
use agentbus_api::Environment;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedSpaceId;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::Tail;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheResult;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;
use futures::FutureExt as _;
use futures::channel::oneshot;

use super::super::map_error;
use super::CacheInstance;
use super::QueryOutcome;
use super::WriteOutcome;
use super::backing_only_view::BackingOnlyViewReader;
use super::backing_only_view::BackingOnlyViewWriter;

pub(in super::super) struct CacheBackedViewReader<C, W> {
    pub(super) backing: BackingOnlyViewReader<C>,
    pub(super) cache: Rc<CacheInstance<W>>,
    /// Every address below this was in backing storage when this view's
    /// writer took over, so its cache cannot hold them. Zero without a writer.
    pub(super) persisted_tail: u64,
}

impl<C, W> Clone for CacheBackedViewReader<C, W> {
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.clone(),
            cache: self.cache.clone(),
            persisted_tail: self.persisted_tail,
        }
    }
}

impl<C: FencedConditionalWriteSpace, W: WriteCache> CacheBackedViewReader<C, W> {
    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<QueryOutcome<Option<Bytes>>> {
        if address < self.persisted_tail {
            return self.backing.read(address).await;
        }
        let flush = self.flush().await;
        let result = self.backing.read(address).await?;
        // A flush can fail on a different address. A backing hit is still
        // usable, but a miss could mean the value is still in cache.
        if matches!(result, QueryOutcome::Success(None)) {
            flush?;
        }
        Ok(result)
    }

    pub(super) async fn tail(&self) -> WriteOnceResult<QueryOutcome<Tail>> {
        match self.flush().await {
            Ok(()) => self.backing.tail().await,
            Err(error) => self.backing.finish_query(Err(error)).await,
        }
    }

    // A takeover can delete the cache during a flush. The caller checks the
    // fence on flush errors too, so the query can retry on the successor.
    async fn flush(&self) -> WriteOnceResult<()> {
        self.cache
            .write_cache
            .flush(&self.cache.id, false)
            .await
            .map_err(map_cache_error)
    }

    pub(super) async fn seal(&self) -> WriteOnceResult<bool> {
        let cache = &self.cache;
        match cache.write_cache.flush(&cache.id, true).await {
            Ok(()) => Ok(true),
            // Takeover deletes a cache only after replacing its fence.
            // A fenced flush also means the backing fence has moved on.
            Err(WriteCacheError::AlreadyFenced(_) | WriteCacheError::NotFound) => Ok(false),
            Err(error) => Err(map_cache_error(error)),
        }
    }

    pub(super) fn reclaim(self) -> Option<impl Future<Output = ()> + 'static>
    where
        W: 'static,
    {
        let cache = self.cache;
        Some(async move { cache.delete().await })
    }
}

pub(in super::super) struct CacheBackedViewWriter<C, W, E> {
    pub(super) reader: CacheBackedViewReader<C, W>,
    environment: Rc<E>,
    window_state: Rc<RefCell<WriteWindowState>>,
}

impl<C, W, E> Clone for CacheBackedViewWriter<C, W, E> {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader.clone(),
            environment: self.environment.clone(),
            window_state: self.window_state.clone(),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache, E: Environment>
    CacheBackedViewWriter<C, W, E>
{
    pub(super) async fn new(
        mut reader: CacheBackedViewReader<C, W>,
        environment: Rc<E>,
    ) -> WriteOnceResult<Self> {
        let backing = &reader.backing;
        let tail = backing
            .backing_cws
            .tail(&backing.space_id)
            .await
            .map_err(map_error)?;
        reader.persisted_tail = tail.contiguous_tail;
        let window_state = Rc::new(RefCell::new(WriteWindowState {
            window_size: reader.backing.backing_cws.window_size(),
            window_start: tail.contiguous_tail,
            slots: tail
                .written_after_tail
                .into_iter()
                .map(|address| (address, SlotState::Stored))
                .collect(),
        }));
        Ok(Self {
            reader,
            environment,
            window_state,
        })
    }

    fn admit(&self, address: u64, value: Bytes) -> WriteAdmission {
        let mut window = self.window_state.borrow_mut();
        if address < window.window_start {
            return WriteAdmission::AlreadyStored;
        }
        match window.slots.get(&address) {
            Some(SlotState::Stored) => return WriteAdmission::AlreadyStored,
            Some(SlotState::Pending) => return WriteAdmission::Pending,
            None => {}
        }

        // The writer guarantees that every address at least one window back is written.
        let window_start = address.saturating_sub(window.window_size.get() - 1);
        if window_start > window.window_start {
            window.window_start = window_start;
            window.slots = window.slots.split_off(&window_start);
        }
        window.slots.insert(address, SlotState::Pending);
        WriteAdmission::WriteBoth(value)
    }

    /// For each slot in the write window, the first request chooses the value
    /// for the life of the view. Either store can confirm those bytes.
    pub(super) async fn write(&self, address: u64, value: Bytes) -> WriteOutcome
    where
        C: 'static,
        W: Clone + 'static,
        E: 'static,
    {
        match self.admit(address, value) {
            WriteAdmission::AlreadyStored => {
                WriteOutcome::Complete(Err(WriteOnceError::AddressAlreadyExists(address)))
            }
            WriteAdmission::Pending => {
                // TODO: A second write to a pending address invalidates the view,
                // so the next write takes over. D137611903 or D137662528 will relax this.
                WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(address)))
            }
            WriteAdmission::WriteBoth(value) => self.write_both(address, value).await,
        }
    }

    async fn write_to_cache(
        reader: &CacheBackedViewReader<C, W>,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()>
    where
        W: Clone,
    {
        let target = FencedSpaceId {
            space_id: reader.backing.space_id.to_string(),
            fence_version: reader.backing.version().clone(),
        };
        reader
            .cache
            .write_cache
            .clone()
            .write(&reader.cache.id, &target, address, value)
            .await
    }

    async fn flush_in_background(
        cache: Rc<CacheInstance<W>>,
        space_id: Rc<str>,
        window_start: u64,
    ) {
        match cache.write_cache.flush(&cache.id, false).await {
            Ok(()) => tracing::debug!(%space_id, window_start, "background cache flush complete"),
            Err(WriteCacheError::AlreadyFenced(_) | WriteCacheError::NotFound) => {}
            Err(error) => {
                tracing::info!(%space_id, window_start, ?error, "background cache flush failed");
            }
        }
    }

    async fn write_both(&self, address: u64, value: Bytes) -> WriteOutcome
    where
        C: 'static,
        W: Clone + 'static,
        E: 'static,
    {
        let reader = self.reader.clone();
        let environment = self.environment.clone();
        let window_state = self.window_state.clone();
        let (reply, received) = oneshot::channel();
        let mut responses = WriteResponses::new(
            reader.backing.space_id.clone(),
            address,
            window_state.clone(),
            reply,
        );

        self.environment.spawn_local(async move {
            let cache_rpc = Self::write_to_cache(&reader, address, value.clone())
                .inspect(|_| {
                    // A cache write can land even if its RPC returns an error.
                    let window_start = window_state.borrow().window_start;
                    let flush = Self::flush_in_background(
                        reader.cache.clone(),
                        reader.backing.space_id.clone(),
                        window_start,
                    );
                    let delay = environment.sleep(Duration::from_secs(1));
                    environment.spawn_local(async move {
                        delay.await;
                        flush.await;
                    });
                })
                .fuse();
            let backing_rpc =
                BackingOnlyViewWriter::write_to_backing(&reader.backing, address, value).fuse();
            futures::pin_mut!(cache_rpc, backing_rpc);

            futures::select_biased! {
                result = cache_rpc => {
                    responses.on_cache_result(result);
                    responses.on_backing_result(backing_rpc.await);
                },
                result = backing_rpc => {
                    responses.on_backing_result(result);
                    responses.on_cache_result(cache_rpc.await);
                },
            }
        });

        received.await.unwrap_or_else(|_| {
            WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(address)))
        })
    }
}

/// The cache-backed view starts its window at the contiguous tail and marks
/// each written address after it as `Stored`. The first write to each open
/// slot goes to both stores, including holes left by the previous view.
///
/// The brackets mark the active write window (`w = 4`).
///
/// ```text
/// address       4  5   6  7  8  9   10 11 12 13   14 15
/// at takeover   x  x [ -  x  -  x ]  -  -  -  -    -  -
/// later         x  x   x  x  C  x [ C  P  -  x ]  -  -
/// ```
///
/// - `x` is persisted in backing storage.
/// - `C` is acknowledged by the cache and not yet present in backing storage.
/// - `P` is pending.
/// - `-` is open.
///
/// A new fence is installed before the view reads the tail, so the previous
/// view can no longer write to backing storage.
///
/// Without a cache, the backing CWS enforces write-once semantics. With a
/// cache, the view reserves one value per open slot.
///
/// The [window assumption](agentbus_api::WriteOnceSpace#window-assumption)
/// guarantees that every slot below the active window is occupied, including
/// writes acknowledged by the cache.
struct WriteWindowState {
    window_size: NonZeroU64,
    // Inclusive lower bound of the active write window.
    window_start: u64,
    // State of occupied and pending slots in the active write window.
    // At most window_size entries. A missing entry means the slot is open.
    slots: BTreeMap<u64, SlotState>,
}

/// State of a write in a window slot. The first request reserves a slot
/// by marking it Pending in this view.
enum SlotState {
    Pending,
    Stored,
}

enum WriteAdmission {
    AlreadyStored,
    Pending,
    WriteBoth(Bytes),
}

impl WriteWindowState {
    fn mark_stored(&mut self, address: u64) {
        // The window may have moved past this slot while the write was in flight.
        if let Some(slot) = self.slots.get_mut(&address) {
            *slot = SlotState::Stored;
        }
    }
}

struct WriteResponses {
    cache: Option<WriteCacheResult<()>>,
    backing: Option<ConditionalWriteResult<FencedWriteOutcome>>,
    reply: Option<oneshot::Sender<WriteOutcome>>,
    window_state: Rc<RefCell<WriteWindowState>>,
    space_id: Rc<str>,
    address: u64,
}

impl WriteResponses {
    fn new(
        space_id: Rc<str>,
        address: u64,
        window_state: Rc<RefCell<WriteWindowState>>,
        reply: oneshot::Sender<WriteOutcome>,
    ) -> Self {
        Self {
            cache: None,
            backing: None,
            reply: Some(reply),
            window_state,
            space_id,
            address,
        }
    }

    fn on_cache_result(&mut self, result: WriteCacheResult<()>) {
        if let Err(error) = &result {
            tracing::debug!(
                space_id = %self.space_id,
                address = self.address,
                ?error,
                "cache write failed"
            );
        }
        self.cache = Some(result);
        self.respond();
    }

    fn on_backing_result(&mut self, result: ConditionalWriteResult<FencedWriteOutcome>) {
        if let Err(error) = &result {
            tracing::debug!(
                space_id = %self.space_id,
                address = self.address,
                ?error,
                "backing write failed"
            );
        }
        self.backing = Some(result);
        self.respond();
    }

    // Per-address soft state and the window assumption enforce write-once semantics.
    fn respond(&mut self) {
        let Some(reply) = self.reply.take() else {
            return;
        };
        // This slot was empty at takeover, and every attempt under this
        // fence uses the same reserved bytes.
        let outcome = match (&self.cache, &self.backing) {
            (
                Some(Err(WriteCacheError::Sealed | WriteCacheError::NotFound)),
                Some(Ok(FencedWriteOutcome::Written(_) | FencedWriteOutcome::AddressConflict)),
            ) => {
                // The view allows only one value at this address. The cache
                // may have flushed it before the direct backing write, so a
                // same-fence AddressConflict confirms the value is stored.
                //
                // A takeover has sealed or reclaimed this cache. Drop the
                // view so the next write goes through takeover.
                self.window_state.borrow_mut().mark_stored(self.address);
                WriteOutcome::Invalidate(Ok(()))
            }
            (Some(Ok(())), _)
            | (_, Some(Ok(FencedWriteOutcome::Written(_) | FencedWriteOutcome::AddressConflict))) =>
            {
                // The AddressConflict reasoning above applies here too.
                self.window_state.borrow_mut().mark_stored(self.address);
                WriteOutcome::Complete(Ok(()))
            }
            (_, Some(Ok(FencedWriteOutcome::FenceMismatch))) => {
                // The cache may have accepted the write before the fence changed.
                WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(self.address)))
            }
            (Some(Err(_)), Some(Err(_))) => {
                // TODO: Include both store errors in the ambiguous write result.
                WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(self.address)))
            }
            _ => {
                // The other store has yet to reply.
                self.reply = Some(reply);
                return;
            }
        };
        let _ = reply.send(outcome);
    }
}

fn map_cache_error(error: WriteCacheError) -> WriteOnceError {
    match error {
        WriteCacheError::Timeout(error) => WriteOnceError::Timeout(error),
        WriteCacheError::Unavailable(error) => WriteOnceError::BackendUnavailable(error),
        error => WriteOnceError::InternalError(error.into()),
    }
}
