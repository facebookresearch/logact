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

use agentbus_api::ConditionalWriteError;
use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::Tail;
use agentbus_api::WriteCache;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use agentbus_write_cache::InMemoryWriteCache;
use anyhow::anyhow;
use anyhow::bail;
use bytes::Bytes;
use futures_intrusive::sync::LocalMutex;
use lru::LruCache;
use prost::Message as _;

mod view;
mod view_factory;

use self::view::QueryOutcome;
use self::view::View;
use self::view::ViewObject;
use self::view::ViewReader;
use self::view::ViewWriter;
use self::view::WriteOutcome;
pub use self::view_factory::ViewFactory;

const MAX_CACHED_SPACES: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// How many times an operation can attempt to acquire and use a view.
pub const MAX_ATTEMPTS: usize = 3;

/// Each space's mutex serializes view installation and invalidation.
type ViewSlot<C, W, E> = Rc<LocalMutex<Option<ViewObject<C, W, E>>>>;
type Views<C, W, E> = LruCache<String, ViewSlot<C, W, E>>;

/// A write-once space with one view per bus, identified by its fence version.
///
/// Writers seal and drain any cache named by the old fence before installing
/// their fence. Read and tail reuse an installed view, observe the
/// current fence, or install the first fence. They validate it after querying.
/// Operations retry up to [`MAX_ATTEMPTS`] times on a fence change.
///
/// Clones share their views. Separately constructed writers can take the fence
/// from each other, so route operations for a space to the same writer. The
/// fence is outside the address range, and values use the same format as
/// [`WriteOnceSpaceAdapter`].
///
/// [`WriteOnceSpaceAdapter`]: crate::WriteOnceSpaceAdapter
pub struct FencedWriteOnceSpace<C, W, E> {
    backing_cws: Rc<C>,
    view_factory: Rc<ViewFactory<W>>,
    environment: Rc<E>,
    views: Rc<RefCell<Views<C, W, E>>>,
}

impl<C: Clone, W, E> Clone for FencedWriteOnceSpace<C, W, E> {
    fn clone(&self) -> Self {
        Self {
            backing_cws: self.backing_cws.clone(),
            view_factory: self.view_factory.clone(),
            environment: self.environment.clone(),
            views: self.views.clone(),
        }
    }
}

impl<C, E> FencedWriteOnceSpace<C, InMemoryWriteCache<C>, E> {
    /// Builds a fenced space whose views use backing storage directly.
    pub fn without_write_cache(backing_cws: C, environment: Rc<E>) -> Self {
        Self::new(
            backing_cws,
            ViewFactory::new(
                |_| bail!("cache-backed fences are unsupported by the default write-once space"),
                |_| None,
            ),
            environment,
        )
    }
}

impl<C, W, E> FencedWriteOnceSpace<C, W, E> {
    pub fn new(backing_cws: C, view_factory: ViewFactory<W>, environment: Rc<E>) -> Self {
        Self {
            backing_cws: Rc::new(backing_cws),
            view_factory: Rc::new(view_factory),
            environment,
            views: Rc::new(RefCell::new(LruCache::new(MAX_CACHED_SPACES))),
        }
    }

    fn view_slot(&self, space_id: &str) -> Option<ViewSlot<C, W, E>> {
        self.views.borrow_mut().get(space_id).cloned()
    }

    fn get_or_insert_view_slot(&self, space_id: &str) -> ViewSlot<C, W, E> {
        self.views
            .borrow_mut()
            .get_or_insert(space_id.to_owned(), || Rc::new(LocalMutex::new(None, true)))
            .clone()
    }
}

/// Maps errors from reads and fence takeovers. A conflict becomes
/// `BackendUnavailable`, which the caller may retry: a read writes nothing,
/// and repeating a takeover is harmless.
fn map_error(error: ConditionalWriteError) -> WriteOnceError {
    match error {
        ConditionalWriteError::DataExpired(address) => WriteOnceError::DataExpired(address),
        ConditionalWriteError::Timeout(error) => WriteOnceError::Timeout(error),
        ConditionalWriteError::TransactionConflict(error)
        | ConditionalWriteError::BackendUnavailable(error) => {
            WriteOnceError::BackendUnavailable(error)
        }
        ConditionalWriteError::InternalError(error) => WriteOnceError::InternalError(error),
    }
}

impl<C, W, E> FencedWriteOnceSpace<C, W, E>
where
    C: FencedConditionalWriteSpace + Clone,
    W: WriteCache + 'static,
    E: Environment,
{
    async fn read_view(&self, space_id: &str) -> WriteOnceResult<Option<View>> {
        self.backing_cws
            .read_fence(space_id)
            .await
            .map_err(map_error)?
            .map(View::from_fence)
            .transpose()
    }

    /// Returns `None` if another writer won the race to install a fence.
    async fn acquire_view_writer(
        &self,
        space_id: &str,
    ) -> WriteOnceResult<Option<ViewWriter<C, W, E>>> {
        let view_slot = self.get_or_insert_view_slot(space_id);
        let mut installed = view_slot.lock().await;
        if let Some(ViewObject::Writer(writer)) = installed.as_ref() {
            return Ok(Some(writer.clone()));
        }
        let observed = self.read_view(space_id).await?;
        let writer = self.take_over(space_id, observed).await?;
        *installed = writer.clone().map(ViewObject::Writer);
        Ok(writer)
    }

    async fn take_over(
        &self,
        space_id: &str,
        observed: Option<View>,
    ) -> WriteOnceResult<Option<ViewWriter<C, W, E>>> {
        let space = Rc::<str>::from(space_id);
        let predecessor_version = observed.as_ref().map(|view| view.version().clone());
        let predecessor = observed
            .map(|view| {
                self.view_factory
                    .create_view_reader(self.backing_cws.clone(), space.clone(), view)
            })
            .transpose()?;
        if let Some(predecessor) = &predecessor
            && !predecessor.seal_view().await?
        {
            return Ok(None);
        }
        self.view_factory
            .create_view_writer(
                self.backing_cws.as_ref(),
                space,
                self.environment.clone(),
                async move |view_config| {
                    let mut backing_cws = self.backing_cws.as_ref().clone();
                    let Some(fence) = backing_cws
                        .write_fence(
                            space_id,
                            predecessor_version,
                            Bytes::from(view_config.encode_to_vec()),
                        )
                        .await
                        .map_err(map_error)?
                    else {
                        return Ok(None);
                    };
                    if let Some(reclaim) = predecessor.and_then(ViewReader::reclaim) {
                        self.environment.spawn_local(reclaim);
                    }
                    Ok(Some(fence.version))
                },
            )
            .await
    }

    async fn get_view_reader(&self, space_id: &str) -> WriteOnceResult<Option<ViewReader<C, W>>> {
        let view_slot = self.get_or_insert_view_slot(space_id);
        let mut installed = view_slot.lock().await;
        if let Some(handle) = installed.as_ref() {
            return Ok(Some(handle.as_reader()));
        }

        let handle = if let Some(view) = self.read_view(space_id).await? {
            ViewObject::Reader(self.view_factory.create_view_reader(
                self.backing_cws.clone(),
                Rc::from(space_id),
                view,
            )?)
        } else {
            // This bus has no fence, so install one and keep its writer.
            let Some(writer) = self.take_over(space_id, None).await? else {
                return Ok(None);
            };
            ViewObject::Writer(writer)
        };
        let reader = handle.as_reader();
        *installed = Some(handle);
        Ok(Some(reader))
    }

    async fn invalidate(&self, space_id: &str, stale: &FenceVersion) {
        let Some(view_slot) = self.view_slot(space_id) else {
            return;
        };
        let mut installed = view_slot.lock().await;
        if installed
            .as_ref()
            .is_some_and(|handle| handle.version() == stale)
        {
            *installed = None;
        }
    }

    async fn with_view_reader<T>(
        &self,
        space_id: &str,
        operation: impl AsyncFn(&ViewReader<C, W>) -> WriteOnceResult<QueryOutcome<T>>,
    ) -> WriteOnceResult<T> {
        for _ in 0..MAX_ATTEMPTS {
            let Some(reader) = self.get_view_reader(space_id).await? else {
                continue;
            };
            match operation(&reader).await? {
                QueryOutcome::Success(value) => return Ok(value),
                QueryOutcome::Fenced => self.invalidate(space_id, reader.version()).await,
            }
        }
        Err(WriteOnceError::BackendUnavailable(anyhow!(
            "fence of space {space_id} changed on all {MAX_ATTEMPTS} query attempts"
        )))
    }
}

impl<C, W, E> WriteOnceSpace for FencedWriteOnceSpace<C, W, E>
where
    C: FencedConditionalWriteSpace + Clone + 'static,
    W: WriteCache + Clone + 'static,
    E: Environment + 'static,
{
    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        for _ in 0..MAX_ATTEMPTS {
            let Some(writer) = self.acquire_view_writer(space_id).await? else {
                continue;
            };
            match writer.write(address, value.clone()).await {
                WriteOutcome::Complete(result) => return result,
                WriteOutcome::InvalidateNotWritten => {
                    self.invalidate(space_id, writer.version()).await;
                }
                WriteOutcome::Invalidate(result) => {
                    self.invalidate(space_id, writer.version()).await;
                    return result;
                }
            }
        }
        Err(WriteOnceError::BackendUnavailable(anyhow!(
            "could not hold the fence of space {space_id} on any of {MAX_ATTEMPTS} attempts"
        )))
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        self.with_view_reader(space_id, async |reader| reader.read(address).await)
            .await
    }

    fn window_size(&self) -> NonZeroU64 {
        self.backing_cws.window_size()
    }

    async fn tail(&self, space_id: &str) -> WriteOnceResult<Tail> {
        self.with_view_reader(space_id, async |reader| reader.tail().await)
            .await
    }
}
