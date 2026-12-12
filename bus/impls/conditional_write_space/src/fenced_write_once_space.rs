/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::WriteCache;
use agentbus_api::WriteFence;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use anyhow::anyhow;
use bytes::Bytes;
use futures_intrusive::sync::LocalMutex;
use lru::LruCache;
use prost::Message as _;

mod view;
mod view_factory;

use self::view::OwnedView;
use self::view::View;
use self::view::ViewOutcome;
use self::view::ViewType;
pub use self::view_factory::ViewFactory;

const MAX_CACHED_SPACES: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// How many times an operation can attempt to acquire and use a view.
pub const MAX_ATTEMPTS: usize = 3;

/// Each space's mutex serializes view installation and invalidation.
type ViewSlot<C, W> = Rc<LocalMutex<Option<ViewType<C, W>>>>;
type Views<C, W> = LruCache<String, ViewSlot<C, W>>;

/// A write-once space with one view per bus, identified by its fence version.
///
/// Writers seal and drain any cache named by the old fence before installing
/// their fence. Read and tail reuse an installed view, observe the
/// current fence, or install the first fence. They validate it after querying.
/// Operations retry up to [`MAX_ATTEMPTS`] times on a fence change.
///
/// A write returns success after backing storage confirms the insert.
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
    views: Rc<RefCell<Views<C, W>>>,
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

impl<C, W, E> FencedWriteOnceSpace<C, W, E> {
    pub fn new(backing_cws: C, view_factory: ViewFactory<W>, environment: Rc<E>) -> Self {
        Self {
            backing_cws: Rc::new(backing_cws),
            view_factory: Rc::new(view_factory),
            environment,
            views: Rc::new(RefCell::new(LruCache::new(MAX_CACHED_SPACES))),
        }
    }

    fn view_slot(&self, space_id: &str) -> Option<ViewSlot<C, W>> {
        self.views.borrow_mut().get(space_id).cloned()
    }

    fn get_or_insert_view_slot(&self, space_id: &str) -> ViewSlot<C, W> {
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
        ConditionalWriteError::ZeroWindowSize => WriteOnceError::ZeroWindowSize,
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
    /// Returns `None` if another writer won the race to install a fence.
    async fn acquire_owned_view(&self, space_id: &str) -> WriteOnceResult<Option<OwnedView<C, W>>> {
        let view_slot = self.get_or_insert_view_slot(space_id);
        let mut installed = view_slot.lock().await;
        if let Some(ViewType::OwnedView(view)) = installed.as_ref() {
            return Ok(Some(view.clone()));
        }
        let observed = self
            .backing_cws
            .read_fence(space_id)
            .await
            .map_err(map_error)?;
        let view = self.take_over(space_id, observed).await?;
        *installed = view.clone().map(ViewType::OwnedView);
        Ok(view)
    }

    async fn take_over(
        &self,
        space_id: &str,
        observed: Option<WriteFence>,
    ) -> WriteOnceResult<Option<OwnedView<C, W>>> {
        let space = Rc::<str>::from(space_id);
        let predecessor = observed
            .as_ref()
            .map(|fence| {
                self.view_factory
                    .create_view(self.backing_cws.clone(), space.clone(), fence)
            })
            .transpose()?;
        if let Some(predecessor) = &predecessor
            && !predecessor.seal_view().await?
        {
            return Ok(None);
        }
        self.view_factory
            .create_owned_view(
                self.backing_cws.as_ref(),
                space,
                self.environment.as_ref(),
                async move |view_config| {
                    let mut backing_cws = self.backing_cws.as_ref().clone();
                    let Some(fence) = backing_cws
                        .write_fence(
                            space_id,
                            observed.map(|entry| entry.version),
                            Bytes::from(view_config.encode_to_vec()),
                        )
                        .await
                        .map_err(map_error)?
                    else {
                        return Ok(None);
                    };
                    if let Some(reclaim) = predecessor.and_then(View::reclaim) {
                        self.environment.spawn_local(reclaim);
                    }
                    Ok(Some(fence.version))
                },
            )
            .await
    }

    async fn get_view(&self, space_id: &str) -> WriteOnceResult<Option<View<C, W>>> {
        let view_slot = self.get_or_insert_view_slot(space_id);
        let mut installed = view_slot.lock().await;
        if let Some(view) = installed.as_ref() {
            return Ok(Some(view.as_view()));
        }

        let observed = self
            .backing_cws
            .read_fence(space_id)
            .await
            .map_err(map_error)?;
        let view = if let Some(fence) = observed {
            ViewType::View(self.view_factory.create_view(
                self.backing_cws.clone(),
                Rc::from(space_id),
                &fence,
            )?)
        } else {
            // This bus has no fence. Acquire an owned view to install one.
            let Some(view) = self.take_over(space_id, None).await? else {
                return Ok(None);
            };
            ViewType::OwnedView(view)
        };
        let reader = view.as_view();
        *installed = Some(view);
        Ok(Some(reader))
    }

    async fn invalidate(&self, space_id: &str, stale: &FenceVersion) {
        let Some(view_slot) = self.view_slot(space_id) else {
            return;
        };
        let mut installed = view_slot.lock().await;
        if installed
            .as_ref()
            .is_some_and(|view| view.version() == stale)
        {
            *installed = None;
        }
    }

    async fn with_view<T>(
        &self,
        space_id: &str,
        operation: impl AsyncFn(&View<C, W>) -> WriteOnceResult<ViewOutcome<T>>,
    ) -> WriteOnceResult<T> {
        for _ in 0..MAX_ATTEMPTS {
            let Some(view) = self.get_view(space_id).await? else {
                continue;
            };
            match operation(&view).await? {
                ViewOutcome::Success(value) => return Ok(value),
                ViewOutcome::Fenced => self.invalidate(space_id, view.version()).await,
            }
        }
        Err(WriteOnceError::BackendUnavailable(anyhow!(
            "fence of space {space_id} changed on all {MAX_ATTEMPTS} query attempts"
        )))
    }
}

impl<C, W, E> WriteOnceSpace for FencedWriteOnceSpace<C, W, E>
where
    C: FencedConditionalWriteSpace + Clone,
    W: WriteCache + 'static,
    E: Environment,
{
    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        for _ in 0..MAX_ATTEMPTS {
            let Some(view) = self.acquire_owned_view(space_id).await? else {
                continue;
            };
            match view.write(address, value.clone()).await? {
                ViewOutcome::Success(()) => return Ok(()),
                ViewOutcome::Fenced => self.invalidate(space_id, view.version()).await,
            }
        }
        Err(WriteOnceError::BackendUnavailable(anyhow!(
            "could not hold the fence of space {space_id} on any of {MAX_ATTEMPTS} attempts"
        )))
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        self.with_view(space_id, async |view| view.read(address).await)
            .await
    }

    async fn tail(&self, space_id: &str, window_size: u64) -> WriteOnceResult<u64> {
        if window_size == 0 {
            return Err(WriteOnceError::ZeroWindowSize);
        }
        self.with_view(space_id, async |view| view.tail(window_size).await)
            .await
    }
}
