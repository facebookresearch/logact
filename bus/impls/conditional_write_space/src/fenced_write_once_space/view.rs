/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;

use super::map_error;

fn map_cache_error(error: WriteCacheError) -> WriteOnceError {
    match error {
        WriteCacheError::Timeout(error) => WriteOnceError::Timeout(error),
        WriteCacheError::Unavailable(error) => WriteOnceError::BackendUnavailable(error),
        error => WriteOnceError::InternalError(error.into()),
    }
}

/// Maps errors from the fenced write of the caller's value. A conflict becomes
/// `AmbiguousWrite`: the backend client may have retried internally, and an
/// earlier attempt may have committed.
fn map_write_error(error: ConditionalWriteError, address: u64) -> WriteOnceError {
    match error {
        ConditionalWriteError::TransactionConflict(_) => WriteOnceError::AmbiguousWrite(address),
        error => map_error(error),
    }
}

pub(super) struct CacheInstance<W> {
    pub(super) write_cache: W,
    pub(super) id: WriteCacheId,
}

impl<W: WriteCache> CacheInstance<W> {
    pub(super) async fn delete(&self) {
        if let Err(error) = self.write_cache.delete(&self.id).await {
            tracing::warn!(cache_id = %self.id.0, ?error, "write cache instance delete failed");
        }
    }
}

pub(super) enum ViewType<C, W> {
    View(View<C, W>),
    OwnedView(OwnedView<C, W>),
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache> ViewType<C, W> {
    pub(super) fn as_view(&self) -> View<C, W> {
        match self {
            Self::View(view) => view.clone(),
            Self::OwnedView(view) => view.as_view(),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::View(view) => view.version(),
            Self::OwnedView(view) => view.version(),
        }
    }
}

pub(super) enum ViewOutcome<T> {
    Success(T),
    Fenced,
}

pub(super) struct OwnedView<C, W> {
    view: View<C, W>,
}

impl<C, W> Clone for OwnedView<C, W> {
    fn clone(&self) -> Self {
        Self {
            view: self.view.clone(),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache> OwnedView<C, W> {
    /// Constructed after successfully installing the writer's fence.
    pub(super) fn new(view: View<C, W>) -> Self {
        Self { view }
    }

    pub(super) fn as_view(&self) -> View<C, W> {
        self.view.clone()
    }

    pub(super) fn version(&self) -> &FenceVersion {
        self.view.version()
    }

    pub(super) async fn write(
        &self,
        address: u64,
        value: Bytes,
    ) -> WriteOnceResult<ViewOutcome<()>> {
        let view = &self.view;
        let outcome = view
            .backing_cws
            .as_ref()
            .clone()
            .write_fenced(&view.space_id, address, None, value, view.version())
            .await
            .map_err(|error| map_write_error(error, address))?;
        match outcome {
            FencedWriteOutcome::Written(_) => Ok(ViewOutcome::Success(())),
            FencedWriteOutcome::FenceMismatch => Ok(ViewOutcome::Fenced),
            FencedWriteOutcome::AddressConflict => {
                Err(WriteOnceError::AddressAlreadyExists(address))
            }
        }
    }
}

/// A view identified by an observed or locally installed fence version.
pub struct View<C, W> {
    space_id: Rc<str>,
    backing_cws: Rc<C>,
    fence_version: FenceVersion,
    cache_instance: Option<Rc<CacheInstance<W>>>,
}

impl<C, W> Clone for View<C, W> {
    fn clone(&self) -> Self {
        Self {
            backing_cws: self.backing_cws.clone(),
            space_id: self.space_id.clone(),
            fence_version: self.fence_version.clone(),
            cache_instance: self.cache_instance.clone(),
        }
    }
}

impl<C: FencedConditionalWriteSpace, W: WriteCache> View<C, W> {
    pub(super) fn new(
        backing_cws: Rc<C>,
        space_id: Rc<str>,
        fence_version: FenceVersion,
        cache_instance: Option<Rc<CacheInstance<W>>>,
    ) -> Self {
        Self {
            backing_cws,
            space_id,
            fence_version,
            cache_instance,
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        &self.fence_version
    }

    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<ViewOutcome<Option<Bytes>>> {
        self.query(async |backing_cws| {
            backing_cws
                .read(&self.space_id, address)
                .await
                .map(|stored| stored.map(|entry| entry.value))
                .map_err(map_error)
        })
        .await
    }

    pub(super) async fn tail(&self, window_size: u64) -> WriteOnceResult<ViewOutcome<u64>> {
        self.query(async |backing_cws| {
            backing_cws
                .tail(&self.space_id, window_size)
                .await
                .map_err(map_error)
        })
        .await
    }

    async fn flush(&self) -> WriteOnceResult<()> {
        if let Some(cache) = &self.cache_instance {
            cache
                .write_cache
                .flush(&cache.id, false)
                .await
                .map_err(map_cache_error)?;
        }
        Ok(())
    }

    /// Closes the cache to new entries and persists every accepted write.
    /// Returns false if another writer already replaced the fence.
    pub async fn seal_view(&self) -> WriteOnceResult<bool> {
        let Some(cache) = &self.cache_instance else {
            return Ok(true);
        };
        match cache.write_cache.flush(&cache.id, true).await {
            Ok(()) => Ok(true),
            // Takeover deletes a cache only after replacing its fence.
            // A fenced flush also means the backing fence has moved on.
            Err(WriteCacheError::AlreadyFenced(_) | WriteCacheError::NotFound) => Ok(false),
            Err(error) => Err(map_cache_error(error)),
        }
    }

    /// Returns the cleanup to run after a successor replaces this view's fence.
    pub(super) fn reclaim(self) -> Option<impl Future<Output = ()> + 'static>
    where
        W: 'static,
    {
        let cache = self.cache_instance?;
        Some(async move { cache.delete().await })
    }

    async fn query<T>(
        &self,
        operation: impl AsyncFnOnce(&C) -> WriteOnceResult<T>,
    ) -> WriteOnceResult<ViewOutcome<T>> {
        let result = match self.flush().await {
            Ok(()) => operation(&self.backing_cws).await,
            Err(error) => Err(error),
        };

        // Takeover may delete this view's cache during a flush. Check the
        // fence even on an error so a stale view can retry.
        let current = self
            .backing_cws
            .read_fence(&self.space_id)
            .await
            .map_err(map_error)?;
        if current.is_some_and(|fence| &fence.version == self.version()) {
            result.map(ViewOutcome::Success)
        } else {
            Ok(ViewOutcome::Fenced)
        }
    }
}
