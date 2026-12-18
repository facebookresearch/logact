/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::Tail;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteFence;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use anyhow::Context as _;
use anyhow::anyhow;
use bytes::Bytes;
use prost::Message as _;

mod backing_only_view;
mod cache_backed_view;

use self::backing_only_view::BackingOnlyViewReader;
use self::backing_only_view::BackingOnlyViewWriter;
use self::cache_backed_view::CacheBackedViewReader;
use self::cache_backed_view::CacheBackedViewWriter;
use crate::storage_proto::CacheConfig;
use crate::storage_proto::ViewConfig;

/// The storage membership recorded by a fence.
pub(super) enum View {
    BackingOnly(FenceVersion),
    CacheBacked {
        fence_version: FenceVersion,
        cache_id: WriteCacheId,
        cache_config: CacheConfig,
    },
}

impl View {
    pub(super) fn from_fence(fence: WriteFence) -> WriteOnceResult<Self> {
        let config = ViewConfig::decode(fence.value.as_ref())
            .context("invalid writer fence")
            .map_err(WriteOnceError::InternalError)?;
        Self::from_config(fence.version, config)
    }

    pub(super) fn from_config(
        fence_version: FenceVersion,
        config: ViewConfig,
    ) -> WriteOnceResult<Self> {
        let Some(cache) = config.cache_instance else {
            return Ok(Self::BackingOnly(fence_version));
        };
        let cache_config = cache.config.ok_or_else(|| {
            WriteOnceError::InternalError(anyhow!("writer fence is missing its cache config"))
        })?;
        Ok(Self::CacheBacked {
            fence_version,
            cache_id: WriteCacheId(cache.id),
            cache_config,
        })
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::BackingOnly(fence_version) | Self::CacheBacked { fence_version, .. } => {
                fence_version
            }
        }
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

pub(super) enum ViewObject<C, W, E> {
    Reader(ViewReader<C, W>),
    Writer(ViewWriter<C, W, E>),
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache, E: Environment> ViewObject<C, W, E> {
    pub(super) fn as_reader(&self) -> ViewReader<C, W> {
        match self {
            Self::Reader(reader) => reader.clone(),
            Self::Writer(writer) => writer.as_reader(),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::Reader(reader) => reader.version(),
            Self::Writer(writer) => writer.version(),
        }
    }
}

pub(super) enum QueryOutcome<T> {
    Success(T),
    Fenced,
}

pub(super) enum WriteOutcome {
    Complete(WriteOnceResult<()>),
    /// This write made no change. Invalidate the view.
    InvalidateNotWritten,
    /// Invalidate the view and return this result.
    Invalidate(WriteOnceResult<()>),
}

/// Views with a cache use the windowed regime for all addresses. Views
/// without a cache use the backing-only regime.
pub(super) enum ViewWriter<C, W, E> {
    BackingOnly(BackingOnlyViewWriter<C>),
    CacheBacked(CacheBackedViewWriter<C, W, E>),
}

impl<C, W, E> Clone for ViewWriter<C, W, E> {
    fn clone(&self) -> Self {
        match self {
            Self::BackingOnly(writer) => Self::BackingOnly(writer.clone()),
            Self::CacheBacked(writer) => Self::CacheBacked(writer.clone()),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache, E: Environment> ViewWriter<C, W, E> {
    /// Constructed after successfully installing the writer's fence.
    pub(super) async fn new(reader: ViewReader<C, W>, environment: Rc<E>) -> WriteOnceResult<Self> {
        Ok(match reader {
            ViewReader::BackingOnly(reader) => Self::BackingOnly(BackingOnlyViewWriter { reader }),
            ViewReader::CacheBacked(reader) => {
                Self::CacheBacked(CacheBackedViewWriter::new(reader, environment).await?)
            }
        })
    }

    pub(super) fn as_reader(&self) -> ViewReader<C, W> {
        match self {
            Self::BackingOnly(writer) => ViewReader::BackingOnly(writer.reader.clone()),
            Self::CacheBacked(writer) => ViewReader::CacheBacked(writer.reader.clone()),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::BackingOnly(writer) => writer.reader.version(),
            Self::CacheBacked(writer) => writer.reader.backing.version(),
        }
    }

    pub(super) async fn write(&self, address: u64, value: Bytes) -> WriteOutcome
    where
        C: 'static,
        W: Clone + 'static,
        E: 'static,
    {
        match self {
            Self::BackingOnly(writer) => writer.write(address, value).await,
            Self::CacheBacked(writer) => writer.write(address, value).await,
        }
    }
}

pub(super) enum ViewReader<C, W> {
    BackingOnly(BackingOnlyViewReader<C>),
    CacheBacked(CacheBackedViewReader<C, W>),
}

impl<C, W> Clone for ViewReader<C, W> {
    fn clone(&self) -> Self {
        match self {
            Self::BackingOnly(reader) => Self::BackingOnly(reader.clone()),
            Self::CacheBacked(reader) => Self::CacheBacked(reader.clone()),
        }
    }
}

impl<C: FencedConditionalWriteSpace, W: WriteCache> ViewReader<C, W> {
    pub(super) fn new(
        backing_cws: Rc<C>,
        space_id: Rc<str>,
        view: View,
        cache_instance: Option<Rc<CacheInstance<W>>>,
    ) -> Self {
        let backing = BackingOnlyViewReader::new(backing_cws, space_id, view);
        match cache_instance {
            Some(cache) => Self::CacheBacked(CacheBackedViewReader {
                backing,
                cache,
                persisted_tail: 0,
            }),
            None => Self::BackingOnly(backing),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::BackingOnly(reader) => reader.version(),
            Self::CacheBacked(reader) => reader.backing.version(),
        }
    }

    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<QueryOutcome<Option<Bytes>>> {
        match self {
            Self::BackingOnly(reader) => reader.read(address).await,
            Self::CacheBacked(reader) => reader.read(address).await,
        }
    }

    pub(super) async fn tail(&self) -> WriteOnceResult<QueryOutcome<Tail>> {
        match self {
            Self::BackingOnly(reader) => reader.tail().await,
            Self::CacheBacked(reader) => reader.tail().await,
        }
    }

    /// Closes the cache to new entries and persists every accepted write.
    /// Returns false if another writer already replaced the fence.
    pub(super) async fn seal_view(&self) -> WriteOnceResult<bool> {
        match self {
            Self::BackingOnly(reader) => reader.seal().await,
            Self::CacheBacked(reader) => reader.seal().await,
        }
    }

    /// Returns the cleanup to run after a successor replaces this view's fence.
    pub(super) fn reclaim(self) -> Option<impl Future<Output = ()> + 'static>
    where
        W: 'static,
    {
        match self {
            Self::BackingOnly(reader) => reader.reclaim(),
            Self::CacheBacked(reader) => reader.reclaim(),
        }
    }
}
