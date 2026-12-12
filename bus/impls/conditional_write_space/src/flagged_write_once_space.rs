/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::num::NonZeroU64;
use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use agentbus_write_cache::InMemoryWriteCache;
use anyhow::bail;
use bytes::Bytes;

use crate::FencedWriteOnceSpace;
use crate::ViewFactory;
use crate::WriteOnceSpaceAdapter;

/// The write-once space over `C` that the `enable_fenced_write_once_space`
/// feature flag selects. Both store data the same way, so servers with and
/// without the flag can share spaces.
///
/// TODO: remove once the flag is on everywhere, and construct
/// [`FencedWriteOnceSpace`] directly.
pub enum FlaggedWriteOnceSpace<C, E> {
    Plain(WriteOnceSpaceAdapter<C>),
    Fenced(FencedWriteOnceSpace<C, InMemoryWriteCache<C>, E>),
}

impl<C: Clone + 'static, E: Environment + 'static> FlaggedWriteOnceSpace<C, E> {
    pub fn from_feature_flags(inner: C, environment: Rc<E>) -> Self {
        if environment.feature_flags().enable_fenced_write_once_space {
            Self::Fenced(FencedWriteOnceSpace::new(
                inner,
                ViewFactory::new(
                    |_| {
                        bail!("cache-backed fences are unsupported by the default write-once space")
                    },
                    |_| None,
                ),
                environment,
            ))
        } else {
            Self::Plain(WriteOnceSpaceAdapter::new(inner))
        }
    }
}

impl<C: Clone, E> Clone for FlaggedWriteOnceSpace<C, E> {
    fn clone(&self) -> Self {
        match self {
            Self::Plain(space) => Self::Plain(space.clone()),
            Self::Fenced(space) => Self::Fenced(space.clone()),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone + 'static, E: Environment> WriteOnceSpace
    for FlaggedWriteOnceSpace<C, E>
{
    fn window_size(&self) -> NonZeroU64 {
        match self {
            Self::Plain(space) => space.window_size(),
            Self::Fenced(space) => space.window_size(),
        }
    }

    async fn tail(&self, space_id: &str) -> WriteOnceResult<u64> {
        match self {
            Self::Plain(space) => space.tail(space_id).await,
            Self::Fenced(space) => space.tail(space_id).await,
        }
    }

    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        match self {
            Self::Plain(space) => space.write(space_id, address, value).await,
            Self::Fenced(space) => space.write(space_id, address, value).await,
        }
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        match self {
            Self::Plain(space) => space.read(space_id, address).await,
            Self::Fenced(space) => space.read(space_id, address).await,
        }
    }
}
