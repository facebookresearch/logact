/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::num::NonZeroU64;

use agentbus_api::Environment;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::Tail;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use agentbus_conditional_write_space::FencedWriteOnceSpace;
use agentbus_conditional_write_space::WriteOnceSpaceAdapter;
use agentbus_write_cache::InMemoryWriteCache;
use bytes::Bytes;

/// A test space that can simulate either type of writer during a rolling upgrade.
pub enum HybridWriteOnceSpace<C, E> {
    Plain(WriteOnceSpaceAdapter<C>),
    Fenced(FencedWriteOnceSpace<C, InMemoryWriteCache<C>, E>),
}

impl<C: Clone, E> Clone for HybridWriteOnceSpace<C, E> {
    fn clone(&self) -> Self {
        match self {
            Self::Plain(space) => Self::Plain(space.clone()),
            Self::Fenced(space) => Self::Fenced(space.clone()),
        }
    }
}

impl<C, E> WriteOnceSpace for HybridWriteOnceSpace<C, E>
where
    C: FencedConditionalWriteSpace + Clone + 'static,
    E: Environment + 'static,
{
    fn window_size(&self) -> NonZeroU64 {
        match self {
            Self::Plain(space) => space.window_size(),
            Self::Fenced(space) => space.window_size(),
        }
    }

    async fn tail(&self, space_id: &str) -> WriteOnceResult<Tail> {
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
