/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::WriteCache;
use agentbus_conditional_write_space::storage_proto::CacheConfig;
use agentbus_conditional_write_space::storage_proto::InMemoryCache;
use agentbus_conditional_write_space::storage_proto::cache_config::Backend;
use agentbus_write_cache::InMemoryWriteCache;
use agentbus_write_cache::InMemoryWriteCacheStorage;
use anyhow::Result;
use anyhow::bail;
use conformance::ConformanceFixture;
use conformance::SimulatorFixture;
use conformance::TestConfig;

use crate::conditional_write_space::fixtures::ConditionalWriteSpaceTestFixture;
use crate::simulator::Simulator;

/// Builds a handle to the shared in-memory cache storage.
pub(crate) fn in_memory_cache_factory<C: Clone + 'static>(
    backing: C,
    storage: InMemoryWriteCacheStorage,
) -> impl Fn(&CacheConfig) -> Result<InMemoryWriteCache<C>> {
    move |cache_config| match cache_config.backend.as_ref() {
        Some(Backend::InMemory(_)) => Ok(InMemoryWriteCache::new(storage.clone(), backing.clone())),
        None => bail!("unsupported write cache config"),
    }
}

pub trait WriteCacheTestFixture: ConformanceFixture<Impl: WriteCache + Clone + 'static> {
    /// The fixture whose storage receives cached writes.
    type Backing: ConformanceFixture<Impl: FencedConditionalWriteSpace + Clone + 'static>;

    fn backing(&self) -> &Self::Backing;

    fn cache_config(&self) -> CacheConfig;
}

/// Cache handles sharing cache instance storage and one backing fixture.
pub struct MemoryCacheFixture<F> {
    storage: InMemoryWriteCacheStorage,
    backing: F,
}

impl<F> SimulatorFixture for MemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace> + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let backing = F::try_new_with_config(simulator, config)?;
        Ok(Self {
            storage: InMemoryWriteCacheStorage::new(backing.get_env()),
            backing,
        })
    }
}

impl<F> ConformanceFixture for MemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Env = F::Env;
    type Impl = InMemoryWriteCache<F::Impl>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.backing.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        InMemoryWriteCache::new(self.storage.clone(), self.backing.create_impl())
    }
}

impl<F> WriteCacheTestFixture for MemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Backing = F;

    fn backing(&self) -> &Self::Backing {
        &self.backing
    }

    fn cache_config(&self) -> CacheConfig {
        CacheConfig {
            backend: Some(Backend::InMemory(InMemoryCache {})),
        }
    }
}
