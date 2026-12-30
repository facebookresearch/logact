/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedSpaceId;
use agentbus_api::NoopLogger;
use agentbus_api::NoopMetrics;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use agentbus_conditional_write_space::storage_proto::CacheConfig;
use agentbus_conditional_write_space::storage_proto::ChainedCache;
use agentbus_conditional_write_space::storage_proto::InMemoryCache;
use agentbus_conditional_write_space::storage_proto::cache_config::Backend;
use agentbus_write_cache::ChainedWriteCache;
use agentbus_write_cache::InMemoryWriteCache;
use agentbus_write_cache::InMemoryWriteCacheStorage;
use agentbus_write_cache::ObservableWriteCache;
use anyhow::Result;
use anyhow::bail;
use bytes::Bytes;
use conformance::ConformanceFixture;
use conformance::IntegrationFixture;
use conformance::SimulatorFixture;
use conformance::TestConfig;
use fbinit::FacebookInit;
use rand::RngExt as _;

use crate::conditional_write_space::fixtures::ConditionalWriteSpaceTestFixture;
use crate::impls::latency_wrapper::LatencyWrapper;
use crate::simulator::Simulator;

/// Builds a handle to the shared in-memory cache storage.
pub(crate) fn in_memory_cache_factory<C: Clone + 'static>(
    backing: C,
    storage: InMemoryWriteCacheStorage,
) -> impl Fn(&CacheConfig) -> Result<InMemoryWriteCache<C>> {
    move |cache_config| match cache_config.backend.as_ref() {
        Some(Backend::InMemory(_)) => Ok(InMemoryWriteCache::new(storage.clone(), backing.clone())),
        Some(Backend::Chained(_) | Backend::Xdb(_)) | None => {
            bail!("unsupported write cache config")
        }
    }
}

pub trait WriteCacheTestFixture: ConformanceFixture<Impl: WriteCache + Clone + 'static> {
    /// The fixture whose storage receives cached writes.
    type Backing: ConformanceFixture<Impl: FencedConditionalWriteSpace + Clone + 'static>;

    fn backing(&self) -> &Self::Backing;

    fn cache_config(&self) -> CacheConfig;
}

/// In-memory cache handles over `cws`, sharing one cache instance storage.
pub struct MemoryCaches<C> {
    storage: InMemoryWriteCacheStorage,
    cws: C,
}

impl<C: Clone> MemoryCaches<C> {
    pub fn new<E: Environment + 'static>(cws: C, env: Rc<E>) -> Self {
        Self {
            storage: InMemoryWriteCacheStorage::new(env),
            cws,
        }
    }

    pub fn create_impl(&self) -> InMemoryWriteCache<C> {
        InMemoryWriteCache::new(self.storage.clone(), self.cws.clone())
    }
}

/// Chained cache handles over three in-memory replicas, each with its own
/// storage, that persist into `cws`. The simulator injects latency and loss
/// into each replica separately.
pub struct ChainedCaches<C> {
    replicas: [InMemoryWriteCacheStorage; 3],
    cws: C,
    env: Rc<Simulator>,
}

impl<C: Clone + 'static> ChainedCaches<C> {
    pub fn new(cws: C, env: Rc<Simulator>) -> Self {
        Self {
            replicas: std::array::from_fn(|_| InMemoryWriteCacheStorage::new(env.clone())),
            cws,
            env,
        }
    }

    pub fn create_impl(&self) -> ChainedWriteCache<LatencyWrapper<InMemoryWriteCache<C>>> {
        let replicas = self
            .replicas
            .iter()
            .map(|storage| {
                LatencyWrapper::new(
                    InMemoryWriteCache::new(storage.clone(), self.cws.clone()),
                    self.env.clone(),
                )
            })
            .collect();
        ChainedWriteCache::try_new(replicas, self.env.clone()).expect("three replicas")
    }

    fn config(&self) -> CacheConfig {
        CacheConfig {
            backend: Some(Backend::Chained(ChainedCache {
                replicas: vec![in_memory_config(); self.replicas.len()],
            })),
        }
    }
}

/// In-memory cache handles over one backing fixture. The simulator injects
/// latency and loss into each cache request.
pub struct MemoryCacheFixture<F: ConformanceFixture> {
    caches: MemoryCaches<F::Impl>,
    backing: F,
}

impl<F> SimulatorFixture for MemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>
        + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let backing = F::try_new_with_config(simulator, config)?;
        Ok(Self {
            caches: MemoryCaches::new(backing.create_impl(), backing.get_env()),
            backing,
        })
    }
}

impl<F> ConformanceFixture for MemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
{
    type Env = Simulator;
    type Impl = LatencyWrapper<InMemoryWriteCache<F::Impl>>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.backing.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        LatencyWrapper::new(self.caches.create_impl(), self.get_env())
    }
}

impl<F> WriteCacheTestFixture for MemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
{
    type Backing = F;

    fn backing(&self) -> &Self::Backing {
        &self.backing
    }

    fn cache_config(&self) -> CacheConfig {
        in_memory_config()
    }
}

/// In-memory cache handles over one backing fixture, for integration tests,
/// which have no simulated network.
pub struct IntegrationMemoryCacheFixture<F: ConformanceFixture> {
    caches: MemoryCaches<F::Impl>,
    backing: F,
}

impl<F> IntegrationFixture for IntegrationMemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace> + IntegrationFixture,
{
    async fn new_async(fb: FacebookInit) -> Result<Self> {
        let backing = F::new_async(fb).await?;
        Ok(Self {
            caches: MemoryCaches::new(backing.create_impl(), backing.get_env()),
            backing,
        })
    }
}

impl<F> ConformanceFixture for IntegrationMemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Env = F::Env;
    type Impl = InMemoryWriteCache<F::Impl>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.backing.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        self.caches.create_impl()
    }
}

impl<F> WriteCacheTestFixture for IntegrationMemoryCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Backing = F;

    fn backing(&self) -> &Self::Backing {
        &self.backing
    }

    fn cache_config(&self) -> CacheConfig {
        in_memory_config()
    }
}

fn in_memory_config() -> CacheConfig {
    CacheConfig {
        backend: Some(Backend::InMemory(InMemoryCache {})),
    }
}

enum Side {
    A,
    B,
}

/// Holds a handle to each of two caches. `create` flips a coin to pick the
/// cache for a new instance and tags its id with that side, and the other
/// operations route by the tag, so every handle sees every instance.
pub struct HybridWriteCache<A, B> {
    a: A,
    b: B,
    flip: Rc<dyn Fn() -> bool>,
}

impl<A: Clone, B: Clone> Clone for HybridWriteCache<A, B> {
    fn clone(&self) -> Self {
        Self {
            a: self.a.clone(),
            b: self.b.clone(),
            flip: self.flip.clone(),
        }
    }
}

fn route(id: &WriteCacheId) -> Option<(Side, WriteCacheId)> {
    if let Some(inner) = id.0.strip_prefix("a:") {
        Some((Side::A, WriteCacheId(inner.to_owned())))
    } else {
        id.0.strip_prefix("b:")
            .map(|inner| (Side::B, WriteCacheId(inner.to_owned())))
    }
}

impl<A: WriteCache, B: WriteCache> WriteCache for HybridWriteCache<A, B> {
    async fn create(&self) -> WriteCacheResult<WriteCacheId> {
        let (tag, id) = if (self.flip)() {
            ("a", self.a.create().await?)
        } else {
            ("b", self.b.create().await?)
        };
        Ok(WriteCacheId(format!("{tag}:{}", id.0)))
    }

    async fn write(
        &mut self,
        id: &WriteCacheId,
        target: &FencedSpaceId,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()> {
        match route(id).ok_or(WriteCacheError::NotFound)? {
            (Side::A, id) => self.a.write(&id, target, address, value).await,
            (Side::B, id) => self.b.write(&id, target, address, value).await,
        }
    }

    async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
        match route(id).ok_or(WriteCacheError::NotFound)? {
            (Side::A, id) => self.a.flush(&id, seal).await,
            (Side::B, id) => self.b.flush(&id, seal).await,
        }
    }

    async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
        match route(id) {
            Some((Side::A, id)) => self.a.delete(&id).await,
            Some((Side::B, id)) => self.b.delete(&id).await,
            None => Ok(()),
        }
    }
}

/// An in-memory cache and a chained cache over one backing fixture, mixed per
/// cache instance.
pub struct HybridWriteCacheFixture<F: ConformanceFixture> {
    memory: MemoryCaches<F::Impl>,
    chained: ChainedCaches<F::Impl>,
    backing: F,
}

impl<F> ConformanceFixture for HybridWriteCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
{
    type Env = Simulator;
    type Impl = HybridWriteCache<
        LatencyWrapper<InMemoryWriteCache<F::Impl>>,
        ChainedWriteCache<LatencyWrapper<InMemoryWriteCache<F::Impl>>>,
    >;

    fn get_env(&self) -> Rc<Self::Env> {
        self.backing.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let env = self.get_env();
        HybridWriteCache {
            a: LatencyWrapper::new(self.memory.create_impl(), env.clone()),
            b: self.chained.create_impl(),
            flip: Rc::new(move || env.with_rng(|rng| rng.random_bool(0.5))),
        }
    }
}

impl<F> WriteCacheTestFixture for HybridWriteCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
{
    type Backing = F;

    fn backing(&self) -> &Self::Backing {
        &self.backing
    }

    fn cache_config(&self) -> CacheConfig {
        in_memory_config()
    }
}

impl<F> SimulatorFixture for HybridWriteCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>
        + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let backing = F::try_new_with_config(simulator, config)?;
        Ok(Self {
            memory: MemoryCaches::new(backing.create_impl(), backing.get_env()),
            chained: ChainedCaches::new(backing.create_impl(), backing.get_env()),
            backing,
        })
    }
}

/// Chained cache handles over one backing fixture.
pub struct ChainedCacheFixture<F: ConformanceFixture> {
    caches: ChainedCaches<F::Impl>,
    backing: F,
}

impl<F> SimulatorFixture for ChainedCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>
        + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let backing = F::try_new_with_config(simulator, config)?;
        Ok(Self {
            caches: ChainedCaches::new(backing.create_impl(), backing.get_env()),
            backing,
        })
    }
}

impl<F> ConformanceFixture for ChainedCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
{
    type Env = Simulator;
    type Impl = ChainedWriteCache<LatencyWrapper<InMemoryWriteCache<F::Impl>>>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.backing.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        self.caches.create_impl()
    }
}

impl<F> WriteCacheTestFixture for ChainedCacheFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
{
    type Backing = F;

    fn backing(&self) -> &Self::Backing {
        &self.backing
    }

    fn cache_config(&self) -> CacheConfig {
        self.caches.config()
    }
}

/// Another fixture's cache handles wrapped in [`ObservableWriteCache`], so the
/// write cache scenarios also run through the decorator.
pub struct ObservableWriteCacheFixture<F> {
    inner: F,
}

impl<F: SimulatorFixture> SimulatorFixture for ObservableWriteCacheFixture<F> {
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: F::try_new_with_config(simulator, config)?,
        })
    }
}

impl<F: WriteCacheTestFixture> ConformanceFixture for ObservableWriteCacheFixture<F> {
    type Env = F::Env;
    type Impl = ObservableWriteCache<F::Impl, F::Env>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        ObservableWriteCache::new(
            self.inner.create_impl(),
            Rc::new(NoopMetrics),
            Rc::new(NoopLogger),
            self.inner.get_env(),
        )
    }
}

impl<F> WriteCacheTestFixture for ObservableWriteCacheFixture<F>
where
    F: WriteCacheTestFixture,
    <F::Backing as ConformanceFixture>::Impl: 'static,
{
    type Backing = F::Backing;

    fn backing(&self) -> &Self::Backing {
        self.inner.backing()
    }

    fn cache_config(&self) -> CacheConfig {
        self.inner.cache_config()
    }
}
