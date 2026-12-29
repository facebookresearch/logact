/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Common test fixtures for WriteOnceSpace implementations

use std::cell::Cell;
use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::WriteOnceSpace;
use agentbus_conditional_write_space::FencedWriteOnceSpace;
use agentbus_conditional_write_space::ViewFactory;
use agentbus_conditional_write_space::WriteOnceSpaceAdapter;
use agentbus_write_cache::InMemoryWriteCacheStorage;
use agentbus_writeonce::RetryingWriteOnceSpace;
use anyhow::Result;
use conformance::ConformanceFixture;
use conformance::TestConfig;
use conformance::retry_config;
use fbinit::FacebookInit;
use rand::RngExt as _;

use crate::conditional_write_space::fixtures::ConditionalWriteSpaceTestFixture;
use crate::fixtures::IntegrationFixture;
use crate::fixtures::SimulatorFixture;
use crate::simulator::Simulator;
use crate::write_cache::fixtures::WriteCacheTestFixture;
use crate::write_cache::fixtures::in_memory_cache_factory;

mod hybrid;
pub use hybrid::HybridWriteOnceSpace;

/// The `WriteOnceSpace`-specific view of a fixture: a `ConformanceFixture` whose
/// `Impl` is a `WriteOnceSpace`. Backends implement `ConformanceFixture`; the
/// blanket impl gives them this trait for free.
pub trait WriteOnceSpaceTestFixture:
    ConformanceFixture<Impl: WriteOnceSpace + Clone + 'static>
{
}
impl<F: ConformanceFixture<Impl: WriteOnceSpace + Clone + 'static>> WriteOnceSpaceTestFixture
    for F
{
}

/// `space` behind `RetryingWriteOnceSpace`, for a scenario that retries
/// transient failures.
pub fn with_retries<W, E>(space: W, env: Rc<E>) -> RetryingWriteOnceSpace<W, E> {
    RetryingWriteOnceSpace::new(space, env, retry_config())
}

/// Generic fixture that adapts any ConditionalWriteSpaceTestFixture into a
/// WriteOnceSpaceTestFixture via WriteOnceSpaceAdapter.
pub struct WriteOnceAdapterFixture<F> {
    inner: F,
}

impl<F> ConformanceFixture for WriteOnceAdapterFixture<F>
where
    F: ConditionalWriteSpaceTestFixture,
{
    type Env = F::Env;
    type Impl = WriteOnceSpaceAdapter<F::Impl>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        WriteOnceSpaceAdapter::new(self.inner.create_impl())
    }
}

impl<F> SimulatorFixture for WriteOnceAdapterFixture<F>
where
    F: ConditionalWriteSpaceTestFixture + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self {
            inner: F::new(simulator),
        }
    }

    /// The backing conditional-write space applies the rest of the config.
    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: F::try_new_with_config(simulator, config)?,
        })
    }
}

impl<F> IntegrationFixture for WriteOnceAdapterFixture<F>
where
    F: ConditionalWriteSpaceTestFixture + IntegrationFixture,
{
    async fn new_async(fb: FacebookInit) -> Result<Self> {
        Ok(Self {
            inner: F::new_async(fb).await?,
        })
    }
}

pub mod simtest;

type FencedSpace<WC> = FencedWriteOnceSpace<
    <<WC as WriteCacheTestFixture>::Backing as ConformanceFixture>::Impl,
    <WC as ConformanceFixture>::Impl,
    <WC as ConformanceFixture>::Env,
>;

/// Runs the write-once conformance contract against fenced writers whose write
/// caches come from `WC`. Each new fence gets a cache or none at random.
pub struct FencedWriteOnceSpaceFixture<WC> {
    caches: Rc<WC>,
}

impl<WC: WriteCacheTestFixture + 'static> ConformanceFixture for FencedWriteOnceSpaceFixture<WC> {
    type Env = WC::Env;
    type Impl = FencedSpace<WC>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.caches.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let env = self.caches.get_env();
        let config = self.caches.cache_config();
        let policy_env = env.clone();
        let cache_config_for = move |_: &str| {
            policy_env
                .with_rng(|rng| rng.random_bool(0.5))
                .then(|| config.clone())
        };
        let caches = self.caches.clone();
        let view_factory = ViewFactory::new(move |_| Ok(caches.create_impl()), cache_config_for);
        FencedWriteOnceSpace::new(self.caches.backing().create_impl(), view_factory, env)
    }
}

impl<WC> SimulatorFixture for FencedWriteOnceSpaceFixture<WC>
where
    WC: WriteCacheTestFixture + SimulatorFixture + 'static,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            caches: Rc::new(WC::try_new_with_config(simulator, config)?),
        })
    }
}

impl<WC> IntegrationFixture for FencedWriteOnceSpaceFixture<WC>
where
    WC: WriteCacheTestFixture + IntegrationFixture + 'static,
{
    async fn new_async(fb: FacebookInit) -> Result<Self> {
        Ok(Self {
            caches: Rc::new(WC::new_async(fb).await?),
        })
    }
}

/// Runs the write-once conformance contract against fenced and plain writers
/// sharing conditional storage. Successive clients alternate between a fenced
/// writer and a plain one, starting with a fenced one.
pub struct HybridWriteOnceSpaceFixture<F> {
    inner: F,
    created: Cell<usize>,
}

impl<F> ConformanceFixture for HybridWriteOnceSpaceFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Env = F::Env;
    type Impl = HybridWriteOnceSpace<F::Impl, F::Env>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let env = self.inner.get_env();
        let inner = self.inner.create_impl();
        if self
            .created
            .replace(self.created.get() + 1)
            .is_multiple_of(2)
        {
            let cache_factory =
                in_memory_cache_factory(inner.clone(), InMemoryWriteCacheStorage::new(env.clone()));
            HybridWriteOnceSpace::Fenced(FencedWriteOnceSpace::new(
                inner,
                ViewFactory::new(cache_factory, |_| None),
                env.clone(),
            ))
        } else {
            HybridWriteOnceSpace::Plain(WriteOnceSpaceAdapter::new(inner))
        }
    }
}

impl<F> SimulatorFixture for HybridWriteOnceSpaceFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace> + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: F::try_new_with_config(simulator, config)?,
            created: Cell::new(0),
        })
    }
}

impl<F> IntegrationFixture for HybridWriteOnceSpaceFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace> + IntegrationFixture,
{
    async fn new_async(fb: FacebookInit) -> Result<Self> {
        Ok(Self {
            inner: F::new_async(fb).await?,
            created: Cell::new(0),
        })
    }
}
