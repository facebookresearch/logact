/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Common test fixtures for WriteOnceSpace implementations

use std::cell::Cell;
use std::rc::Rc;

use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::RetryConfig;
use agentbus_api::WriteOnceSpace;
use agentbus_conditional_write_space::FencedWriteOnceSpace;
use agentbus_conditional_write_space::FlaggedWriteOnceSpace;
use agentbus_conditional_write_space::ViewFactory;
use agentbus_conditional_write_space::WriteOnceSpaceAdapter;
use agentbus_write_cache::InMemoryWriteCache;
use agentbus_write_cache::InMemoryWriteCacheStorage;
use agentbus_writeonce::RetryingWriteOnceSpace;
use anyhow::Result;
use conformance::ConformanceFixture;
use conformance::TestConfig;
use fbinit::FacebookInit;

use crate::conditional_write_space::fixtures::ConditionalWriteSpaceTestFixture;
use crate::fixtures::IntegrationFixture;
use crate::fixtures::SimulatorFixture;
use crate::simulator::Simulator;
use crate::write_cache::fixtures::in_memory_cache_factory;

/// The `WriteOnceSpace`-specific view of a fixture: a `ConformanceFixture` whose
/// `Impl` is a `WriteOnceSpace`. Backends implement `ConformanceFixture`; the
/// blanket impl gives them this trait for free.
pub trait WriteOnceSpaceTestFixture: ConformanceFixture<Impl: WriteOnceSpace + 'static> {}
impl<F: ConformanceFixture<Impl: WriteOnceSpace + 'static>> WriteOnceSpaceTestFixture for F {}

/// Generic fixture that adapts any ConditionalWriteSpaceTestFixture into a
/// WriteOnceSpaceTestFixture via WriteOnceSpaceAdapter, the bottom-most
/// write-once space, so it applies the scenario's `retry`.
pub struct WriteOnceAdapterFixture<F> {
    inner: F,
    retry: RetryConfig,
}

impl<F> ConformanceFixture for WriteOnceAdapterFixture<F>
where
    F: ConditionalWriteSpaceTestFixture,
{
    type Env = F::Env;
    type Impl = RetryingWriteOnceSpace<WriteOnceSpaceAdapter<F::Impl>, F::Env>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        RetryingWriteOnceSpace::new(
            WriteOnceSpaceAdapter::new(self.inner.create_impl()),
            self.inner.get_env(),
            self.retry,
        )
    }
}

impl<F> SimulatorFixture for WriteOnceAdapterFixture<F>
where
    F: ConditionalWriteSpaceTestFixture + SimulatorFixture,
{
    fn new(simulator: Simulator) -> Self {
        Self {
            inner: F::new(simulator),
            retry: TestConfig::default().retry_config(),
        }
    }

    /// The backing conditional-write space applies the rest of the config.
    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: F::try_new_with_config(simulator, config)?,
            retry: config.retry_config(),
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
            retry: TestConfig::default().retry_config(),
        })
    }
}

pub mod simtest;

type RetryingFencedSpace<C, E> =
    RetryingWriteOnceSpace<FencedWriteOnceSpace<C, InMemoryWriteCache<C>, E>, E>;

/// Runs the write-once conformance contract against a fenced writer.
pub struct FencedWriteOnceSpaceFixture<F> {
    inner: F,
    retry: RetryConfig,
}

impl<F> ConformanceFixture for FencedWriteOnceSpaceFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Env = F::Env;
    type Impl = RetryingFencedSpace<F::Impl, F::Env>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let env = self.inner.get_env();
        let inner = self.inner.create_impl();
        let cache_factory =
            in_memory_cache_factory(inner.clone(), InMemoryWriteCacheStorage::new(env.clone()));
        RetryingWriteOnceSpace::new(
            FencedWriteOnceSpace::new(
                inner,
                ViewFactory::new(cache_factory, |_| None),
                env.clone(),
            ),
            env,
            self.retry,
        )
    }
}

impl<F> SimulatorFixture for FencedWriteOnceSpaceFixture<F>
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
            retry: config.retry_config(),
        })
    }
}

impl<F> IntegrationFixture for FencedWriteOnceSpaceFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace> + IntegrationFixture,
{
    async fn new_async(fb: FacebookInit) -> Result<Self> {
        Ok(Self {
            inner: F::new_async(fb).await?,
            retry: TestConfig::default().retry_config(),
        })
    }
}

/// Runs the write-once conformance contract against fenced and plain writers
/// sharing conditional storage, as during the `enable_fenced_write_once_space`
/// rollout. Successive clients alternate between a fenced writer and a plain
/// one, starting with a fenced one.
pub struct HybridWriteOnceSpaceFixture<F> {
    inner: F,
    retry: RetryConfig,
    created: Cell<usize>,
}

impl<F> ConformanceFixture for HybridWriteOnceSpaceFixture<F>
where
    F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
{
    type Env = F::Env;
    type Impl = RetryingWriteOnceSpace<FlaggedWriteOnceSpace<F::Impl, F::Env>, F::Env>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let env = self.inner.get_env();
        let inner = self.inner.create_impl();
        let space = if self
            .created
            .replace(self.created.get() + 1)
            .is_multiple_of(2)
        {
            let cache_factory =
                in_memory_cache_factory(inner.clone(), InMemoryWriteCacheStorage::new(env.clone()));
            FlaggedWriteOnceSpace::Fenced(FencedWriteOnceSpace::new(
                inner,
                ViewFactory::new(cache_factory, |_| None),
                env.clone(),
            ))
        } else {
            FlaggedWriteOnceSpace::Plain(WriteOnceSpaceAdapter::new(inner))
        };
        RetryingWriteOnceSpace::new(space, env, self.retry)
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
            retry: config.retry_config(),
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
            retry: TestConfig::default().retry_config(),
            created: Cell::new(0),
        })
    }
}
