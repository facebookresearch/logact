/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Test fixtures for WriteOnceSpace implementations using the simulator

use std::rc::Rc;
use std::time::Duration;

use agentbus_api::Environment;
use agentbus_api::FeatureFlags;
use agentbus_api::WriteOnceSpace;
use agentbus_conditional_write_space::FencedWriteOnceSpace;
use agentbus_write_cache::InMemoryWriteCache;
use agentbus_writeonce::CachingWriteOnceSpace;
use agentbus_writeonce::ChanneledWriteOnceSpace;
use agentbus_writeonce::InMemoryWriteOnceSpace;
use agentbus_writeonce::RetryingWriteOnceSpace;
use anyhow::Result;
use conformance::ConformanceFixture;
use conformance::TestConfig;
use rand::distr::Uniform;

use crate::common::fault_config::FaultConfig;
use crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture;
use crate::fixtures::SimulatorFixture;
use crate::fixtures::TEST_WINDOW_SIZE;
use crate::impls::fault_injecting_write_once_space::AmbiguousOnceWriteOnceSpace;
use crate::impls::fault_injecting_write_once_space::FaultInjectingWriteOnceSpace;
use crate::impls::latency_wrapper::LatencyWrapper;
use crate::simulator::Simulator;
use crate::write_once_space::fixtures::WriteOnceAdapterFixture;

/// Fixture for testing InMemoryWriteOnceSpace directly.
/// The bottom-most write-once space a simulator fixture builds: `space` behind
/// the scenario's injected latency and, with `retry`, retries.
type Backend<S> = RetryingWriteOnceSpace<LatencyWrapper<S>, Simulator>;

fn backend<S>(space: S, env: &Rc<Simulator>, config: &TestConfig) -> Backend<S> {
    RetryingWriteOnceSpace::new(
        LatencyWrapper::new(space, env.clone()),
        env.clone(),
        config.retry_config(),
    )
}

pub struct InMemoryWriteOnceSpaceFixture {
    space: Backend<InMemoryWriteOnceSpace>,
    env: Rc<Simulator>,
}

impl ConformanceFixture for InMemoryWriteOnceSpaceFixture {
    type Env = Simulator;
    type Impl = Backend<InMemoryWriteOnceSpace>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.env.clone()
    }

    fn create_impl(&self) -> Self::Impl {
        self.space.clone()
    }
}

/// In-memory storage whose writes expire after `ttl`, if set.
fn in_memory_space(env: &Rc<Simulator>, config: &TestConfig) -> InMemoryWriteOnceSpace {
    // Metadata survives unless the scenario explicitly requests expiry.
    env.set_feature_flags(FeatureFlags {
        enable_metadata_keys_without_ttl: config.metadata_keys_without_ttl.unwrap_or(true),
        ..env.feature_flags()
    });
    match config.ttl {
        Some(ttl) => InMemoryWriteOnceSpace::with_ttl(env.clone(), ttl, TEST_WINDOW_SIZE),
        None => InMemoryWriteOnceSpace::new(TEST_WINDOW_SIZE),
    }
    .with_metadata_keys_without_ttl(env.feature_flags().enable_metadata_keys_without_ttl)
}

impl SimulatorFixture for InMemoryWriteOnceSpaceFixture {
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let env = Rc::new(simulator);
        Ok(Self {
            space: backend(in_memory_space(&env, config), &env, config),
            env,
        })
    }
}

/// Fixture for a bounded cache over another write-once-space fixture. Each
/// `create_impl` is a new cache over a new handle to the inner space, as each
/// process has its own cache.
pub struct CachingWriteOnceSpaceFixture<F = InMemoryWriteOnceSpaceFixture>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace>,
{
    inner: F,
    ttl: Option<Duration>,
}

impl<F> CachingWriteOnceSpaceFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace>,
{
    pub fn from_fixture(inner: F) -> Self {
        Self::from_fixture_with_ttl(inner, None)
    }

    /// Expire cached writes after `ttl`, if set, matching the backing storage.
    fn from_fixture_with_ttl(inner: F, ttl: Option<Duration>) -> Self {
        Self { inner, ttl }
    }
}

impl<F> ConformanceFixture for CachingWriteOnceSpaceFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace>,
    F::Impl: Clone,
{
    type Env = Simulator;
    type Impl = CachingWriteOnceSpace<F::Impl>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let space = CachingWriteOnceSpace::new(self.inner.create_impl(), 2, 64 * 1024);
        match self.ttl {
            Some(ttl) => space.with_write_ttl(self.inner.get_env(), ttl),
            None => space,
        }
    }
}

impl<F> SimulatorFixture for CachingWriteOnceSpaceFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
    F::Impl: Clone,
{
    fn new(simulator: Simulator) -> Self {
        Self::from_fixture(F::new(simulator))
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self::from_fixture_with_ttl(
            F::try_new_with_config(simulator, config)?,
            config.ttl,
        ))
    }
}

/// The write-once space each production server builds over durable storage,
/// modeled with an in-memory conditional-write space: `CachingWriteOnceSpace`,
/// with production's default limits, over a fenced space. Each `create_impl`
/// builds a separate server's cache and views over the shared backing space.
pub struct SpaceProductionShape {
    inner: WriteOnceAdapterFixture<InMemoryConditionalWriteSpaceFixture>,
    ttl: Option<Duration>,
}

type SimulatedStorage = <InMemoryConditionalWriteSpaceFixture as ConformanceFixture>::Impl;

impl ConformanceFixture for SpaceProductionShape {
    type Env = Simulator;
    type Impl = CachingWriteOnceSpace<
        RetryingWriteOnceSpace<
            FencedWriteOnceSpace<SimulatedStorage, InMemoryWriteCache<SimulatedStorage>, Simulator>,
            Simulator,
        >,
    >;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let env = self.inner.get_env();
        let space = RetryingWriteOnceSpace::new(
            FencedWriteOnceSpace::without_write_cache(self.inner.inner.create_impl(), env.clone()),
            env,
            self.inner.retry,
        );
        let space = CachingWriteOnceSpace::new(space, 1024, 1024 * 1024);
        match self.ttl {
            Some(ttl) => space.with_write_ttl(self.inner.get_env(), ttl),
            None => space,
        }
    }
}

impl SimulatorFixture for SpaceProductionShape {
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: WriteOnceAdapterFixture::try_new_with_config(simulator, config)?,
            ttl: config.ttl,
        })
    }
}

/// Fixture for testing ChanneledWriteOnceSpace explicitly.
pub struct ChanneledWriteOnceSpaceFixture {
    space: Backend<ChanneledWriteOnceSpace>,
    env: Rc<Simulator>,
}

impl ConformanceFixture for ChanneledWriteOnceSpaceFixture {
    type Env = Simulator;
    type Impl = Backend<ChanneledWriteOnceSpace>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.env.clone()
    }

    fn create_impl(&self) -> Self::Impl {
        self.space.clone()
    }
}

impl SimulatorFixture for ChanneledWriteOnceSpaceFixture {
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let env = Rc::new(simulator);
        let (channeled_space, space_backend) =
            ChanneledWriteOnceSpace::new(in_memory_space(&env, config));
        let _space_handle = env.spawn(space_backend.run());
        Ok(Self {
            space: backend(channeled_space, &env, config),
            env,
        })
    }
}

/// Fixture that injects one ambiguous write into an in-memory write-once space.
pub struct AmbiguousOnceWriteOnceSpaceFixture<F, const APPLY_AMBIGUOUS_WRITE: bool> {
    inner: F,
}

impl<F, const APPLY_AMBIGUOUS_WRITE: bool> ConformanceFixture
    for AmbiguousOnceWriteOnceSpaceFixture<F, APPLY_AMBIGUOUS_WRITE>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
    F::Impl: Clone + 'static,
{
    type Env = Simulator;
    type Impl = AmbiguousOnceWriteOnceSpace<F::Impl>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        AmbiguousOnceWriteOnceSpace::new(
            self.inner.create_impl(),
            APPLY_AMBIGUOUS_WRITE,
            self.inner.get_env(),
        )
    }
}

impl<F, const APPLY_AMBIGUOUS_WRITE: bool> SimulatorFixture
    for AmbiguousOnceWriteOnceSpaceFixture<F, APPLY_AMBIGUOUS_WRITE>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
    F::Impl: Clone + 'static,
{
    fn new(simulator: Simulator) -> Self {
        Self {
            inner: F::new(simulator),
        }
    }
}

/// Generic fixture that wraps any WriteOnceSpace fixture with fault injection
pub struct FaultInjectingWriteOnceSpaceFixture<
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
> {
    inner: F,
    config: FaultConfig,
    write_latency_ms: Uniform<u64>,
    read_latency_ms: Uniform<u64>,
}

impl<F> FaultInjectingWriteOnceSpaceFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
    F::Impl: Clone + 'static,
{
    pub fn new_with_config(simulator: Simulator, config: FaultConfig) -> Self {
        Self::new_with_config_and_latency(
            simulator,
            config,
            Uniform::new(0, 1).unwrap(),
            Uniform::new(0, 1).unwrap(),
        )
    }

    pub fn new_with_config_and_latency(
        simulator: Simulator,
        config: FaultConfig,
        write_latency_ms: Uniform<u64>,
        read_latency_ms: Uniform<u64>,
    ) -> Self {
        Self {
            inner: F::new(simulator),
            config,
            write_latency_ms,
            read_latency_ms,
        }
    }
}

impl<F> ConformanceFixture for FaultInjectingWriteOnceSpaceFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
    F::Impl: Clone + 'static,
{
    type Env = Simulator;
    type Impl = FaultInjectingWriteOnceSpace<F::Impl, Uniform<u64>>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let backing_space = self.inner.create_impl();
        FaultInjectingWriteOnceSpace::new(
            backing_space,
            self.config.clone(),
            self.write_latency_ms,
            self.read_latency_ms,
            self.inner.get_env(),
        )
        .expect("Failed to create FaultInjectingWriteOnceSpace")
    }
}

impl<F> SimulatorFixture for FaultInjectingWriteOnceSpaceFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: WriteOnceSpace> + SimulatorFixture,
    F::Impl: Clone + 'static,
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    /// The scenario's config goes to the wrapped space fixture.
    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: F::try_new_with_config(simulator, config)?,
            config: FaultConfig {
                prob_lost: 0.0,
                prob_commit_then_error: 0.0,
                prob_error_then_commit: 0.0,
            },
            write_latency_ms: Uniform::new(0, 10).unwrap(),
            read_latency_ms: Uniform::new(0, 10).unwrap(),
        })
    }
}
