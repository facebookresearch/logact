/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Test fixtures for different AgentBus implementations

use std::num::NonZeroUsize;
use std::rc::Rc;
use std::time::Duration;

use agentbus_api::ExtremelyUnsafeNoOpGate;
use agentbus_api::InMemoryMetrics;
use agentbus_api::NoopLogger;
use agentbus_api::Observability;
use agentbus_simple::InMemoryAgentBus;
use agentbus_writeonce::ObservableWriteOnceSpace;
use agentbus_writeonce::WindowedSequencer;
use agentbus_writeonce::WriteOnceAgentBusV2;
use anyhow::Result;
use channeled_svc_agentbus::ChanneledAgentBus as ChanneledSvcAgentBus;
use conformance::ConformanceFixture;
use conformance::TestConfig;

use super::SimulatorFixture;
use super::TailWindowFixture;
use super::WriteOnceAgentBusV2GenericFixture;
use crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture;
use crate::impls::chained_agentbus::ChainedAgentBus;
use crate::impls::chained_agentbus::ChainedMode;
use crate::impls::latency_wrapper::LatencyWrapper;
use crate::impls::retrying_agentbus::RetryingAgentBus;
use crate::simulator::Simulator;
use crate::write_cache::fixtures::MemoryCacheFixture;
use crate::write_once_space::fixtures::FencedWriteOnceSpaceFixture;
use crate::write_once_space::fixtures::HybridWriteOnceSpaceFixture;
use crate::write_once_space::fixtures::simtest::CachingWriteOnceSpaceFixture;
use crate::write_once_space::fixtures::simtest::ChanneledWriteOnceSpaceFixture;
use crate::write_once_space::fixtures::simtest::InMemoryWriteOnceSpaceFixture;
use crate::write_once_space::fixtures::simtest::SpaceProductionShape;

/// A write-once AgentBus over in-memory storage, with an explicit cache capacity.
/// Instances created by the fixture have independent caches and share storage
/// and operation metrics. Cloning a bus shares its cache.
pub struct InMemoryWriteOnceAgentBusFixture<const CACHE_CAPACITY: usize> {
    space_fixture: InMemoryWriteOnceSpaceFixture,
    metrics: Rc<InMemoryMetrics>,
}

impl<const CACHE_CAPACITY: usize> InMemoryWriteOnceAgentBusFixture<CACHE_CAPACITY> {
    pub fn metrics(&self) -> &InMemoryMetrics {
        &self.metrics
    }
}

impl<const CACHE_CAPACITY: usize> ConformanceFixture
    for InMemoryWriteOnceAgentBusFixture<CACHE_CAPACITY>
{
    type Env = Simulator;
    type Impl = WriteOnceAgentBusV2<
        ObservableWriteOnceSpace<
            <InMemoryWriteOnceSpaceFixture as ConformanceFixture>::Impl,
            Simulator,
        >,
        Simulator,
        WindowedSequencer,
    >;

    fn get_env(&self) -> Rc<Self::Env> {
        self.space_fixture.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        let environment = self.get_env();
        let space = ObservableWriteOnceSpace::new(
            self.space_fixture.create_impl(),
            Observability {
                metrics: self.metrics.clone(),
                logger: Rc::new(NoopLogger),
                environment: environment.clone(),
            },
        );
        WriteOnceAgentBusV2::new_with_cache_capacity(
            space,
            environment,
            NonZeroUsize::new(CACHE_CAPACITY).expect("cache capacity must be nonzero"),
        )
    }
}

impl<const CACHE_CAPACITY: usize> SimulatorFixture
    for InMemoryWriteOnceAgentBusFixture<CACHE_CAPACITY>
{
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            space_fixture: InMemoryWriteOnceSpaceFixture::try_new_with_config(simulator, config)?,
            metrics: Rc::new(InMemoryMetrics::new()),
        })
    }
}

/// The bottom-most AgentBus a simulator fixture builds: `bus` behind the
/// simulator's injected latency and, with `retry`, retried reads.
type Backend<B> = RetryingAgentBus<LatencyWrapper<B>, Simulator>;

fn backend<B>(bus: B, env: &Rc<Simulator>, config: &TestConfig) -> Backend<B> {
    RetryingAgentBus::new(
        LatencyWrapper::new(bus, env.clone()),
        env.clone(),
        config.retry_config(),
    )
}

/// Fixture for testing InMemoryAgentBus
/// Owns an InMemoryAgentBus instance that can be cloned to share state
pub struct SimpleMemoryFixture {
    agentbus: Backend<InMemoryAgentBus<Simulator>>,
    env: Rc<Simulator>,
}

impl ConformanceFixture for SimpleMemoryFixture {
    type Env = Simulator;
    type Impl = Backend<InMemoryAgentBus<Simulator>>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.env.clone()
    }

    fn create_impl(&self) -> Self::Impl {
        // self.agentbus owns an Rc to the backend state; the Rc is cloned here.
        self.agentbus.clone()
    }
}

fn in_memory_agentbus(env: Rc<Simulator>, ttl: Option<Duration>) -> InMemoryAgentBus<Simulator> {
    match ttl {
        Some(ttl) => InMemoryAgentBus::with_ttl(env, ttl),
        None => InMemoryAgentBus::new(env),
    }
}

impl SimulatorFixture for SimpleMemoryFixture {
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let env = Rc::new(simulator);
        Ok(Self {
            agentbus: backend(in_memory_agentbus(env.clone(), config.ttl), &env, config),
            env,
        })
    }
}

impl TailWindowFixture for SimpleMemoryFixture {}

/// Runs each of another AgentBus fixture's buses behind its own
/// `channeled_svc` `ChanneledAgentBus`, as each production server does.
pub struct ChanneledSvcFixture<F> {
    inner: F,
}

impl<F> ConformanceFixture for ChanneledSvcFixture<F>
where
    F: ConformanceFixture<Env = Simulator, Impl: agentbus_api::AgentBus + 'static>,
{
    type Env = Simulator;
    type Impl = ChanneledSvcAgentBus;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        ChanneledSvcAgentBus::spawn_on(
            self.inner.get_env(),
            self.inner.create_impl(),
            ExtremelyUnsafeNoOpGate,
        )
    }
}

impl<F> SimulatorFixture for ChanneledSvcFixture<F>
where
    F: SimulatorFixture
        + ConformanceFixture<Env = Simulator, Impl: agentbus_api::AgentBus + 'static>,
{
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

impl<F> TailWindowFixture for ChanneledSvcFixture<F>
where
    F: TailWindowFixture<Env = Simulator>,
{
    fn tail_window_size(&self) -> u64 {
        self.inner.tail_window_size()
    }
}

/// Generic fixture for testing ChainedAgentBus with configurable mode
pub struct ChainedAgentBusGenericFixture<const MODE: u8> {
    agentbus: Backend<ChainedAgentBus>,
    env: Rc<Simulator>,
}

impl<const MODE: u8> ConformanceFixture for ChainedAgentBusGenericFixture<MODE> {
    type Env = Simulator;
    type Impl = Backend<ChainedAgentBus>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.env.clone()
    }

    fn create_impl(&self) -> Self::Impl {
        self.agentbus.clone()
    }
}

impl<const MODE: u8> SimulatorFixture for ChainedAgentBusGenericFixture<MODE> {
    fn new(simulator: Simulator) -> Self {
        Self::try_new_with_config(simulator, &TestConfig::default())
            .expect("the default config should be valid")
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        let mode = match MODE {
            0 => ChainedMode::Correct,
            1 => ChainedMode::BuggyPoll,
            _ => panic!("Invalid mode"),
        };
        let env = Rc::new(simulator);
        Ok(Self {
            agentbus: backend(
                ChainedAgentBus::new(env.clone(), mode, config.ttl),
                &env,
                config,
            ),
            env,
        })
    }
}

impl<const MODE: u8> TailWindowFixture for ChainedAgentBusGenericFixture<MODE> {}

/// Correct chain replication mode
pub type ChainedAgentBusFixture = ChainedAgentBusGenericFixture<0>;

/// Buggy poll mode for linearizability checker testing
pub type ChainedAgentBusBuggyPollFixture = ChainedAgentBusGenericFixture<1>;

// Fixture aliases, so registry entries and scenario pins stay readable.
pub type BusSimpleMemory = SimpleMemoryFixture;
pub type BusChanneledSvc = ChanneledSvcFixture<SimpleMemoryFixture>;
pub type BusChained = ChainedAgentBusFixture;

/// The AgentBus each production server builds over durable storage, modeled
/// with an in-memory conditional-write space: a `channeled_svc`
/// `ChanneledAgentBus` over `WriteOnceAgentBusV2` with `WindowedSequencer` over a [`SpaceProductionShape`]. Each `create_impl` is a
/// separate server's stack; only the space is shared. Latency is injected at the
/// space, and `retry` retries above the adapter. The observability wrappers
/// production adds are left out.
pub type BusProductionShape =
    ChanneledSvcFixture<WriteOnceAgentBusV2GenericFixture<SpaceProductionShape, WindowedSequencer>>;
pub type SpaceInMemoryV2 = WriteOnceAgentBusV2GenericFixture<InMemoryWriteOnceSpaceFixture>;
pub type SpaceCachingV2 =
    WriteOnceAgentBusV2GenericFixture<CachingWriteOnceSpaceFixture<InMemoryWriteOnceSpaceFixture>>;
pub type SpaceChanneledV2 = WriteOnceAgentBusV2GenericFixture<ChanneledWriteOnceSpaceFixture>;
pub type SpaceInMemoryV2Windowed =
    WriteOnceAgentBusV2GenericFixture<InMemoryWriteOnceSpaceFixture, WindowedSequencer>;
pub type SpaceCachingV2Windowed = WriteOnceAgentBusV2GenericFixture<
    CachingWriteOnceSpaceFixture<InMemoryWriteOnceSpaceFixture>,
    WindowedSequencer,
>;
pub type SpaceChanneledV2Windowed =
    WriteOnceAgentBusV2GenericFixture<ChanneledWriteOnceSpaceFixture, WindowedSequencer>;

/// Write-once buses over fenced conditional storage, with durable test outcomes.
pub type SpaceFencedV2 = WriteOnceAgentBusV2GenericFixture<
    FencedWriteOnceSpaceFixture<MemoryCacheFixture<InMemoryConditionalWriteSpaceFixture>>,
>;
pub type SpaceFencedV2Windowed = WriteOnceAgentBusV2GenericFixture<
    FencedWriteOnceSpaceFixture<MemoryCacheFixture<InMemoryConditionalWriteSpaceFixture>>,
    WindowedSequencer,
>;

/// Write-once buses whose clients alternate between fenced and plain writers
/// over shared conditional storage.
pub type SpaceHybridV2 = WriteOnceAgentBusV2GenericFixture<
    HybridWriteOnceSpaceFixture<InMemoryConditionalWriteSpaceFixture>,
>;
pub type SpaceHybridV2Windowed = WriteOnceAgentBusV2GenericFixture<
    HybridWriteOnceSpaceFixture<InMemoryConditionalWriteSpaceFixture>,
    WindowedSequencer,
>;
