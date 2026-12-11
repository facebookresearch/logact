/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_simulator::Simulator;
use anyhow::Result;
use conformance::ConformanceFixture;
use conformance::SimulatorFixture;
use conformance::TestConfig;
use logact_commit_service_tests::fixtures::BuggyStalePositionCommitServiceFixture;
use logact_commit_service_tests::fixtures::CommitServiceTestFixture;

use crate::commit_service::CommitServiceCounterImplementation;

pub struct CommitServiceCounterFixture<F> {
    inner: Rc<F>,
}

impl<F: SimulatorFixture> SimulatorFixture for CommitServiceCounterFixture<F> {
    fn new(simulator: Simulator) -> Self {
        Self {
            inner: Rc::new(F::new(simulator)),
        }
    }

    fn try_new_with_config(simulator: Simulator, config: &TestConfig) -> Result<Self> {
        Ok(Self {
            inner: Rc::new(F::try_new_with_config(simulator, config)?),
        })
    }
}

pub trait CommitServiceCounterTestFixture: ConformanceFixture<Env = Simulator> {
    type Inner: CommitServiceTestFixture<Env = Simulator>;

    fn inner(&self) -> Rc<Self::Inner>;
}

impl<F> CommitServiceCounterTestFixture for CommitServiceCounterFixture<F>
where
    F: CommitServiceTestFixture<Env = Simulator>,
    F::Impl: 'static,
{
    type Inner = F;

    fn inner(&self) -> Rc<Self::Inner> {
        self.inner.clone()
    }
}

impl<F> ConformanceFixture for CommitServiceCounterFixture<F>
where
    F: CommitServiceTestFixture<Env = Simulator>,
    F::Impl: 'static,
{
    type Env = Simulator;
    type Impl = CommitServiceCounterImplementation<F>;

    fn get_env(&self) -> Rc<Self::Env> {
        self.inner.get_env()
    }

    fn create_impl(&self) -> Self::Impl {
        CommitServiceCounterImplementation::new(self.inner.clone())
    }
}

pub type BuggyCommitServiceCounterFixture =
    CommitServiceCounterFixture<BuggyStalePositionCommitServiceFixture>;
