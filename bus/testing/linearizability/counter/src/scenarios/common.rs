/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(counter_common_list)]
mod defs {
    use std::rc::Rc;
    use std::time::Duration;

    use agentbus_api::AgentBusError;
    use agentbus_api::Environment;
    use agentbus_api::WriteOnceError;
    use agentbus_simulator::Simulator;
    use anyhow::Context as _;
    use anyhow::Result;
    use conformance::ConformanceFixture;
    use linearizability::history::OperationId;
    use linearizability::object::Client;
    use linearizability::object::LinearizabilityImplementation;
    use linearizability::object::LinearizableObject;
    use linearizability::object::run_linearizability_test;
    use logact_commit_service_tests::fixtures::DeciderPolicyFixture;

    use crate::commit_service::CommitServiceCounter;
    use crate::commit_service::run_counter_with_denials as execute_counter_with_denials;
    use crate::counter::CounterCommand;
    use crate::counter::CounterOperation;
    use crate::counter::CounterSpec;
    use crate::counter::CounterWorkload;
    use crate::fixtures::CommitServiceCounterTestFixture;

    async fn check_counter_linearizability<F>(
        fixture: &F,
        clients: usize,
        operations: usize,
    ) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        let workload = fixture
            .get_env()
            .with_rng(|rng| CounterWorkload::random(rng, clients, operations));
        run_linearizability_test(workload, Rc::new(fixture.create_impl())).await?;
        Ok(())
    }

    /// Fault-free, so every operation's output is checked.
    #[scenario(sim_only)]
    pub async fn run_counter_linearizability_3x8<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        check_counter_linearizability(fixture, 3, 8).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_counter_linearizability_2x2<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        check_counter_linearizability(fixture, 2, 2).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_counter_linearizability_4x5<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        check_counter_linearizability(fixture, 4, 5).await
    }

    #[scenario(
        sim_only,
        latency_ms = 65000,
        zipf = 1.2,
        loss = 0.05,
        retry,
        max_iterations = 4000000
    )]
    pub async fn run_counter_linearizability_3x100<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        check_counter_linearizability(fixture, 3, 100).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_counter_linearizability_10x3<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        check_counter_linearizability(fixture, 10, 3).await
    }

    async fn check_two_increments<F>(fixture: &F) -> Result<usize>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        run_linearizability_test(
            vec![Client::new("counter", vec![CounterOperation::Increment; 2])],
            Rc::new(fixture.create_impl()),
        )
        .await
    }

    #[scenario_for(
        counter_suite::fixtures::CommitServiceCounterFixture<
            logact_commit_service_tests::fixtures::InMemCommitServiceFixture
        >,
        suffix = inmem,
        sim_only,
        seed = 0
    )]
    pub async fn run_commit_service_two_increments<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = Simulator>,
        F::Impl: LinearizabilityImplementation,
        <F::Impl as LinearizabilityImplementation>::Object: LinearizableObject<Spec = CounterSpec>,
    {
        anyhow::ensure!(check_two_increments(fixture).await? == 2);
        Ok(())
    }

    #[scenario_for(
        counter_suite::fixtures::BuggyCommitServiceCounterFixture,
        suffix = buggy_commit_service_stale_position,
        sim_only,
        seed = 0
    )]
    pub async fn run_buggy_commit_service_is_caught<F>(fixture: &F) -> Result<()>
    where
        F: CommitServiceCounterTestFixture,
    {
        let counter = CommitServiceCounter::new(
            fixture.inner().create_impl(),
            "counter".to_owned(),
            fixture.inner().get_env(),
        );
        counter
            .execute_counter(CounterCommand::new(
                OperationId {
                    client: 0,
                    sequence: 0,
                },
                CounterOperation::Increment,
            ))
            .await?
            .context("counter should receive a response")?;
        let error = counter
            .execute_counter(CounterCommand::new(
                OperationId {
                    client: 0,
                    sequence: 1,
                },
                CounterOperation::Increment,
            ))
            .await
            .expect_err("adapter should reject the stale CommitService position");
        anyhow::ensure!(
            error.to_string().contains("does not match command"),
            "expected a stale counter response failure, got {error:#}"
        );
        Ok(())
    }

    #[scenario_for(
        counter_suite::fixtures::CommitServiceCounterFixture<
            logact_commit_service_tests::fixtures::ReplayCommitServiceFixture<
                agentbus_tests::fixtures::simtest::SimpleMemoryFixture,
                logact_commit_service_tests::fixtures::replay::SharedStorage,
            >
        >,
        suffix = replay_simple_memory,
        sim_only
    )]
    #[scenario_for(
        counter_suite::fixtures::CommitServiceCounterFixture<
            logact_commit_service_tests::fixtures::ReplayCommitServiceFixture<
                agentbus_tests::fixtures::simtest::FaultInjectingFixture<agentbus_tests::fixtures::simtest::SimpleMemoryFixture>,
                logact_commit_service_tests::fixtures::replay::SharedStorage,
            >
        >,
        suffix = replay_fault,
        sim_only
    )]
    pub async fn run_counter_with_denials<F>(fixture: &F) -> Result<()>
    where
        F: CommitServiceCounterTestFixture,
        F::Inner: DeciderPolicyFixture,
        <F::Inner as ConformanceFixture>::Impl: 'static,
    {
        execute_counter_with_denials(fixture.inner()).await
    }

    /// A fresh server refuses expired history even when the bus tail survives.
    #[scenario_for(
        counter_suite::fixtures::CommitServiceCounterFixture<
            logact_commit_service_tests::fixtures::ReplayCommitServiceFixture<
                agentbus_tests::SpaceInMemoryV2Windowed,
                logact_commit_service_tests::fixtures::SharedStorage,
            >
        >,
        suffix = replay_space_in_memory_retained_metadata,
        sim_only,
        ttl_ms = 2592000000
    )]
    pub async fn run_new_server_after_ttl_expiry<F>(fixture: &F) -> Result<()>
    where
        F: CommitServiceCounterTestFixture,
        <F::Inner as ConformanceFixture>::Impl: 'static,
    {
        let first = CommitServiceCounter::new(
            fixture.inner().create_impl(),
            "counter".to_owned(),
            fixture.inner().get_env(),
        );
        for sequence in 0..4 {
            first
                .execute_counter(CounterCommand::new(
                    OperationId {
                        client: 0,
                        sequence,
                    },
                    CounterOperation::Increment,
                ))
                .await?
                .context("counter should receive a response")?;
        }
        fixture
            .get_env()
            .sleep(Duration::from_secs(31 * 24 * 60 * 60))
            .await;
        let fresh = CommitServiceCounter::new(
            fixture.inner().create_impl(),
            "counter".to_owned(),
            fixture.inner().get_env(),
        );
        let error = fresh
            .execute_counter(CounterCommand::new(
                OperationId {
                    client: 1,
                    sequence: 0,
                },
                CounterOperation::Increment,
            ))
            .await
            .expect_err("a new server must reject expired history");
        assert!(
            error.chain().any(|cause| matches!(
                cause.downcast_ref::<AgentBusError>(),
                Some(AgentBusError::PositionNotFound(expired))
                    if matches!(expired.downcast_ref::<WriteOnceError>(), Some(WriteOnceError::DataExpired(0)))
            )),
            "expected expired data at address 0, got {error:#}"
        );
        Ok(())
    }
}
pub use defs::*;
