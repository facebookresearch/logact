/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The concrete `CommitSvc` implementations the conformance suite runs against.
//!
//! `ReplayCommitService` runs over the AgentBus sim matrix once per checkpoint
//! store, reusing agentbus's `agentbus_fixtures!` registry (with a forwarded
//! callback) so the matrix stays in one place, and once more with a lease-based
//! policy provider. Channeled, random-routing and observable stacks
//! wrap replay services over the simple in-memory bus. The standalone
//! `InMemCommitService` runs as a single fixture. The local gRPC and SQLite stack
//! runs in the integration suite. `define_driver!` calls
//! `commit_service_fixtures!` with a per-fixture callback.

/// Registry of all `CommitSvc` fixtures under test. Invoked by the generated suite
/// entry with a per-fixture callback (`$cb`).
#[macro_export]
macro_rules! commit_service_fixtures {
    ($cb:path $(, $ctx:tt)?) => {
        $cb!([
            $crate::fixtures::GrpcCommitServiceFixture,
            grpc_sqlite,
            integration
        ] $(, $ctx)?);
        // The commit service as production builds it.
        $cb!([$crate::fixtures::CommitServiceProductionShape, production_shape, sim] $(, $ctx)?);
        // The `channeled_svc` frontend over the simple in-memory bus, and in the
        // production topology with the bus behind its own `channeled_svc` channel.
        $cb!(
            [
                $crate::fixtures::ChanneledSvcCommitServiceFixture<$crate::fixtures::ReplayCommitServiceFixture<FaultInjectingFixture<SimpleMemoryFixture>, $crate::fixtures::SharedStorage>>,
                channeled_svc_replay_simple_memory,
                sim
            ]
            $(, $ctx)?
        );
        $cb!(
            [
                $crate::fixtures::ChanneledSvcCommitServiceFixture<$crate::fixtures::ReplayCommitServiceFixture<agentbus_tests::fixtures::simtest::BusChanneledSvc, $crate::fixtures::SharedStorage>>,
                channeled_svc_replay_channeled_svc_bus,
                sim
            ]
            $(, $ctx)?
        );
        // Replay behind the `channeled_svc` frontend, with shared checkpoint
        // storage, over the same two buses.
        $cb!(
            [
                $crate::fixtures::ChanneledSvcCommitServiceFixture<$crate::fixtures::ReplayCommitServiceFixture<FaultInjectingFixture<SimpleMemoryFixture>, $crate::fixtures::replay::SharedStorage>>,
                channeled_svc_replay_shared_simple_memory,
                sim
            ]
            $(, $ctx)?
        );
        $cb!(
            [
                $crate::fixtures::ChanneledSvcCommitServiceFixture<$crate::fixtures::ReplayCommitServiceFixture<agentbus_tests::fixtures::simtest::BusChanneledSvc, $crate::fixtures::replay::SharedStorage>>,
                channeled_svc_replay_shared_channeled_svc_bus,
                sim
            ]
            $(, $ctx)?
        );
        // Observability decorator over a single replay service and over a router.
        $cb!(
            [
                ObservableCommitServiceFixture<$crate::fixtures::ReplayCommitServiceFixture<FaultInjectingFixture<SimpleMemoryFixture>, $crate::fixtures::SharedStorage>>,
                observable_replay_simple_memory,
                sim
            ]
            $(, $ctx)?
        );
        $cb!(
            [
                ObservableCommitServiceFixture<RandomRoutingCommitServiceFixture<SimpleMemoryFixture>>,
                observable_random_routing,
                sim
            ]
            $(, $ctx)?
        );
        // Router over several replay replicas (one shared bus, checkpoint
        // storage and policy register), dispatching each request to a
        // randomly-picked one.
        $cb!([RandomRoutingCommitServiceFixture<SimpleMemoryFixture>, random_routing, sim] $(, $ctx)?);
        $cb!([$crate::fixtures::RandomRoutingCommitServiceFixture<agentbus_tests::fixtures::simtest::SpaceFencedV2Windowed>, random_routing_fenced, sim] $(, $ctx)?);
        $cb!([$crate::fixtures::RandomRoutingCommitServiceFixture<agentbus_tests::fixtures::simtest::SpaceHybridV2Windowed>, random_routing_hybrid, sim] $(, $ctx)?);
        $cb!(
            [
                RandomRoutingCommitServiceFixture<FaultInjectingFixture<SimpleMemoryFixture>>,
                random_routing_fault,
                sim
            ]
            $(, $ctx)?
        );
        // Standalone in-memory implementation with its own local bus.
        $cb!([InMemCommitServiceFixture, inmem, sim] $(, $ctx)?);
        // Replay-based implementations over every AgentBus backend, one per
        // checkpoint store. Without storage, every load replays from 0.
        agentbus_tests::agentbus_fixtures!(
            $crate::cs_replay_bus_bridge,
            ($crate::fixtures::replay::NoStore, nostorage, $cb $(, $ctx)?)
        );
        agentbus_tests::agentbus_fixtures!(
            $crate::cs_replay_bus_bridge,
            ($crate::fixtures::replay::LocalCheckpoints, independent, $cb $(, $ctx)?)
        );
        agentbus_tests::agentbus_fixtures!(
            $crate::cs_replay_bus_bridge,
            ($crate::fixtures::replay::IndependentStorage, independent_storage, $cb $(, $ctx)?)
        );
        agentbus_tests::agentbus_fixtures!(
            $crate::cs_replay_bus_bridge,
            ($crate::fixtures::replay::SharedStorage, shared, $cb $(, $ctx)?)
        );
        agentbus_tests::agentbus_fixtures!(
            $crate::cs_replay_bus_bridge,
            ($crate::fixtures::replay::BackgroundSharedStorage, shared_background, $cb $(, $ctx)?)
        );
        // Replay servers with a lease-based policy reader cache over every
        // AgentBus backend.
        agentbus_tests::agentbus_fixtures!($crate::cs_lease_bus_bridge, ($cb $(, $ctx)?));
        $cb!([
            $crate::fixtures::InMemCommitServiceFixture<$crate::fixtures::LeaseBasedTestPolicyProvider>,
            lease_inmem,
            sim
        ] $(, $ctx)?);
        $cb!([
            $crate::fixtures::RandomRoutingCommitServiceFixture<
                SimpleMemoryFixture,
                $crate::fixtures::LeaseBasedTestPolicyProvider
            >,
            lease_random_routing,
            sim
        ] $(, $ctx)?);
        $cb!([
            $crate::fixtures::RandomRoutingCommitServiceFixture<
                FaultInjectingFixture<SimpleMemoryFixture>,
                $crate::fixtures::LeaseBasedTestPolicyProvider
            >,
            lease_random_routing_fault,
            sim
        ] $(, $ctx)?);
    };
}

/// Bridge: turn one AgentBus *sim* fixture (with its suffix) into a
/// `ReplayCommitServiceFixture` with checkpoint store `$store`, prefixing its
/// suffix with `$prefix`, and invoke the forwarded `$cb`. The AgentBus
/// registry's `integration` entries are skipped — commit_service bridges the
/// simulator buses only.
#[macro_export]
macro_rules! cs_replay_bus_bridge {
    ([$bus:ty, $sfx:ident, sim], ($store:ty, $prefix:ident, $cb:path $(, $ctx:tt)?)) => {
        paste::paste! {
            $cb!([$crate::fixtures::ReplayCommitServiceFixture<$bus, $store>, [<$prefix _ $sfx>], sim] $(, $ctx)?);
        }
    };
    ([$bus:ty, $sfx:ident, integration], ($store:ty, $prefix:ident, $cb:path $(, $ctx:tt)?)) => {};
}

/// Bridge: like `cs_replay_bus_bridge` over shared checkpoint storage, with
/// independent lease-based policy reader caches.
#[macro_export]
macro_rules! cs_lease_bus_bridge {
    ([$bus:ty, $sfx:ident, sim], ($cb:path $(, $ctx:tt)?)) => {
        paste::paste! {
            $cb!([
                $crate::fixtures::ReplayCommitServiceFixture<
                    $bus,
                    $crate::fixtures::SharedStorage,
                    $crate::fixtures::LeaseBasedTestPolicyProvider
                >,
                [<lease_ $sfx>],
                sim
            ] $(, $ctx)?);
        }
    };
    ([$bus:ty, $sfx:ident, integration], ($cb:path $(, $ctx:tt)?)) => {};
}
