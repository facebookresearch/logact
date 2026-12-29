/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#![allow(
    unused_imports,
    reason = "a sharded build keeps only some fixtures' tests, so the other fixtures' imports go unused"
)]

use agentbus_tests::fixtures::simtest::SimpleMemoryFixture;
use counter_suite::counter_sim_suite;
use logact_commit_service_tests::fixtures::InMemCommitServiceFixture;
use logact_commit_service_tests::fixtures::ObservableCommitServiceFixture;
use logact_commit_service_tests::fixtures::RandomRoutingCommitServiceFixture;

counter_sim_suite!();

counter_suite::commit_service_adapter_sim_suite!();
