/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Shared building blocks for the LogAct commit service: engine-state storage,
//! decider transitions, policy batches, and voter applicators.

pub mod applicator;
mod caching_storage;
pub mod decider_transitions;
pub mod engine_state;
pub mod observable_applicator;
pub mod observable_storage;
mod policy;
pub mod retrying_storage;
pub mod scoped_storage;
pub mod state_machine_spec;
pub mod stateless_voter_adapter;
pub mod storage;
pub mod voter_factory;

pub use agentbus_api::Observability;
pub use agentbus_api::RetryConfig;
pub use applicator::Applicator;
pub use applicator::ApplyError;
pub use applicator::DeprecatedOperationKind;
pub use applicator::MalformedPolicyBatchKind;
pub use caching_storage::CachingStorage;
pub use caching_storage::CachingStorageConfig;
pub use decider_transitions::ProposalOutcome;
pub use decider_transitions::abort_payload;
pub use decider_transitions::forced_abort;
pub use decider_transitions::outcome_for;
pub use engine_state::ENGINE_STORAGE_PREFIX;
pub use engine_state::PerBusEngineState;
pub use engine_state::VersionedDecider;
pub use engine_state::engine_state_key;
pub use engine_state::load_decider_spec_from_state;
pub use engine_state::state_voter_configs;
// The policy contract lives in the `api` crate (bus-agnostic); re-exported here so
// existing `logact_commit_service_common_engine::` paths keep resolving.
pub use logact_commit_service_api::Policy;
pub use logact_commit_service_api::PolicyProvider;
pub use logact_commit_service_api::PolicyState;
pub use logact_commit_service_api::VersionedPolicy;
pub use logact_commit_service_api::VersionedPolicyState;
pub use logact_commit_service_static_config::StaticConfigPolicyProvider;
pub use observable_applicator::ObservableApplicator;
pub use observable_storage::ObservableStorage;
pub use observable_storage::storage_error_code;
pub use observable_storage::storage_error_message;
pub use policy::apply_policy_entry;
pub use policy::installed_policy;
pub use policy::plan as plan_policy_batch;
pub use policy::policy_batch_payload;
pub use policy::policy_constraint_failure;
pub use retrying_storage::RetryingStorage;
pub use scoped_storage::ScopedStorage;
pub use state_machine_spec::StateMachineSpec;
pub use stateless_voter_adapter::ImmutableVoter;
pub use stateless_voter_adapter::StatelessVoterAdapter;
pub use storage::InMemoryStorage;
pub use storage::Storage;
pub use storage::StorageError;
pub use storage::StorageResult;
pub use voter_factory::DelegatingVoterFactory;
pub use voter_factory::LlmVoterFactory;
pub use voter_factory::RuleBasedVoterFactory;
pub use voter_factory::VoterFactory;
pub use voter_factory::validate_voter_configs;
