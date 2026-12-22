/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! AgentBus API - Core traits and interfaces
//!
//! This crate defines the fundamental traits and types for AgentBus:
//! - `AgentBus` trait: The main interface for AgentBus implementations
//! - `Environment` trait: Clock and randomness abstraction for testing

pub mod agent_bus_id;
pub mod any_helpers;
pub mod conditional_write_space;
pub mod eligibility;
pub mod environment;
pub mod feature_flags;
pub mod helpers;
pub mod logger;
pub mod metrics;
pub mod observe;
pub mod payload_types;
pub mod request_context;
pub mod retry;
pub mod traits;
pub mod ttl;
pub mod validation;
pub mod voter;
pub mod write_cache;
pub mod write_once_space;

// Re-export commonly used items
// Re-export proto types for convenience
pub use agent_bus_id::AgentBusId;
pub use agent_bus_proto_rust::agent_bus::*;
pub use any_helpers::pack_any;
pub use any_helpers::unpack_any;
pub use conditional_write_space::ConditionalWriteError;
pub use conditional_write_space::ConditionalWriteResult;
pub use conditional_write_space::ConditionalWriteSpace;
pub use conditional_write_space::FenceVersion;
pub use conditional_write_space::FencedConditionalWriteSpace;
pub use conditional_write_space::FencedWriteOutcome;
pub use conditional_write_space::Version;
pub use conditional_write_space::VersionedValue;
pub use conditional_write_space::WriteFence;
pub use eligibility::CachingRequestGate;
pub use eligibility::EligibilityError;
pub use eligibility::EligibilityGate;
pub use eligibility::RefreshPolicy;
pub use environment::Clock;
pub use environment::Environment;
pub use environment::MonotonicInstant;
pub use environment::RealEnvironment;
pub use environment::UnsafeWallTime;
pub use feature_flags::FeatureFlags;
pub use helpers::ParsedEntry;
pub use helpers::get_payload_type;
pub use helpers::is_known;
pub use helpers::parse_entry;
pub use helpers::payload_matches_filter;
pub use helpers::read_range;
pub use logger::AgentbusLogger;
pub use logger::InMemoryLogger;
pub use logger::LogFieldValue;
pub use logger::LogRow;
pub use logger::NoopLogger;
pub use metrics::AgentBusMetrics;
pub use metrics::InMemoryMetrics;
pub use metrics::NoopMetrics;
pub use metrics::PrefixedMetrics;
pub use observe::Observability;
pub use observe::Observed;
pub use observe::ObservedCall;
pub use payload_types::PayloadType;
pub use request_context::AuthorizationError;
pub use request_context::ExtremelyUnsafeNoOpGate;
pub use request_context::RequestContext;
pub use request_context::RequestGate;
pub use retry::RetryConfig;
pub use retry::RetryDecision;
pub use retry::RetryFailure;
pub use retry::retry;
pub use traits::AgentBus;
pub use traits::AgentBusError;
pub use traits::BusResult;
pub use ttl::TtlCheck;
pub use ttl::WallClockTtl;
pub use validation::validate_bus_id;
pub use validation::validate_bus_id_string;
pub use voter::Voter;
pub use voter::VoterContext;
pub use write_cache::FencedSpaceId;
pub use write_cache::WriteCache;
pub use write_cache::WriteCacheError;
pub use write_cache::WriteCacheId;
pub use write_cache::WriteCacheResult;
pub use write_once_space::Tail;
pub use write_once_space::WriteOnceError;
pub use write_once_space::WriteOnceResult;
pub use write_once_space::WriteOnceSpace;
