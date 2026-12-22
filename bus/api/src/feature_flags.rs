/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Feature flags that components read through their [`Environment`](crate::Environment).

/// Feature flags for AgentBus and commit-service components.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeatureFlags {
    /// Serialize commit intentions per bus.
    pub enable_commit_buffering: bool,
    /// Retain storage metadata keys without a TTL. Enable only after the
    /// backend permits non-expiring metadata writes.
    pub enable_metadata_keys_without_ttl: bool,
    /// Give new writer fences a write cache instance of the server's configured
    /// type.
    pub enable_write_cache: bool,
}

impl Default for FeatureFlags {
    fn default() -> Self {
        Self {
            enable_commit_buffering: true,
            enable_metadata_keys_without_ttl: false,
            enable_write_cache: false,
        }
    }
}
