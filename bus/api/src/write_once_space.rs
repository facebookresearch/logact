/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Write-Once Address Space API
//!
//! Defines a trait for an address space where each address can only be written once.
//! Subsequent writes to the same address return an error.

use std::num::NonZeroU64;

use bytes::Bytes;
use thiserror::Error;

/// Error type for write-once address space operations
#[derive(Error, Debug)]
pub enum WriteOnceError {
    #[error("address already exists: {0}")]
    AddressAlreadyExists(u64),
    /// The write's outcome is unknown: the address may hold this write's value,
    /// another write's value, or no value. A caller that needs to know reads the
    /// address back and identifies its write by content.
    #[error("write outcome unknown at address {0}")]
    AmbiguousWrite(u64),
    #[error("timeout")]
    Timeout(#[source] anyhow::Error),
    #[error("backend unavailable")]
    BackendUnavailable(#[source] anyhow::Error),
    #[error("internal error")]
    InternalError(#[source] anyhow::Error),
}

/// Result type alias for write-once operations
pub type WriteOnceResult<T> = std::result::Result<T, WriteOnceError>;

/// A write-once address space where each address can only be written to once.
///
/// Implementations provide storage where:
/// - `write` succeeds only if the address is empty
/// - `write` fails with `AddressAlreadyExists` if the address has a value
/// - `read` returns the value at an address, or an error if the read fails
///
/// The `space_id` parameter allows a single implementation to handle multiple
/// logical spaces. Implementations route operations based on space_id.
pub trait WriteOnceSpace {
    /// Write a value to the given address within a space.
    ///
    /// Returns `Ok(())` if the write succeeds (address was empty).
    /// Returns `Err(WriteOnceError::AddressAlreadyExists)` if the address already has a value.
    fn write(
        &mut self,
        space_id: &str,
        address: u64,
        value: Bytes,
    ) -> impl std::future::Future<Output = WriteOnceResult<()>>;

    /// Read the value at the given address within a space.
    ///
    /// Returns `Ok(Some(value))` if the address has a value.
    /// Returns `Ok(None)` if the address is empty.
    /// Returns `Err` if the backend read fails.
    fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> impl std::future::Future<Output = WriteOnceResult<Option<Bytes>>>;

    /// The configured bound on the gap between the contiguous tail and the
    /// highest written address plus one. Writers sharing a space must respect
    /// this bound.
    fn window_size(&self) -> NonZeroU64;

    /// Returns the contiguous tail: the first unwritten address before which all
    /// addresses are written. The implementation can limit its scan to the
    /// last [`Self::window_size`] addresses.
    ///
    /// Expired entries count as unwritten. A window of 1 returns the highest
    /// surviving address plus one, or 0 if none survive; it does not recover an
    /// expired history's high-water mark. Larger windows can return a hole within
    /// the window, including one left by TTL expiry.
    ///
    /// This is not strongly consistent / linearizable; it only has to correspond
    /// to an unordered, non-atomic scan of the space that occurs within the
    /// linearization span.
    fn tail(&self, space_id: &str) -> impl std::future::Future<Output = WriteOnceResult<u64>>;
}
