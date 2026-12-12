/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Conditional Write Space API
//!
//! A versioned address space with conditional write (compare-and-swap) semantics.
//! Each successful write gives an address a new version that differs from every
//! earlier version at that address. Versions are opaque: callers compare them
//! only for equality.

use std::num::NonZeroU64;

use bytes::Bytes;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ConditionalWriteError {
    #[error("transaction conflict")]
    TransactionConflict(#[source] anyhow::Error),
    #[error("timeout")]
    Timeout(#[source] anyhow::Error),
    #[error("backend unavailable")]
    BackendUnavailable(#[source] anyhow::Error),
    #[error("internal error")]
    InternalError(#[source] anyhow::Error),
}

pub type ConditionalWriteResult<T> = std::result::Result<T, ConditionalWriteError>;

/// Opaque version token returned by read, passed back on write.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Version(pub Bytes);

/// A versioned value stored at an address in a `ConditionalWriteSpace`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct VersionedValue {
    pub version: Version,
    pub value: Bytes,
}

/// A versioned address space with conditional write (compare-and-swap) semantics.
pub trait ConditionalWriteSpace {
    /// Conditionally write a value to the given address within a space.
    ///
    /// Succeeds only if the current version at `address` matches
    /// `expected_version`, returning the new version. Use `None` to write to an
    /// empty address. Returns `None` on version mismatch; the existing value is
    /// unchanged.
    fn write(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> impl std::future::Future<Output = ConditionalWriteResult<Option<Version>>>;

    /// Read the versioned value at the given address within a space.
    ///
    /// Returns `Some(VersionedValue)` if the address has been written, `None` if empty.
    fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> impl std::future::Future<Output = ConditionalWriteResult<Option<VersionedValue>>>;

    /// The configured bound on the gap between the contiguous tail and the
    /// highest written address plus one. Writers sharing a space must respect
    /// this bound.
    fn window_size(&self) -> NonZeroU64;

    /// Return the contiguous tail, as in [`WriteOnceSpace::tail`](crate::WriteOnceSpace::tail).
    fn tail(
        &self,
        space_id: &str,
    ) -> impl std::future::Future<Output = ConditionalWriteResult<u64>>;
}

/// Opaque version token for a space's fence slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FenceVersion(pub Version);

/// A space's fence slot as read or written. `write_fenced` checks only
/// `version`; `value` is what the slot held at that version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteFence {
    pub version: FenceVersion,
    pub value: Bytes,
}

/// The outcome of [`FencedConditionalWriteSpace::write_fenced`]. A rejected
/// write changes neither the address nor the fence slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FencedWriteOutcome {
    /// The write applied, and the address now holds this version.
    Written(Version),
    /// The fence slot does not hold the given fence.
    FenceMismatch,
    /// The fence slot holds the given fence, but the address is not at the
    /// expected version.
    AddressConflict,
}

/// Conditional writes that atomically validate a leadership fence.
///
/// Each space has one fence slot stored beside its addresses, on the same shard
/// or partition. The slot is invisible to `read`, `write` and `tail`, and data
/// written by `write_fenced` is indistinguishable from data written by `write`,
/// so fenced writers share spaces with plain readers and writers.
///
/// A slot's versions never repeat, even after storage expires the slot, so a
/// version identifies one write of the fence. Where storage expires entries,
/// the slot expires like any other entry, a TTL after the fence was written,
/// even while writers are using it. Fenced writes after that are rejected
/// until a writer writes the fence again.
///
/// Reading the fence and then calling `write` is insufficient: leadership can
/// change between those two operations. Implementations must check the fence
/// and write the data in a single atomic operation.
pub trait FencedConditionalWriteSpace: ConditionalWriteSpace {
    /// Read the space's fence slot.
    fn read_fence(
        &self,
        space_id: &str,
    ) -> impl std::future::Future<Output = ConditionalWriteResult<Option<WriteFence>>>;

    /// Conditionally write the space's fence slot, with the semantics of
    /// [`ConditionalWriteSpace::write`]. Returns the new fence, whose version
    /// can be used by `write_fenced`.
    fn write_fence(
        &mut self,
        space_id: &str,
        expected_version: Option<FenceVersion>,
        value: Bytes,
    ) -> impl std::future::Future<Output = ConditionalWriteResult<Option<WriteFence>>>;

    /// [`ConditionalWriteSpace::write`], but only while the fence slot is still
    /// at `fence_version`. Returns [`FencedWriteOutcome::FenceMismatch`] if the
    /// slot isn't, even if the address doesn't match either, and
    /// [`FencedWriteOutcome::AddressConflict`] if only the address doesn't.
    ///
    /// Backends that can't tell which check failed find out by reading the
    /// slot after the write is rejected. If the fence changes before that
    /// read, they report `FenceMismatch` even though the address rejected the
    /// write; callers handle that like any lost fence. They never report
    /// `AddressConflict` when the fence rejected the write, because a fence
    /// version is never reused.
    fn write_fenced(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
        fence_version: &FenceVersion,
    ) -> impl std::future::Future<Output = ConditionalWriteResult<FencedWriteOutcome>>;
}
