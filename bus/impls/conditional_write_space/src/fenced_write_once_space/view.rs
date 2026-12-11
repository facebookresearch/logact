/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;

use super::map_error;

/// Maps errors from the fenced write of the caller's value. A conflict becomes
/// `AmbiguousWrite`: the backend client may have retried internally, and an
/// earlier attempt may have committed.
fn map_write_error(error: ConditionalWriteError, address: u64) -> WriteOnceError {
    match error {
        ConditionalWriteError::TransactionConflict(_) => WriteOnceError::AmbiguousWrite(address),
        error => map_error(error),
    }
}

pub(super) enum InstalledView<C> {
    View(View<C>),
    OwnedView(OwnedView<C>),
}

impl<C: FencedConditionalWriteSpace + Clone> InstalledView<C> {
    pub(super) fn as_view(&self) -> View<C> {
        match self {
            Self::View(view) => view.clone(),
            Self::OwnedView(view) => view.as_view(),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::View(view) => view.version(),
            Self::OwnedView(view) => view.version(),
        }
    }
}

pub(super) enum ViewOutcome<T> {
    Success(T),
    Fenced,
}

#[derive(Clone)]
pub(super) struct OwnedView<C> {
    space_id: Rc<str>,
    backing_cws: Rc<C>,
    fence_version: FenceVersion,
}

impl<C: FencedConditionalWriteSpace + Clone> OwnedView<C> {
    /// Constructed after successfully installing the writer's fence.
    pub(super) fn new(backing_cws: C, space_id: Rc<str>, fence_version: FenceVersion) -> Self {
        Self {
            backing_cws: Rc::new(backing_cws),
            space_id,
            fence_version,
        }
    }

    pub(super) fn as_view(&self) -> View<C> {
        View::new(
            self.backing_cws.clone(),
            self.space_id.clone(),
            self.fence_version.clone(),
        )
    }

    pub(super) fn version(&self) -> &FenceVersion {
        &self.fence_version
    }

    pub(super) async fn write(
        &self,
        address: u64,
        value: Bytes,
    ) -> WriteOnceResult<ViewOutcome<()>> {
        let outcome = self
            .backing_cws
            .as_ref()
            .clone()
            .write_fenced(&self.space_id, address, None, value, &self.fence_version)
            .await
            .map_err(|error| map_write_error(error, address))?;
        match outcome {
            FencedWriteOutcome::Written(_) => Ok(ViewOutcome::Success(())),
            FencedWriteOutcome::FenceMismatch => Ok(ViewOutcome::Fenced),
            FencedWriteOutcome::AddressConflict => {
                Err(WriteOnceError::AddressAlreadyExists(address))
            }
        }
    }
}

/// A view identified by an observed or locally installed fence version.
#[derive(Clone)]
pub(super) struct View<C> {
    space_id: Rc<str>,
    backing_cws: Rc<C>,
    fence_version: FenceVersion,
}

impl<C: FencedConditionalWriteSpace> View<C> {
    pub(super) fn new(backing_cws: Rc<C>, space_id: Rc<str>, fence_version: FenceVersion) -> Self {
        Self {
            backing_cws,
            space_id,
            fence_version,
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        &self.fence_version
    }

    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<ViewOutcome<Option<Bytes>>> {
        self.query(async |backing_cws| {
            backing_cws
                .read(&self.space_id, address)
                .await
                .map(|stored| stored.map(|entry| entry.value))
        })
        .await
    }

    pub(super) async fn tail(&self, window_size: u64) -> WriteOnceResult<ViewOutcome<u64>> {
        self.query(async |backing_cws| backing_cws.tail(&self.space_id, window_size).await)
            .await
    }

    async fn query<T>(
        &self,
        operation: impl AsyncFnOnce(&C) -> ConditionalWriteResult<T>,
    ) -> WriteOnceResult<ViewOutcome<T>> {
        let value = operation(&self.backing_cws).await.map_err(map_error)?;
        let current = self
            .backing_cws
            .read_fence(&self.space_id)
            .await
            .map_err(map_error)?;
        if current.is_some_and(|fence| &fence.version == self.version()) {
            Ok(ViewOutcome::Success(value))
        } else {
            Ok(ViewOutcome::Fenced)
        }
    }
}
