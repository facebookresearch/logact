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
use agentbus_api::Tail;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;

use super::super::map_error;
use super::QueryOutcome;
use super::View;
use super::WriteOutcome;

pub(in super::super) struct BackingOnlyViewReader<C> {
    pub(super) space_id: Rc<str>,
    pub(super) backing_cws: Rc<C>,
    view: Rc<View>,
}

impl<C> Clone for BackingOnlyViewReader<C> {
    fn clone(&self) -> Self {
        Self {
            backing_cws: self.backing_cws.clone(),
            space_id: self.space_id.clone(),
            view: self.view.clone(),
        }
    }
}

impl<C> BackingOnlyViewReader<C> {
    pub(super) fn new(backing_cws: Rc<C>, space_id: Rc<str>, view: View) -> Self {
        Self {
            space_id,
            backing_cws,
            view: Rc::new(view),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        self.view.version()
    }
}

impl<C: FencedConditionalWriteSpace> BackingOnlyViewReader<C> {
    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<QueryOutcome<Option<Bytes>>> {
        match self.backing_cws.read(&self.space_id, address).await {
            // Every view writes each address at most once, so a hit holds under any fence.
            Ok(Some(entry)) => Ok(QueryOutcome::Success(Some(entry.value))),
            result => {
                self.finish_query(result.map(|_| None).map_err(map_error))
                    .await
            }
        }
    }

    pub(super) async fn tail(&self) -> WriteOnceResult<QueryOutcome<Tail>> {
        let result = self
            .backing_cws
            .tail(&self.space_id)
            .await
            .map_err(map_error);
        self.finish_query(result).await
    }

    pub(super) async fn seal(&self) -> WriteOnceResult<bool> {
        Ok(true)
    }

    pub(super) fn reclaim<F: Future<Output = ()>>(self) -> Option<F> {
        None
    }

    pub(super) async fn finish_query<T>(
        &self,
        result: WriteOnceResult<T>,
    ) -> WriteOnceResult<QueryOutcome<T>> {
        let current = self
            .backing_cws
            .read_fence(&self.space_id)
            .await
            .map_err(map_error)?;
        if current.is_some_and(|fence| &fence.version == self.version()) {
            result.map(QueryOutcome::Success)
        } else {
            Ok(QueryOutcome::Fenced)
        }
    }
}

pub(in super::super) struct BackingOnlyViewWriter<C> {
    pub(super) reader: BackingOnlyViewReader<C>,
}

impl<C> Clone for BackingOnlyViewWriter<C> {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader.clone(),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone> BackingOnlyViewWriter<C> {
    pub(super) async fn write(&self, address: u64, value: Bytes) -> WriteOutcome {
        let result = Self::write_to_backing(&self.reader, address, value).await;
        Self::respond(address, result)
    }

    pub(super) async fn write_to_backing(
        reader: &BackingOnlyViewReader<C>,
        address: u64,
        value: Bytes,
    ) -> ConditionalWriteResult<FencedWriteOutcome> {
        reader
            .backing_cws
            .as_ref()
            .clone()
            .write_fenced(&reader.space_id, address, None, value, reader.version())
            .await
    }

    // The backing CWS enforces write-once semantics at each address.
    fn respond(address: u64, result: ConditionalWriteResult<FencedWriteOutcome>) -> WriteOutcome {
        match result {
            Ok(FencedWriteOutcome::Written(_)) => WriteOutcome::Complete(Ok(())),
            Ok(FencedWriteOutcome::FenceMismatch) => WriteOutcome::InvalidateNotWritten,
            Ok(FencedWriteOutcome::AddressConflict) => {
                WriteOutcome::Complete(Err(WriteOnceError::AddressAlreadyExists(address)))
            }
            Err(error) => WriteOutcome::Complete(Err(map_write_error(error, address))),
        }
    }
}

/// Maps errors from the fenced write of the caller's value. A conflict becomes
/// `AmbiguousWrite`: the backend client may have retried internally, and an
/// earlier attempt may have committed.
fn map_write_error(error: ConditionalWriteError, address: u64) -> WriteOnceError {
    match error {
        ConditionalWriteError::TransactionConflict(_) => WriteOnceError::AmbiguousWrite(address),
        error => map_error(error),
    }
}
