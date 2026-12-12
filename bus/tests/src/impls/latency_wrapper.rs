/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! LatencyWrapper: injects the simulator's latency into the bottom-most
//! AgentBus, WriteOnceSpace, ConditionalWriteSpace, and RequestGate
//! implementations.

use std::future::Future;
use std::num::NonZeroU64;
use std::rc::Rc;

use agentbus_api::AuthorizationError;
use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::ConditionalWriteSpace;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::RequestContext;
use agentbus_api::RequestGate;
use agentbus_api::Version;
use agentbus_api::VersionedValue;
use agentbus_api::WriteFence;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use agentbus_api::traits::*;
use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;

use crate::simulator::Simulator;

const TIMEOUT_MESSAGE: &str = "injected latency exceeded the client timeout";

/// Delays every request and response through the wrapped implementation, and
/// times out callers whose response is late.
pub struct LatencyWrapper<T> {
    inner: Rc<T>,
    env: Rc<Simulator>,
}

impl<T> LatencyWrapper<T> {
    pub fn new(inner: T, env: Rc<Simulator>) -> Self {
        Self {
            inner: Rc::new(inner),
            env,
        }
    }
}

impl<T: Clone> Clone for LatencyWrapper<T> {
    fn clone(&self) -> Self {
        Self::new((*self.inner).clone(), self.env.clone())
    }
}

fn bus_timeout<R>() -> BusResult<R> {
    Err(AgentBusError::Timeout(anyhow!(TIMEOUT_MESSAGE)))
}

fn write_once_timeout<R>() -> WriteOnceResult<R> {
    Err(WriteOnceError::Timeout(anyhow!(TIMEOUT_MESSAGE)))
}

fn conditional_write_timeout<R>() -> ConditionalWriteResult<R> {
    Err(ConditionalWriteError::Timeout(anyhow!(TIMEOUT_MESSAGE)))
}

impl<T: 'static> LatencyWrapper<T> {
    /// Issues `op` against a handle to the wrapped implementation.
    async fn call<R: 'static, F>(&self, op: impl FnOnce(Rc<T>) -> F) -> Option<R>
    where
        F: Future<Output = R> + 'static,
    {
        self.env.inject(op(self.inner.clone())).await
    }
}

impl<T: Clone + 'static> LatencyWrapper<T> {
    async fn call_mut<R: 'static, F>(&mut self, op: impl FnOnce(T) -> F) -> Option<R>
    where
        F: Future<Output = R> + 'static,
    {
        self.env.inject(op((*self.inner).clone())).await
    }
}

impl<T: AgentBus + 'static> AgentBus for LatencyWrapper<T> {
    async fn append(&self, request: AppendRequest) -> BusResult<AppendResponse> {
        self.call(async move |bus| bus.append(request).await)
            .await
            .unwrap_or_else(bus_timeout)
    }

    async fn poll(&self, request: PollRequest) -> BusResult<PollResponse> {
        self.call(async move |bus| bus.poll(request).await)
            .await
            .unwrap_or_else(bus_timeout)
    }

    async fn read_next(&self, request: ReadNextRequest) -> BusResult<ReadNextResponse> {
        self.call(async move |bus| bus.read_next(request).await)
            .await
            .unwrap_or_else(bus_timeout)
    }

    async fn check_tail(&self, request: CheckTailRequest) -> BusResult<CheckTailResponse> {
        self.call(async move |bus| bus.check_tail(request).await)
            .await
            .unwrap_or_else(bus_timeout)
    }
}

impl<T: WriteOnceSpace + Clone + 'static> WriteOnceSpace for LatencyWrapper<T> {
    fn window_size(&self) -> NonZeroU64 {
        self.inner.window_size()
    }

    async fn tail(&self, space_id: &str) -> WriteOnceResult<u64> {
        let space_id = space_id.to_owned();
        self.call(async move |space| space.tail(&space_id).await)
            .await
            .unwrap_or_else(|| Err(WriteOnceError::BackendUnavailable(anyhow!(TIMEOUT_MESSAGE))))
    }

    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        let space_id = space_id.to_owned();
        self.call_mut(async move |mut space| space.write(&space_id, address, value).await)
            .await
            .unwrap_or_else(write_once_timeout)
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        let space_id = space_id.to_owned();
        self.call(async move |space| space.read(&space_id, address).await)
            .await
            .unwrap_or_else(write_once_timeout)
    }
}

impl<T: ConditionalWriteSpace + Clone + 'static> ConditionalWriteSpace for LatencyWrapper<T> {
    fn window_size(&self) -> NonZeroU64 {
        self.inner.window_size()
    }

    async fn tail(&self, space_id: &str) -> ConditionalWriteResult<u64> {
        let space_id = space_id.to_owned();
        self.call(async move |space| space.tail(&space_id).await)
            .await
            .unwrap_or_else(|| {
                Err(ConditionalWriteError::BackendUnavailable(anyhow!(
                    TIMEOUT_MESSAGE
                )))
            })
    }

    async fn write(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<Version>> {
        let space_id = space_id.to_owned();
        self.call_mut(async move |mut space| {
            space
                .write(&space_id, address, expected_version, value)
                .await
        })
        .await
        .unwrap_or_else(conditional_write_timeout)
    }

    async fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> ConditionalWriteResult<Option<VersionedValue>> {
        let space_id = space_id.to_owned();
        self.call(async move |space| space.read(&space_id, address).await)
            .await
            .unwrap_or_else(conditional_write_timeout)
    }
}

impl<T: FencedConditionalWriteSpace + Clone + 'static> FencedConditionalWriteSpace
    for LatencyWrapper<T>
{
    async fn read_fence(&self, space_id: &str) -> ConditionalWriteResult<Option<WriteFence>> {
        let space_id = space_id.to_owned();
        self.call(async move |space| space.read_fence(&space_id).await)
            .await
            .unwrap_or_else(conditional_write_timeout)
    }

    async fn write_fence(
        &mut self,
        space_id: &str,
        expected_version: Option<FenceVersion>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<WriteFence>> {
        let space_id = space_id.to_owned();
        self.call_mut(async move |mut space| {
            space.write_fence(&space_id, expected_version, value).await
        })
        .await
        .unwrap_or_else(conditional_write_timeout)
    }

    /// Like ZippyDB and SQLite, finds out why the address rejected a write by
    /// reading the fence slot in a separate request afterwards. If another
    /// writer replaces the fence in between, the write comes back as
    /// `FenceMismatch`.
    async fn write_fenced(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
        fence_version: &FenceVersion,
    ) -> ConditionalWriteResult<FencedWriteOutcome> {
        let owned_space_id = space_id.to_owned();
        let written_fence_version = fence_version.clone();
        let outcome = self
            .call_mut(async move |mut space| {
                space
                    .write_fenced(
                        &owned_space_id,
                        address,
                        expected_version,
                        value,
                        &written_fence_version,
                    )
                    .await
            })
            .await
            .unwrap_or_else(conditional_write_timeout)?;
        if outcome != FencedWriteOutcome::AddressConflict {
            return Ok(outcome);
        }
        Ok(
            if self
                .read_fence(space_id)
                .await?
                .is_some_and(|slot| &slot.version == fence_version)
            {
                FencedWriteOutcome::AddressConflict
            } else {
                FencedWriteOutcome::FenceMismatch
            },
        )
    }
}

#[async_trait(?Send)]
impl<T: RequestGate + 'static> RequestGate for LatencyWrapper<T> {
    async fn admit(
        &self,
        ctx: &RequestContext,
        method: &'static str,
        agent_bus_id: &str,
    ) -> Result<(), AuthorizationError> {
        let ctx = ctx.clone();
        let agent_bus_id = agent_bus_id.to_owned();
        self.call(async move |gate| gate.admit(&ctx, method, &agent_bus_id).await)
            .await
            .unwrap_or_else(|| Err(AuthorizationError::Unavailable(anyhow!(TIMEOUT_MESSAGE))))
    }
}
