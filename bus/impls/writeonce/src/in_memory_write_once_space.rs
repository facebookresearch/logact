/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::Duration;

use agentbus_api::Environment;
use agentbus_api::TtlCheck;
use agentbus_api::WallClockTtl;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use bytes::Bytes;

use crate::in_memory_write_once_space_state::InMemoryWriteOnceSpaceState;

/// In-memory implementation of a write-once address space.
///
/// This is a cloneable wrapper around `InMemoryWriteOnceSpaceState` using `Rc<RefCell<>>`.
/// All clones share the same underlying state. With a TTL, each write expires that
/// long after it is stored, by the environment's unsafe wall clock.
#[derive(Clone)]
pub struct InMemoryWriteOnceSpace {
    state: Rc<RefCell<InMemoryWriteOnceSpaceState>>,
    ttl: Option<WallClockTtl>,
    window_size: NonZeroU64,
}

impl InMemoryWriteOnceSpace {
    pub fn new(window_size: NonZeroU64) -> Self {
        Self {
            state: Rc::new(RefCell::new(InMemoryWriteOnceSpaceState::new())),
            ttl: None,
            window_size,
        }
    }

    /// Expire each write `ttl` after it is stored.
    pub fn with_ttl<E: Environment + 'static>(
        environment: Rc<E>,
        ttl: Duration,
        window_size: NonZeroU64,
    ) -> Self {
        Self {
            ttl: Some(WallClockTtl::new(environment, ttl)),
            ..Self::new(window_size)
        }
    }

    fn check(&self) -> Option<TtlCheck> {
        self.ttl.as_ref().map(WallClockTtl::check)
    }
}

impl WriteOnceSpace for InMemoryWriteOnceSpace {
    fn window_size(&self) -> NonZeroU64 {
        self.window_size
    }

    async fn tail(&self, space_id: &str) -> WriteOnceResult<u64> {
        let window_size = self.window_size.get();

        Ok(self
            .state
            .borrow()
            .tail(space_id, window_size, self.check()))
    }

    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        self.state
            .borrow_mut()
            .write(space_id, address, value, self.check())
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        Ok(self.state.borrow().read(space_id, address, self.check()))
    }
}
