/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::Duration;

use agentbus_api::ConditionalWriteResult;
use agentbus_api::ConditionalWriteSpace;
use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::TtlCheck;
use agentbus_api::UnsafeWallTime;
use agentbus_api::Version;
use agentbus_api::VersionedValue;
use agentbus_api::WallClockTtl;
use agentbus_api::WriteFence;
use bytes::Bytes;
use rand::RngExt as _;

/// In-memory implementation of a conditional write space.
///
/// All clones share the same underlying state. With a TTL, each successful write
/// expires that long after it is stored, by the environment's unsafe wall clock.
/// An expired entry is treated as absent, so a write expecting an empty address
/// can reclaim it.
///
/// Each successful write gets a random version from the environment, so
/// versions are unordered and callers can rely only on comparing them for
/// equality.
#[derive(Clone)]
pub struct InMemoryConditionalWriteSpace {
    state: Rc<RefCell<HashMap<String, HashMap<u64, Entry>>>>,
    fences: Rc<RefCell<HashMap<String, Entry>>>,
    ttl: Option<WallClockTtl>,
    window_size: NonZeroU64,
    random_version: Rc<dyn Fn() -> Version>,
}

struct Entry {
    value: VersionedValue,
    written_at: Option<UnsafeWallTime>,
}

impl Entry {
    fn is_live(&self, check: Option<TtlCheck>) -> bool {
        match (self.written_at, check) {
            (Some(written_at), Some(check)) => check.is_live(written_at),
            _ => true,
        }
    }
}

/// Whether `expected` describes `existing`, counting an expired entry as absent:
/// `None` matches an absent or expired entry; `Some(v)` matches a live entry at
/// version `v`.
fn is_version_match_and_alive(
    existing: Option<&Entry>,
    check: Option<TtlCheck>,
    expected: Option<&Version>,
) -> bool {
    let existing = existing.filter(|entry| entry.is_live(check));
    match (expected, existing) {
        (None, None) => true,
        (Some(expected), Some(actual)) => *expected == actual.value.version,
        _ => false,
    }
}

impl InMemoryConditionalWriteSpace {
    pub fn new<E: Environment + 'static>(environment: Rc<E>, window_size: NonZeroU64) -> Self {
        Self {
            state: Rc::new(RefCell::new(HashMap::new())),
            fences: Rc::new(RefCell::new(HashMap::new())),
            ttl: None,
            window_size,
            random_version: Rc::new(move || {
                let version: u64 = environment.with_rng(|rng| rng.random());
                Version(Bytes::copy_from_slice(&version.to_be_bytes()))
            }),
        }
    }

    /// Expire each successful write `ttl` after it is stored.
    pub fn with_ttl<E: Environment + 'static>(
        environment: Rc<E>,
        ttl: Duration,
        window_size: NonZeroU64,
    ) -> Self {
        Self {
            ttl: Some(WallClockTtl::new(environment.clone(), ttl)),
            ..Self::new(environment, window_size)
        }
    }

    fn check(&self) -> Option<TtlCheck> {
        self.ttl.as_ref().map(WallClockTtl::check)
    }

    fn new_entry(&self, value: Bytes, check: Option<TtlCheck>) -> Entry {
        Entry {
            value: VersionedValue {
                version: (self.random_version)(),
                value,
            },
            written_at: check.map(|check| check.now()),
        }
    }
}

impl ConditionalWriteSpace for InMemoryConditionalWriteSpace {
    fn window_size(&self) -> NonZeroU64 {
        self.window_size
    }

    async fn tail(&self, space_id: &str) -> ConditionalWriteResult<u64> {
        let window_size = self.window_size.get();

        let check = self.check();
        let state = self.state.borrow();
        let Some(space) = state.get(space_id) else {
            return Ok(0);
        };
        let is_live = |address: &u64| space.get(address).is_some_and(|entry| entry.is_live(check));

        let Some(max_addr) = space.keys().copied().filter(is_live).max() else {
            return Ok(0);
        };
        let end = max_addr + 1;

        let window_start = end.saturating_sub(window_size);
        for addr in window_start..end {
            if !is_live(&addr) {
                return Ok(addr);
            }
        }
        Ok(end)
    }

    async fn write(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<Version>> {
        let check = self.check();
        let mut state = self.state.borrow_mut();
        let space = state.entry(space_id.to_string()).or_default();
        if !is_version_match_and_alive(space.get(&address), check, expected_version.as_ref()) {
            return Ok(None);
        }
        let entry = self.new_entry(value, check);
        let version = entry.value.version.clone();
        space.insert(address, entry);
        Ok(Some(version))
    }

    async fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> ConditionalWriteResult<Option<VersionedValue>> {
        let check = self.check();
        Ok(self
            .state
            .borrow()
            .get(space_id)
            .and_then(|space| space.get(&address))
            .filter(|entry| entry.is_live(check))
            .map(|entry| entry.value.clone()))
    }
}

impl FencedConditionalWriteSpace for InMemoryConditionalWriteSpace {
    async fn read_fence(&self, space_id: &str) -> ConditionalWriteResult<Option<WriteFence>> {
        let check = self.check();
        Ok(self
            .fences
            .borrow()
            .get(space_id)
            .filter(|entry| entry.is_live(check))
            .map(|entry| WriteFence {
                version: FenceVersion(entry.value.version.clone()),
                value: entry.value.value.clone(),
            }))
    }

    async fn write_fence(
        &mut self,
        space_id: &str,
        expected_version: Option<FenceVersion>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<WriteFence>> {
        let check = self.check();
        let mut fences = self.fences.borrow_mut();
        let expected = expected_version.as_ref().map(|version| &version.0);
        if !is_version_match_and_alive(fences.get(space_id), check, expected) {
            return Ok(None);
        }
        let entry = self.new_entry(value, check);
        let fence = WriteFence {
            version: FenceVersion(entry.value.version.clone()),
            value: entry.value.value.clone(),
        };
        fences.insert(space_id.to_owned(), entry);
        Ok(Some(fence))
    }

    async fn write_fenced(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
        fence_version: &FenceVersion,
    ) -> ConditionalWriteResult<FencedWriteOutcome> {
        let check = self.check();
        let holds_fence =
            self.fences.borrow().get(space_id).is_some_and(|entry| {
                entry.is_live(check) && entry.value.version == fence_version.0
            });
        if !holds_fence {
            return Ok(FencedWriteOutcome::FenceMismatch);
        }
        let mut state = self.state.borrow_mut();
        let space = state.entry(space_id.to_owned()).or_default();
        if !is_version_match_and_alive(space.get(&address), check, expected_version.as_ref()) {
            return Ok(FencedWriteOutcome::AddressConflict);
        }
        let entry = self.new_entry(value, check);
        let version = entry.value.version.clone();
        space.insert(address, entry);
        Ok(FencedWriteOutcome::Written(version))
    }
}
