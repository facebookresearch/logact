/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedSpaceId;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use bytes::Bytes;

use crate::persist_all;

#[derive(Default)]
struct CacheInstance {
    sealed: bool,
    /// Each entry with its fence version, keyed by space and address.
    pending: BTreeMap<(String, u64), (FenceVersion, Bytes)>,
}

/// Shared storage for cache instances, retained across cache replica recreation.
/// Ids are random, so storage that is dropped and recreated never reuses one.
#[derive(Clone)]
pub struct InMemoryWriteCacheStorage {
    cache_instances: Rc<RefCell<HashMap<WriteCacheId, CacheInstance>>>,
    random_id: Rc<dyn Fn() -> WriteCacheId>,
}
impl InMemoryWriteCacheStorage {
    pub fn new<E: Environment + 'static>(environment: Rc<E>) -> Self {
        Self {
            cache_instances: Rc::default(),
            random_id: Rc::new(move || WriteCacheId::random(&*environment)),
        }
    }
}

/// A local cache that persists entries into `backing` with
/// [`persist_all`]. Clones share storage and backing.
#[derive(Clone)]
pub struct InMemoryWriteCache<C> {
    storage: InMemoryWriteCacheStorage,
    backing: C,
}
impl<C> InMemoryWriteCache<C> {
    pub fn new(storage: InMemoryWriteCacheStorage, backing: C) -> Self {
        Self { storage, backing }
    }
}

impl<C: FencedConditionalWriteSpace + Clone> WriteCache for InMemoryWriteCache<C> {
    async fn create(&self) -> WriteCacheResult<WriteCacheId> {
        let id = (self.storage.random_id)();
        self.storage
            .cache_instances
            .borrow_mut()
            .insert(id.clone(), CacheInstance::default());
        Ok(id)
    }
    async fn write(
        &mut self,
        id: &WriteCacheId,
        target: &FencedSpaceId,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()> {
        let mut cache_instances = self.storage.cache_instances.borrow_mut();
        let Some(cache_instance) = cache_instances.get_mut(id) else {
            return Err(WriteCacheError::NotFound);
        };
        if cache_instance.sealed {
            return Err(WriteCacheError::Sealed);
        }
        cache_instance.pending.insert(
            (target.space_id.clone(), address),
            (target.fence_version.clone(), value),
        );
        Ok(())
    }
    async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
        let entries: Vec<_> = match self.storage.cache_instances.borrow_mut().get_mut(id) {
            None => return Err(WriteCacheError::NotFound),
            Some(cache_instance) => {
                cache_instance.sealed |= seal;
                cache_instance
                    .pending
                    .iter()
                    .map(|((space_id, address), (fence_version, value))| {
                        let target = FencedSpaceId {
                            space_id: space_id.clone(),
                            fence_version: fence_version.clone(),
                        };
                        (target, *address, value.clone())
                    })
                    .collect()
            }
        };
        persist_all(&self.backing, entries, |target, address, value| {
            if let Some(cache_instance) = self.storage.cache_instances.borrow_mut().get_mut(id) {
                let key = (target.space_id, address);
                if cache_instance.pending.get(&key) == Some(&(target.fence_version, value)) {
                    cache_instance.pending.remove(&key);
                }
            }
            std::future::ready(Ok(()))
        })
        .await
    }
    async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
        self.storage.cache_instances.borrow_mut().remove(id);
        Ok(())
    }
}
