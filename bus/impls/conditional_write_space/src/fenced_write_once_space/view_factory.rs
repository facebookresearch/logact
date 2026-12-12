/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteFence;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use anyhow::Context as _;
use anyhow::anyhow;
use prost::Message as _;

use super::view::CacheInstance;
use super::view::OwnedView;
use super::view::View;
use crate::storage_proto;
use crate::storage_proto::CacheConfig;
use crate::storage_proto::ViewConfig;

type CacheFactory<W> = dyn Fn(&CacheConfig) -> anyhow::Result<W>;
type CacheConfigFor = dyn Fn(&str) -> Option<CacheConfig>;

/// Constructs views from fence metadata and the cache backends available to this process.
pub struct ViewFactory<W> {
    cache_factory: Box<CacheFactory<W>>,
    cache_config_for: Box<CacheConfigFor>,
}

impl<W> ViewFactory<W> {
    /// Uses `cache_config_for` to select a cache for each new owned view.
    pub fn new(
        cache_factory: impl Fn(&CacheConfig) -> anyhow::Result<W> + 'static,
        cache_config_for: impl Fn(&str) -> Option<CacheConfig> + 'static,
    ) -> Self {
        Self {
            cache_factory: Box::new(cache_factory),
            cache_config_for: Box::new(cache_config_for),
        }
    }

    fn cache_handle(&self, config: &CacheConfig) -> anyhow::Result<W> {
        anyhow::ensure!(config.backend.is_some(), "unsupported write cache config");
        (self.cache_factory)(config)
    }
}

impl<W: WriteCache> ViewFactory<W> {
    /// Creates a view of an observed fence, including its existing cache instance.
    pub fn create_view<C: FencedConditionalWriteSpace>(
        &self,
        backing_cws: Rc<C>,
        space_id: Rc<str>,
        fence: &WriteFence,
    ) -> WriteOnceResult<View<C, W>> {
        let view_config = ViewConfig::decode(fence.value.as_ref())
            .context("invalid writer fence")
            .map_err(WriteOnceError::InternalError)?;
        let cache_instance = if let Some(instance) = view_config.cache_instance {
            let config = instance.config.ok_or_else(|| {
                WriteOnceError::InternalError(anyhow!("writer fence is missing its cache config"))
            })?;
            Some(Rc::new(CacheInstance {
                write_cache: self
                    .cache_handle(&config)
                    .map_err(WriteOnceError::InternalError)?,
                id: WriteCacheId(instance.id),
            }))
        } else {
            None
        };
        Ok(View::new(
            backing_cws,
            space_id,
            fence.version.clone(),
            cache_instance,
        ))
    }

    /// Creates an owned view after installing its fence through `install_fence`.
    /// Returns `None` if the fence write loses the race.
    pub(super) async fn create_owned_view<C: FencedConditionalWriteSpace + Clone>(
        &self,
        backing_cws: &C,
        space_id: Rc<str>,
        environment: &impl Environment,
        install_fence: impl AsyncFnOnce(ViewConfig) -> WriteOnceResult<Option<FenceVersion>>,
    ) -> WriteOnceResult<Option<OwnedView<C, W>>>
    where
        W: 'static,
    {
        let (cache_instance, view_config) = self.create_cache(&space_id).await;
        // A fence write that returns an error may have installed a fence
        // naming this cache. Reclaim the cache only after a definite loss.
        let Some(fence_version) = install_fence(view_config).await? else {
            if let Some(cache) = cache_instance {
                environment.spawn_local(async move { cache.delete().await });
            }
            return Ok(None);
        };
        let view = View::new(
            Rc::new(backing_cws.clone()),
            space_id,
            fence_version,
            cache_instance.map(Rc::new),
        );
        Ok(Some(OwnedView::new(view)))
    }

    async fn create_cache(&self, space_id: &str) -> (Option<CacheInstance<W>>, ViewConfig) {
        let Some(cache_config) = (self.cache_config_for)(space_id) else {
            return (None, ViewConfig::default());
        };
        let created = async {
            let write_cache = self.cache_handle(&cache_config)?;
            let id = write_cache.create().await?;
            Ok::<_, anyhow::Error>(CacheInstance { write_cache, id })
        }
        .await;
        match created {
            Ok(cache) => {
                let view_config = ViewConfig {
                    cache_instance: Some(storage_proto::CacheInstance {
                        id: cache.id.0.clone(),
                        config: Some(cache_config),
                    }),
                };
                (Some(cache), view_config)
            }
            Err(error) => {
                tracing::warn!(%space_id, ?error, "write cache creation failed");
                (None, ViewConfig::default())
            }
        }
    }
}
