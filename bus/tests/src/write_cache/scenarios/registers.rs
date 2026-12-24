/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(write_cache_registers_list)]
mod defs {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::num::NonZeroU64;
    use std::rc::Rc;
    use std::time::Duration;

    use agentbus_api::Clock;
    use agentbus_api::ConditionalWriteError;
    use agentbus_api::ConditionalWriteResult;
    use agentbus_api::ConditionalWriteSpace;
    use agentbus_api::Environment;
    use agentbus_api::FenceVersion;
    use agentbus_api::FencedConditionalWriteSpace;
    use agentbus_api::FencedSpaceId;
    use agentbus_api::FencedWriteOutcome;
    use agentbus_api::Tail;
    use agentbus_api::Version;
    use agentbus_api::VersionedValue;
    use agentbus_api::WriteCache;
    use agentbus_api::WriteCacheError;
    use agentbus_api::WriteCacheId;
    use agentbus_api::WriteCacheResult;
    use agentbus_api::WriteFence;
    use agentbus_api::WriteOnceError;
    use agentbus_api::WriteOnceSpace;
    use agentbus_conditional_write_space::FencedWriteOnceSpace;
    use agentbus_conditional_write_space::ViewFactory;
    use agentbus_conditional_write_space::storage_proto::CacheConfig;
    use agentbus_conditional_write_space::storage_proto::CacheInstance;
    use agentbus_conditional_write_space::storage_proto::ViewConfig;
    use agentbus_simulator::Simulator;
    use anyhow::Context;
    use anyhow::Result;
    use anyhow::anyhow;
    use bytes::Bytes;
    use conformance::ConformanceFixture;
    use futures::FutureExt;
    use futures::future::LocalBoxFuture;
    use futures::future::join_all;
    use prost::Message as _;

    use crate::write_cache::fixtures::WriteCacheTestFixture;

    type Hook = Rc<RefCell<Option<LocalBoxFuture<'static, ()>>>>;

    fn cache_fence_value(fixture: &impl WriteCacheTestFixture, id: &WriteCacheId) -> Bytes {
        Bytes::from(
            ViewConfig {
                cache_instance: Some(CacheInstance {
                    id: id.0.clone(),
                    config: Some(fixture.cache_config()),
                }),
            }
            .encode_to_vec(),
        )
    }

    #[derive(Clone)]
    struct ExistingCacheInstances<W> {
        cache: W,
        competing_takeover: Option<Hook>,
    }

    fn existing_view_factory<W: WriteCache + Clone + 'static>(
        cache: W,
        expected: CacheConfig,
    ) -> ViewFactory<ExistingCacheInstances<W>> {
        ViewFactory::new(
            move |cache_config| {
                assert_eq!(cache_config, &expected);
                Ok(ExistingCacheInstances {
                    cache: cache.clone(),
                    competing_takeover: None,
                })
            },
            |_| None,
        )
    }

    impl<W: WriteCache> WriteCache for ExistingCacheInstances<W> {
        async fn create(&self) -> WriteCacheResult<WriteCacheId> {
            panic!("write-through takeover must not create a cache instance");
        }

        async fn write(
            &mut self,
            id: &WriteCacheId,
            target: &FencedSpaceId,
            address: u64,
            value: Bytes,
        ) -> WriteCacheResult<()> {
            self.cache.write(id, target, address, value).await
        }

        async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
            let competing_takeover = self
                .competing_takeover
                .as_ref()
                .and_then(|hook| hook.borrow_mut().take());
            if let Some(competing_takeover) = competing_takeover {
                assert!(seal);
                competing_takeover.await;
                return Err(WriteCacheError::AlreadyFenced(anyhow!(
                    "competing takeover"
                )));
            }
            self.cache.flush(id, seal).await
        }

        async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
            self.cache.delete(id).await
        }
    }

    #[scenario(sim_only, latency_ms = 10)]
    pub async fn run_takeover_installs_successor_cache<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "cache instance on takeover";
        let backing = fixture.backing().create_impl();
        let cache = fixture.create_impl();
        let cache_config = fixture.cache_config();
        let mut writer = FencedWriteOnceSpace::new(
            backing.clone(),
            ViewFactory::new(
                move |_| Ok(cache.clone()),
                move |space_id| (space_id == space).then(|| cache_config.clone()),
            ),
            fixture.get_env(),
        );
        let value = Bytes::from("backing write");
        writer.write(space, 0, value.clone()).await?;
        let fence = backing
            .read_fence(space)
            .await?
            .context("missing writer fence")?;
        let cache_instance = ViewConfig::decode(fence.value.as_ref())?
            .cache_instance
            .context("the writer fence must name its cache")?;
        assert_eq!(cache_instance.config, Some(fixture.cache_config()));
        assert_eq!(writer.tail(space).await?.contiguous_tail, 1);
        assert_eq!(persisted(fixture, space, 0).await?, Some(value));

        let uncached_space = "backing only";
        writer
            .write(uncached_space, 0, Bytes::from("uncached"))
            .await?;
        let fence = backing
            .read_fence(uncached_space)
            .await?
            .context("missing backing-only writer fence")?;
        assert!(
            ViewConfig::decode(fence.value.as_ref())?
                .cache_instance
                .is_none()
        );
        Ok(())
    }

    #[derive(Clone)]
    struct CacheWithFlushHook<W> {
        cache: W,
        before_flush: Rc<dyn Fn() -> LocalBoxFuture<'static, WriteCacheResult<()>>>,
    }

    impl<W: WriteCache> WriteCache for CacheWithFlushHook<W> {
        async fn create(&self) -> WriteCacheResult<WriteCacheId> {
            self.cache.create().await
        }

        async fn write(
            &mut self,
            id: &WriteCacheId,
            target: &FencedSpaceId,
            address: u64,
            value: Bytes,
        ) -> WriteCacheResult<()> {
            self.cache.write(id, target, address, value).await
        }

        async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
            if !seal {
                (self.before_flush)().await?;
            }
            self.cache.flush(id, seal).await
        }

        async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
            self.cache.delete(id).await
        }
    }

    #[scenario(sim_only)]
    pub async fn run_background_flush_follows_write_notifications<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        F::Env: 'static,
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let env = fixture.get_env();
        let writes_started_at = env.with_clock(Clock::monotonic_time);
        let flushes = Rc::new(Cell::new(0));
        let before_flush = {
            let env = env.clone();
            let flushes = flushes.clone();
            Rc::new(move || -> LocalBoxFuture<'static, WriteCacheResult<()>> {
                let env = env.clone();
                let flushes = flushes.clone();
                Box::pin(async move {
                    assert!(
                        env.with_clock(Clock::monotonic_time)
                            .duration_since(writes_started_at)
                            >= Duration::from_secs(1),
                        "a background flush must wait one second"
                    );
                    env.sleep(Duration::from_millis(100)).await;
                    flushes.set(flushes.get() + 1);
                    Err(WriteCacheError::Unavailable(anyhow!("cache unavailable")))
                })
            })
        };
        let cache = fixture.create_impl();
        let config = fixture.cache_config();
        let factory = ViewFactory::new(
            move |_| {
                Ok(CacheWithFlushHook {
                    cache: cache.clone(),
                    before_flush: before_flush.clone(),
                })
            },
            move |_| Some(config.clone()),
        );
        let mut writer =
            FencedWriteOnceSpace::new(fixture.backing().create_impl(), factory, env.clone());

        for address in 0..2 {
            writer
                .write("background flush", address, Bytes::from_static(b"value"))
                .await?;
        }
        drop(writer);

        env.sleep(Duration::from_secs(2)).await;
        assert_eq!(
            flushes.get(),
            2,
            "one flush request per completed cache write"
        );
        Ok(())
    }

    #[scenario]
    pub async fn run_queries_flush_active_cache<F: WriteCacheTestFixture>(fixture: &F) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        for (space, tail) in [("flush on read", false), ("flush on tail", true)] {
            let mut cache = fixture.create_impl();
            let cache_instance_id = cache.create().await?;
            let mut backing = fixture.backing().create_impl();
            let fence = backing
                .write_fence(space, None, cache_fence_value(fixture, &cache_instance_id))
                .await?
                .context("failed to install the cache's fence")?;
            let target = FencedSpaceId {
                space_id: space.to_owned(),
                fence_version: fence.version.clone(),
            };
            let reader = FencedWriteOnceSpace::new(
                backing.clone(),
                existing_view_factory(fixture.create_impl(), fixture.cache_config()),
                fixture.get_env(),
            );
            let value = Bytes::from("cache only");
            cache
                .write(&cache_instance_id, &target, 0, value.clone())
                .await?;
            assert_eq!(persisted(fixture, space, 0).await?, None);
            if tail {
                assert_eq!(reader.tail(space).await?.contiguous_tail, 1);
            } else {
                assert_eq!(reader.read(space, 0).await?, Some(value.clone()));
            }
            assert_eq!(persisted(fixture, space, 0).await?, Some(value));
            assert_eq!(backing.read_fence(space).await?, Some(fence));
            cache
                .write(&cache_instance_id, &target, 1, Bytes::new())
                .await?;
        }
        Ok(())
    }

    #[scenario]
    pub async fn run_read_uses_backing_hit_after_flush_failure<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "failed flush on read";
        let mut backing = fixture.backing().create_impl();
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        let fence = backing
            .write_fence(space, None, cache_fence_value(fixture, &id))
            .await?
            .context("failed to install the cache's fence")?;
        let stored = Bytes::from_static(b"backing value");
        backing
            .write(space, 0, None, stored.clone())
            .await?
            .context("failed to store the backing value")?;
        let target = FencedSpaceId {
            space_id: space.to_owned(),
            fence_version: fence.version,
        };
        cache
            .write(&id, &target, 1, Bytes::from_static(b"cached value"))
            .await?;
        let factory = ViewFactory::new(
            move |_| {
                Ok(CacheWithFlushHook {
                    cache: cache.clone(),
                    before_flush: Rc::new(|| {
                        Box::pin(async {
                            Err(WriteCacheError::Unavailable(anyhow!("flush conflict")))
                        })
                    }),
                })
            },
            |_| None,
        );
        let reader = FencedWriteOnceSpace::new(backing, factory, fixture.get_env());

        assert_eq!(reader.read(space, 0).await?, Some(stored));
        assert!(matches!(
            reader.read(space, 1).await,
            Err(WriteOnceError::BackendUnavailable(_))
        ));
        Ok(())
    }

    #[scenario]
    pub async fn run_writer_reads_below_takeover_tail_skip_flush<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "read below takeover tail";
        let mut backing = fixture.backing().create_impl();
        for address in 0..2 {
            backing
                .write(
                    space,
                    address,
                    None,
                    Bytes::from(format!("stored {address}")),
                )
                .await?
                .context("failed to store the backing value")?;
        }
        let flushes = Rc::new(Cell::new(0));
        let cache = fixture.create_impl();
        let config = fixture.cache_config();
        let factory = {
            let flushes = flushes.clone();
            ViewFactory::new(
                move |_| {
                    let flushes = flushes.clone();
                    Ok(CacheWithFlushHook {
                        cache: cache.clone(),
                        before_flush: Rc::new(move || {
                            flushes.set(flushes.get() + 1);
                            Box::pin(async { Ok(()) })
                        }),
                    })
                },
                move |_| Some(config.clone()),
            )
        };
        let mut writer = FencedWriteOnceSpace::new(backing, factory, fixture.get_env());
        writer.write(space, 2, Bytes::from("cached")).await?;

        let before = flushes.get();
        for address in 0..2 {
            assert_eq!(
                writer.read(space, address).await?,
                Some(Bytes::from(format!("stored {address}")))
            );
        }
        assert_eq!(
            flushes.get(),
            before,
            "reads below the takeover tail flushed"
        );
        assert_eq!(writer.read(space, 3).await?, None);
        assert!(flushes.get() > before, "a read at the window must flush");
        Ok(())
    }

    #[derive(Clone)]
    struct CountFenceReads<B> {
        backing: B,
        fence_reads: Rc<Cell<usize>>,
    }

    impl<B: ConditionalWriteSpace> ConditionalWriteSpace for CountFenceReads<B> {
        fn window_size(&self) -> NonZeroU64 {
            self.backing.window_size()
        }

        async fn tail(&self, space_id: &str) -> ConditionalWriteResult<Tail> {
            self.backing.tail(space_id).await
        }

        async fn write(
            &mut self,
            space_id: &str,
            address: u64,
            expected_version: Option<Version>,
            value: Bytes,
        ) -> ConditionalWriteResult<Option<Version>> {
            self.backing
                .write(space_id, address, expected_version, value)
                .await
        }

        async fn read(
            &self,
            space_id: &str,
            address: u64,
        ) -> ConditionalWriteResult<Option<VersionedValue>> {
            self.backing.read(space_id, address).await
        }
    }

    impl<B: FencedConditionalWriteSpace> FencedConditionalWriteSpace for CountFenceReads<B> {
        async fn read_fence(&self, space_id: &str) -> ConditionalWriteResult<Option<WriteFence>> {
            self.fence_reads.set(self.fence_reads.get() + 1);
            self.backing.read_fence(space_id).await
        }

        async fn write_fence(
            &mut self,
            space_id: &str,
            expected_version: Option<FenceVersion>,
            value: Bytes,
        ) -> ConditionalWriteResult<Option<WriteFence>> {
            self.backing
                .write_fence(space_id, expected_version, value)
                .await
        }

        async fn write_fenced(
            &mut self,
            space_id: &str,
            address: u64,
            expected_version: Option<Version>,
            value: Bytes,
            fence_version: &FenceVersion,
        ) -> ConditionalWriteResult<FencedWriteOutcome> {
            self.backing
                .write_fenced(space_id, address, expected_version, value, fence_version)
                .await
        }
    }

    #[scenario]
    pub async fn run_read_hit_skips_fence_check<F: WriteCacheTestFixture>(fixture: &F) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "read hit skips fence check";
        let fence_reads = Rc::new(Cell::new(0));
        let backing = CountFenceReads {
            backing: fixture.backing().create_impl(),
            fence_reads: fence_reads.clone(),
        };
        let cache = fixture.create_impl();
        let factory = ViewFactory::new(move |_| Ok(cache.clone()), |_| None);
        let mut writer = FencedWriteOnceSpace::new(backing, factory, fixture.get_env());
        writer.write(space, 0, Bytes::from("stored")).await?;

        let before = fence_reads.get();
        assert_eq!(writer.read(space, 0).await?, Some(Bytes::from("stored")));
        assert_eq!(fence_reads.get(), before, "a read hit checked the fence");
        assert_eq!(writer.read(space, 1).await?, None);
        assert_eq!(
            fence_reads.get(),
            before + 1,
            "a read miss must check the fence"
        );
        Ok(())
    }

    #[scenario]
    pub async fn run_write_through_drains_predecessor_cache<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "recover a cache on takeover";
        let mut cache = fixture.create_impl();
        let predecessor = cache.create().await?;
        let mut backing = fixture.backing().create_impl();
        let old = backing
            .write_fence(space, None, cache_fence_value(fixture, &predecessor))
            .await?
            .context("failed to install the predecessor's fence")?;
        let target = FencedSpaceId {
            space_id: space.to_owned(),
            fence_version: old.version.clone(),
        };
        let mut successor = FencedWriteOnceSpace::new(
            backing.clone(),
            existing_view_factory(fixture.create_impl(), fixture.cache_config()),
            fixture.get_env(),
        );
        let reader = FencedWriteOnceSpace::new(
            backing.clone(),
            existing_view_factory(fixture.create_impl(), fixture.cache_config()),
            fixture.get_env(),
        );
        assert_eq!(reader.read(space, 0).await?, None);
        let pending = Bytes::from("pending before takeover");
        cache
            .write(&predecessor, &target, 0, pending.clone())
            .await?;
        assert_eq!(persisted(fixture, space, 0).await?, None);

        let write_through = Bytes::from("write through");
        successor.write(space, 1, write_through.clone()).await?;
        assert_eq!(persisted(fixture, space, 0).await?, Some(pending.clone()));
        assert_eq!(persisted(fixture, space, 1).await?, Some(write_through));
        let new = backing
            .read_fence(space)
            .await?
            .context("no successor fence")?;
        assert_ne!(new.version, old.version);
        assert!(new.value.is_empty());
        assert!(matches!(
            cache.write(&predecessor, &target, 2, Bytes::new()).await,
            Err(WriteCacheError::Sealed | WriteCacheError::NotFound)
        ));
        cache.delete(&predecessor).await?;
        assert_eq!(reader.read(space, 0).await?, Some(pending));
        Ok(())
    }

    #[scenario]
    pub async fn run_write_through_keeps_fence_if_predecessor_is_missing<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "lost predecessor";
        let mut backing = fixture.backing().create_impl();
        let lost = WriteCacheId::random(&*fixture.get_env());
        let old = backing
            .write_fence(space, None, cache_fence_value(fixture, &lost))
            .await?
            .context("failed to install the predecessor's fence")?;
        let mut successor = FencedWriteOnceSpace::new(
            backing.clone(),
            existing_view_factory(fixture.create_impl(), fixture.cache_config()),
            fixture.get_env(),
        );

        assert!(matches!(
            successor.read(space, 0).await,
            Err(WriteOnceError::InternalError(_))
        ));
        assert!(successor.tail(space).await.is_err());
        assert!(matches!(
            successor.write(space, 0, Bytes::new()).await,
            Err(WriteOnceError::BackendUnavailable(_))
        ));
        assert_eq!(backing.read_fence(space).await?, Some(old));
        assert_eq!(persisted(fixture, space, 0).await?, None);
        Ok(())
    }

    #[scenario]
    pub async fn run_write_retries_after_losing_takeover<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()>
    where
        <F::Backing as ConformanceFixture>::Impl: 'static,
    {
        let space = "contested takeover";
        let mut backing = fixture.backing().create_impl();
        let mut cache = fixture.create_impl();
        let predecessor = cache.create().await?;
        let fence = backing
            .write_fence(space, None, cache_fence_value(fixture, &predecessor))
            .await?
            .context("failed to install the predecessor's fence")?;
        let target = FencedSpaceId {
            space_id: space.to_owned(),
            fence_version: fence.version,
        };
        cache
            .write(&predecessor, &target, 0, Bytes::from("cached"))
            .await?;

        let mut competitor = FencedWriteOnceSpace::new(
            backing.clone(),
            existing_view_factory(cache.clone(), fixture.cache_config()),
            fixture.get_env(),
        );
        let hook: Hook = Rc::new(RefCell::new(Some(Box::pin(async move {
            competitor
                .write(space, 1, Bytes::from("winner"))
                .await
                .expect("competing writer takes over");
        }))));
        let mut writer = FencedWriteOnceSpace::new(
            backing,
            ViewFactory::new(
                move |_| {
                    Ok(ExistingCacheInstances {
                        cache: cache.clone(),
                        competing_takeover: Some(hook.clone()),
                    })
                },
                |_| None,
            ),
            fixture.get_env(),
        );
        writer.write(space, 2, Bytes::from("retried")).await?;
        assert_eq!(
            persisted(fixture, space, 0).await?,
            Some(Bytes::from("cached"))
        );
        assert_eq!(
            persisted(fixture, space, 1).await?,
            Some(Bytes::from("winner"))
        );
        assert_eq!(
            persisted(fixture, space, 2).await?,
            Some(Bytes::from("retried"))
        );
        Ok(())
    }

    /// Takes `space_id`'s fence in the fixture's backing, replacing any
    /// holder, and returns the space under the new fence.
    async fn take_space<F: WriteCacheTestFixture>(
        fixture: &F,
        space_id: &str,
    ) -> Result<FencedSpaceId> {
        let mut backing = fixture.backing().create_impl();
        let current = backing
            .read_fence(space_id)
            .await?
            .map(|fence| fence.version);
        let fence = backing
            .write_fence(space_id, current, Bytes::from("writer"))
            .await?
            .context("fence write conflicted")?;
        Ok(FencedSpaceId {
            space_id: space_id.to_owned(),
            fence_version: fence.version,
        })
    }

    async fn persisted<F: WriteCacheTestFixture>(
        fixture: &F,
        space_id: &str,
        address: u64,
    ) -> Result<Option<Bytes>> {
        Ok(fixture
            .backing()
            .create_impl()
            .read(space_id, address)
            .await?
            .map(|stored| stored.value))
    }

    #[scenario(sim_only, latency_ms = 1, loss = 1.0)]
    pub async fn run_flush_retains_entries_after_request_loss<F>(fixture: &F) -> Result<()>
    where
        F: WriteCacheTestFixture + ConformanceFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        env.latency_injector().disable();
        let target = take_space(fixture, "lost").await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        cache
            .write(&id, &target, 0, Bytes::from("retained"))
            .await?;

        env.latency_injector().enable();
        let failed = cache.flush(&id, false).await;
        env.latency_injector().disable();
        assert!(
            failed.is_err(),
            "a lost backing request should fail the flush"
        );
        assert_eq!(persisted(fixture, "lost", 0).await?, None);

        fixture.create_impl().flush(&id, false).await?;
        assert_eq!(
            persisted(fixture, "lost", 0).await?,
            Some(Bytes::from("retained")),
            "a new handle should retry the entry after recovery"
        );
        Ok(())
    }

    #[scenario(sim_only, latency_ms = 1, loss = 1.0)]
    pub async fn run_flush_retains_entries_after_cancellation<F>(fixture: &F) -> Result<()>
    where
        F: WriteCacheTestFixture + ConformanceFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        env.latency_injector().disable();
        let target = take_space(fixture, "cancel").await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        cache
            .write(&id, &target, 0, Bytes::from("retained"))
            .await?;

        env.latency_injector().enable();
        {
            let flush = cache.flush(&id, false).fuse();
            let cancel = env.sleep(Duration::from_secs(1)).fuse();
            futures::pin_mut!(flush, cancel);
            futures::select_biased! {
                result = flush => anyhow::bail!("lost request completed before cancellation: {result:?}"),
                () = cancel => {},
            }
        }
        env.latency_injector().disable();
        assert_eq!(persisted(fixture, "cancel", 0).await?, None);
        fixture.create_impl().flush(&id, false).await?;
        assert_eq!(
            persisted(fixture, "cancel", 0).await?,
            Some(Bytes::from("retained")),
            "cancellation should leave the entry available for retry"
        );
        Ok(())
    }

    #[scenario(sim_only, latency_ms = 1000, zipf = 1.2)]
    pub async fn run_flush_handles_duplicate_write_during_latency<F>(fixture: &F) -> Result<()>
    where
        F: WriteCacheTestFixture + ConformanceFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        env.latency_injector().disable();
        let space = "duplicate during flush";
        let target = take_space(fixture, space).await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        let value = Bytes::from("chosen value");
        cache.write(&id, &target, 0, value.clone()).await?;
        let flusher = fixture.create_impl();

        env.latency_injector().enable();
        let flush = flusher.flush(&id, false);
        futures::pin_mut!(flush);
        assert!(futures::poll!(flush.as_mut()).is_pending());
        cache.write(&id, &target, 0, value.clone()).await?;
        // A concurrent rewrite may or may not be included in the flush.
        let _ = flush.await;
        env.latency_injector().disable();
        assert_eq!(persisted(fixture, space, 0).await?, Some(value));
        fixture.create_impl().flush(&id, false).await?;
        Ok(())
    }

    #[scenario]
    pub async fn run_flush_reclaims_new_and_duplicate_entries<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let target = take_space(fixture, "reclaim").await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        cache.write(&id, &target, 0, Bytes::from("new")).await?;
        cache
            .write(&id, &target, 1, Bytes::from("duplicate"))
            .await?;
        fixture
            .backing()
            .create_impl()
            .write("reclaim", 1, None, Bytes::from("duplicate"))
            .await?
            .context("duplicate setup conflicted")?;
        cache.flush(&id, false).await?;
        assert_eq!(
            persisted(fixture, "reclaim", 0).await?,
            Some(Bytes::from("new"))
        );
        assert_eq!(
            persisted(fixture, "reclaim", 1).await?,
            Some(Bytes::from("duplicate"))
        );

        // Persisting either entry again under the replaced fence would fail.
        take_space(fixture, "reclaim").await?;
        fixture
            .create_impl()
            .flush(&id, false)
            .await
            .context("reclaimed entries must not be persisted again")?;
        Ok(())
    }

    #[scenario]
    pub async fn run_cache_empty_and_repeated_flush<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let cache = fixture.create_impl();
        let id = cache.create().await?;
        cache.flush(&id, false).await?;
        cache.flush(&id, false).await?;
        assert_eq!(persisted(fixture, "empty", 0).await?, None);
        Ok(())
    }
    #[scenario]
    pub async fn run_cache_shared_writes_and_flush<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let a = take_space(fixture, "a").await?;
        let b = take_space(fixture, "b").await?;
        let mut cache = fixture.create_impl();
        let (ia, ib) = (cache.create().await?, cache.create().await?);
        assert_ne!(ia, ib, "every cache instance should get a new id");
        let expected = BTreeMap::from([
            (0, Bytes::new()),
            (i64::MAX as u64, Bytes::from_static(&[0, 255, 1])),
            (17, Bytes::from("hello")),
        ]);
        for (&address, value) in &expected {
            cache.write(&ia, &a, address, value.clone()).await?;
        }
        cache.write(&ib, &b, 17, Bytes::from("other")).await?;
        drop(cache);
        let flusher = fixture.create_impl();
        flusher.flush(&ia, false).await?;
        flusher.flush(&ib, false).await?;
        for (address, value) in expected {
            assert_eq!(persisted(fixture, "a", address).await?, Some(value));
        }
        assert_eq!(
            persisted(fixture, "b", 17).await?,
            Some(Bytes::from("other"))
        );
        Ok(())
    }
    #[scenario]
    pub async fn run_cache_concurrent_idempotent_writes<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let target = take_space(fixture, "same").await?;
        let id = fixture.create_impl().create().await?;
        let writes = (0..8).map(|_| {
            let mut cache = fixture.create_impl();
            let (id, target) = (id.clone(), target.clone());
            async move { cache.write(&id, &target, 7, Bytes::from("value")).await }
        });
        for result in join_all(writes).await {
            result?;
        }
        fixture.create_impl().flush(&id, false).await?;
        assert_eq!(
            persisted(fixture, "same", 7).await?,
            Some(Bytes::from("value"))
        );
        Ok(())
    }
    #[scenario]
    pub async fn run_cache_concurrent_independent_writes<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let target = take_space(fixture, "many").await?;
        let id = fixture.create_impl().create().await?;
        let expected: BTreeMap<_, _> = (0..16)
            .map(|address| (address, Bytes::from(format!("{address}"))))
            .collect();
        let writes = expected.iter().map(|(&address, value)| {
            let mut cache = fixture.create_impl();
            let (id, target) = (id.clone(), target.clone());
            async move { cache.write(&id, &target, address, value.clone()).await }
        });
        for result in join_all(writes).await {
            result?;
        }
        fixture.create_impl().flush(&id, false).await?;
        for (address, value) in expected {
            assert_eq!(persisted(fixture, "many", address).await?, Some(value));
        }
        Ok(())
    }
    /// Sealing a cache instance persists its pending entries and makes every handle
    /// refuse its new entries, while other instances keep accepting entries.
    #[scenario]
    pub async fn run_cache_seal_refuses_and_completes<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let target = take_space(fixture, "sealed").await?;
        let mut cache = fixture.create_impl();
        let (old, other) = (cache.create().await?, cache.create().await?);
        cache.write(&old, &target, 0, Bytes::from("first")).await?;
        fixture.create_impl().flush(&old, true).await?;
        fixture.create_impl().flush(&old, true).await?;
        assert_eq!(
            persisted(fixture, "sealed", 0).await?,
            Some(Bytes::from("first")),
            "sealing should persist the cache instance's pending entries"
        );
        assert!(
            matches!(
                fixture
                    .create_impl()
                    .write(&old, &target, 1, Bytes::from("second"))
                    .await,
                Err(WriteCacheError::Sealed)
            ),
            "a sealed cache instance should refuse new entries"
        );
        fixture
            .create_impl()
            .write(&other, &target, 1, Bytes::from("second"))
            .await?;
        Ok(())
    }
    /// A deleted or never-created id is unknown: writes and flushes, sealing
    /// or not, fail as not found, and deleting it again succeeds.
    #[scenario]
    pub async fn run_cache_unknown_ids_are_not_found<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let target = take_space(fixture, "unknown").await?;
        let mut cache = fixture.create_impl();
        let deleted = cache.create().await?;
        cache
            .write(&deleted, &target, 0, Bytes::from("persisted"))
            .await?;
        cache.flush(&deleted, true).await?;
        cache.delete(&deleted).await?;
        cache.delete(&deleted).await?;
        for id in [deleted, WriteCacheId("unknown".to_owned())] {
            assert!(matches!(
                cache.write(&id, &target, 1, Bytes::new()).await,
                Err(WriteCacheError::NotFound)
            ));
            assert!(matches!(
                cache.flush(&id, false).await,
                Err(WriteCacheError::NotFound)
            ));
            assert!(matches!(
                cache.flush(&id, true).await,
                Err(WriteCacheError::NotFound)
            ));
        }
        assert_eq!(
            persisted(fixture, "unknown", 0).await?,
            Some(Bytes::from("persisted"))
        );
        Ok(())
    }
    /// Entries under a fence that was replaced without sealing their cache instance
    /// cannot be persisted. They stay pending and do not hold up the cache instance
    /// of the fence that replaced it.
    #[scenario]
    pub async fn run_cache_flush_refuses_replaced_fence<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let old = take_space(fixture, "space").await?;
        let mut cache = fixture.create_impl();
        let (old_id, new_id) = (cache.create().await?, cache.create().await?);
        cache.write(&old_id, &old, 0, Bytes::from("old")).await?;
        let new = take_space(fixture, "space").await?;
        cache.write(&new_id, &new, 1, Bytes::from("new")).await?;
        assert!(
            matches!(
                cache.flush(&old_id, false).await,
                Err(WriteCacheError::AlreadyFenced(_))
            ),
            "a replaced fence should refuse persistence"
        );
        assert!(
            matches!(
                fixture.create_impl().flush(&old_id, false).await,
                Err(WriteCacheError::AlreadyFenced(_))
            ),
            "a rejected fence must leave its entry pending for a new handle"
        );
        assert_eq!(persisted(fixture, "space", 0).await?, None);
        cache.flush(&new_id, false).await?;
        assert_eq!(
            persisted(fixture, "space", 1).await?,
            Some(Bytes::from("new"))
        );
        Ok(())
    }

    /// Replacing the fence rejects an old cache even when its payload was already
    /// written. Persistence does not read the address to accept a lost fence.
    #[scenario]
    pub async fn run_cache_flush_rejects_replaced_fence_with_existing_payload<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: WriteCacheTestFixture,
    {
        let target = take_space(fixture, "already-written").await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        let value = Bytes::from("already persisted");
        cache.write(&id, &target, 0, value.clone()).await?;
        fixture
            .backing()
            .create_impl()
            .write("already-written", 0, None, value.clone())
            .await?
            .context("existing payload setup conflicted")?;
        take_space(fixture, "already-written").await?;
        for flusher in [cache, fixture.create_impl()] {
            assert!(matches!(
                flusher.flush(&id, false).await,
                Err(WriteCacheError::AlreadyFenced(_))
            ));
        }
        assert_eq!(persisted(fixture, "already-written", 0).await?, Some(value));
        Ok(())
    }

    /// Payload expiry cannot make a pending duplicate fail persistence when its
    /// retained version still protects the address under the same live fence.
    #[scenario(sim_only, ttl_ms = 100)]
    pub async fn run_cache_flush_reclaims_address_after_payload_expiry<F>(fixture: &F) -> Result<()>
    where
        F: WriteCacheTestFixture + ConformanceFixture<Env = Simulator>,
    {
        let space = "expired cache payload";
        let target = take_space(fixture, space).await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        let value = Bytes::from("persisted before expiry");
        cache.write(&id, &target, 0, value.clone()).await?;
        let mut backing = fixture.backing().create_impl();
        backing
            .write(space, 0, None, value)
            .await?
            .context("existing payload setup conflicted")?;
        fixture.get_env().sleep(Duration::from_millis(120)).await;
        assert!(matches!(
            backing.read(space, 0).await,
            Err(ConditionalWriteError::DataExpired(0))
        ));
        cache.flush(&id, false).await?;
        assert!(matches!(
            backing.read(space, 0).await,
            Err(ConditionalWriteError::DataExpired(0))
        ));
        assert_eq!(backing.tail(space).await?.contiguous_tail, 1);
        // A reclaimed entry must not be retried, even after its fence changes.
        take_space(fixture, space).await?;
        fixture.create_impl().flush(&id, false).await?;
        Ok(())
    }

    /// Each entry keeps the space and fence its write named, and a flush by id
    /// alone persists every entry into its own target.
    #[scenario]
    pub async fn run_cache_flush_persists_each_entry_into_its_target<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let first = take_space(fixture, "first").await?;
        let second = take_space(fixture, "second").await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        cache.write(&id, &first, 0, Bytes::from("first")).await?;
        cache.write(&id, &second, 0, Bytes::from("second")).await?;

        fixture.create_impl().flush(&id, false).await?;
        assert_eq!(
            persisted(fixture, "first", 0).await?,
            Some(Bytes::from("first"))
        );
        assert_eq!(
            persisted(fixture, "second", 0).await?,
            Some(Bytes::from("second"))
        );
        Ok(())
    }

    /// A duplicate under the current fence counts as persisted and is reclaimed.
    #[scenario]
    pub async fn run_cache_flush_reclaims_duplicate_entry<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let space = "duplicate";
        let target = take_space(fixture, space).await?;
        let mut cache = fixture.create_impl();
        let id = cache.create().await?;
        let value = Bytes::from("chosen value");
        cache.write(&id, &target, 0, value.clone()).await?;
        fixture
            .backing()
            .create_impl()
            .write(space, 0, None, value.clone())
            .await?
            .context("duplicate setup conflicted")?;

        cache.flush(&id, false).await?;
        assert_eq!(persisted(fixture, space, 0).await?, Some(value));
        // A pending duplicate would be rejected after the fence changes.
        take_space(fixture, space).await?;
        fixture.create_impl().flush(&id, false).await?;
        Ok(())
    }
}
pub use defs::*;
