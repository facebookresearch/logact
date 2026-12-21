/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(write_once_space_test_scenarios_list)]
mod defs {
    //! Test scenarios for WriteOnceSpace implementations

    use std::collections::HashMap;
    use std::time::Duration;

    use agentbus_api::WriteOnceError;
    use agentbus_api::WriteOnceResult;
    use agentbus_api::WriteOnceSpace;
    use agentbus_api::environment::Environment;
    use anyhow::Result;
    use anyhow::bail;
    use anyhow::ensure;
    use bytes::Bytes;
    use rand::RngExt as _;

    use crate::simulator::Simulator;
    use crate::write_once_space::fixtures::WriteOnceSpaceTestFixture;

    const DEFAULT_SPACE: &str = "default";

    /// Writes `value`, which should win `address`. Reads back ambiguous writes
    /// and retries with the same bytes if the address is still empty.
    async fn write_to_win<W: WriteOnceSpace>(
        space: &mut W,
        space_id: &str,
        address: u64,
        value: &'static str,
    ) -> Result<()> {
        const MAX_ATTEMPTS: usize = 10;
        let value = Bytes::from(value);
        for attempt in 0..MAX_ATTEMPTS {
            let already_exists = match space.write(space_id, address, value.clone()).await {
                Ok(()) => return Ok(()),
                Err(WriteOnceError::AmbiguousWrite(_)) => false,
                Err(WriteOnceError::AddressAlreadyExists(_)) if attempt > 0 => true,
                Err(error) => return Err(error.into()),
            };
            match space.read(space_id, address).await? {
                Some(stored) => {
                    ensure!(stored == value, "another write won address {address}");
                    return Ok(());
                }
                None if already_exists => bail!("address {address} reported occupied but is empty"),
                None => {}
            }
        }
        bail!("write to address {address} remained ambiguous after {MAX_ATTEMPTS} attempts")
    }

    /// Asserts that a write to the already-written `address` lost.
    fn assert_lost(result: WriteOnceResult<()>, address: u64) {
        assert!(
            matches!(
                result,
                Err(WriteOnceError::AddressAlreadyExists(a) | WriteOnceError::AmbiguousWrite(a))
                    if a == address
            ),
            "a write to written address {address} should lose, got {result:?}"
        );
    }

    /// Check how tail advances on fresh writes and stops at the first gap.
    #[scenario]
    pub async fn run_test_tail<F: WriteOnceSpaceTestFixture>(fixture: &F) -> Result<()> {
        let reader = fixture.create_impl();
        let mut writer = fixture.create_impl();

        let tail = reader.tail(DEFAULT_SPACE).await?;
        assert_eq!(tail.contiguous_tail, 0);
        assert!(tail.written_after_tail.is_empty());

        write_to_win(&mut writer, DEFAULT_SPACE, 0, "a").await?;
        assert_eq!(reader.tail(DEFAULT_SPACE).await?.contiguous_tail, 1);

        write_to_win(&mut writer, DEFAULT_SPACE, 1, "b").await?;
        assert_eq!(reader.tail(DEFAULT_SPACE).await?.contiguous_tail, 2);

        assert_lost(writer.write(DEFAULT_SPACE, 0, Bytes::from("a2")).await, 0);
        assert_eq!(reader.tail(DEFAULT_SPACE).await?.contiguous_tail, 2);

        write_to_win(&mut writer, DEFAULT_SPACE, 3, "d").await?;
        let tail = reader.tail(DEFAULT_SPACE).await?;
        assert_eq!(tail.contiguous_tail, 2);
        assert_eq!(tail.written_after_tail, [3].into());

        Ok(())
    }

    /// Check tail against the first hole in a random pattern of writes.
    #[scenario]
    pub async fn run_test_tail_with_holes<F: WriteOnceSpaceTestFixture>(fixture: &F) -> Result<()> {
        let reader = fixture.create_impl();
        let mut writer = fixture.create_impl();
        let env = fixture.get_env();

        const NUM_ADDRESSES: u64 = 50;
        let window_start = NUM_ADDRESSES.saturating_sub(reader.window_size().get());
        let mut written = vec![false; NUM_ADDRESSES as usize];
        for address in 0..NUM_ADDRESSES {
            if address < window_start || env.with_rng(|rng| rng.random_bool(0.7)) {
                write_to_win(&mut writer, DEFAULT_SPACE, address, "value").await?;
                written[address as usize] = true;
            }
        }

        let contiguous_tail = written.iter().position(|&w| !w).unwrap_or(written.len()) as u64;

        let written_after_tail = written
            .into_iter()
            .enumerate()
            .skip(contiguous_tail as usize)
            .filter_map(|(address, is_written)| is_written.then_some(address as u64))
            .collect();

        let tail = reader.tail(DEFAULT_SPACE).await?;
        assert_eq!(tail.contiguous_tail, contiguous_tail);
        assert_eq!(tail.written_after_tail, written_after_tail);
        Ok(())
    }

    /// Test basic write then read cycle.
    #[scenario]
    pub async fn run_test_write_then_read<F: WriteOnceSpaceTestFixture>(fixture: &F) -> Result<()> {
        let mut client = fixture.create_impl();

        write_to_win(&mut client, DEFAULT_SPACE, 0, "hello").await?;
        let value = client.read(DEFAULT_SPACE, 0).await?;
        assert_eq!(value, Some(Bytes::from("hello")));

        Ok(())
    }

    /// Test reading from a non-existent address returns None.
    #[scenario]
    pub async fn run_test_read_nonexistent<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let client = fixture.create_impl();

        let value = client.read(DEFAULT_SPACE, 999).await?;
        assert_eq!(value, None);

        Ok(())
    }

    /// Test that a missing value becomes visible after another client writes it.
    #[scenario]
    pub async fn run_test_read_miss_then_write<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let reader = fixture.create_impl();
        let mut writer = fixture.create_impl();

        assert_eq!(reader.read(DEFAULT_SPACE, 0).await?, None);
        assert_eq!(reader.read(DEFAULT_SPACE, 0).await?, None);
        write_to_win(&mut writer, DEFAULT_SPACE, 0, "later").await?;
        assert_eq!(
            reader.read(DEFAULT_SPACE, 0).await?,
            Some(Bytes::from("later"))
        );
        assert_eq!(
            reader.read(DEFAULT_SPACE, 0).await?,
            Some(Bytes::from("later"))
        );

        Ok(())
    }

    /// Test that the same address in different spaces holds independent values.
    #[scenario]
    pub async fn run_test_space_isolation<F: WriteOnceSpaceTestFixture>(fixture: &F) -> Result<()> {
        let mut client1 = fixture.create_impl();
        let mut client2 = fixture.create_impl();

        write_to_win(&mut client1, "a", 7, "first").await?;
        assert_eq!(client2.read("b", 7).await?, None);
        write_to_win(&mut client2, "b", 7, "second").await?;

        for client in [&client1, &client2] {
            assert_eq!(client.read("a", 7).await?, Some(Bytes::from("first")));
            assert_eq!(client.read("b", 7).await?, Some(Bytes::from("second")));
        }

        Ok(())
    }

    /// Test write-once semantics: first write succeeds, second fails with AddressAlreadyExists.
    #[scenario]
    pub async fn run_test_write_once_semantics<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();

        write_to_win(&mut client, DEFAULT_SPACE, 0, "first").await?;

        let result = client.write(DEFAULT_SPACE, 0, Bytes::from("second")).await;
        assert_lost(result, 0);

        let value = client.read(DEFAULT_SPACE, 0).await?;
        assert_eq!(value, Some(Bytes::from("first")));

        Ok(())
    }

    #[scenario]
    pub async fn run_test_different_clients<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client1 = fixture.create_impl();
        let mut client2 = fixture.create_impl();

        write_to_win(&mut client1, DEFAULT_SPACE, 0, "val-0").await?;
        write_to_win(&mut client2, DEFAULT_SPACE, 1, "val-1").await?;

        for client in [&mut client1, &mut client2] {
            assert_eq!(
                client.read(DEFAULT_SPACE, 0).await?,
                Some(Bytes::from("val-0"))
            );
            assert_eq!(
                client.read(DEFAULT_SPACE, 1).await?,
                Some(Bytes::from("val-1"))
            );
            for i in 0..2 {
                let result = client.write(DEFAULT_SPACE, i, Bytes::from("fail")).await;
                assert_lost(result, i);
            }
        }

        Ok(())
    }

    async fn assert_ttl_state<W: WriteOnceSpace>(
        space: &W,
        expected: [Option<&'static str>; 5],
        tail: u64,
    ) -> Result<()> {
        for (address, value) in (0..).zip(expected) {
            assert_eq!(
                space.read(DEFAULT_SPACE, address).await?,
                value.map(Bytes::from),
                "address {address}"
            );
        }
        assert_eq!(space.tail(DEFAULT_SPACE).await?.contiguous_tail, tail);
        Ok(())
    }

    /// Expired writes read as empty and can be rewritten, while live ones still
    /// conflict. Tail can find an expired address within the configured window.
    // Keep legacy version-expiry coverage on backing-only writers during rollout.
    #[scenario_for(agentbus_tests::write_once_space::fixtures::simtest::InMemoryWriteOnceSpaceFixture, suffix = wos_in_memory, sim_only, ttl_ms = 100, metadata_keys_without_ttl = false)]
    #[scenario_for(agentbus_tests::write_once_space::fixtures::WriteOnceAdapterFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture>, suffix = wos_in_memory_adapter, sim_only, ttl_ms = 100, metadata_keys_without_ttl = false)]
    #[scenario_for(agentbus_tests::write_once_space::fixtures::simtest::CachingWriteOnceSpaceFixture, suffix = wos_caching, sim_only, ttl_ms = 100, metadata_keys_without_ttl = false)]
    #[scenario_for(agentbus_tests::write_once_space::fixtures::simtest::ChanneledWriteOnceSpaceFixture, suffix = wos_channeled, sim_only, ttl_ms = 100, metadata_keys_without_ttl = false)]
    #[scenario_for(agentbus_tests::write_once_space::fixtures::simtest::SpaceProductionShape, suffix = wos_production_shape, sim_only, ttl_ms = 100, metadata_keys_without_ttl = false)]
    pub async fn run_test_ttl_expiry<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        assert!(!env.feature_flags().enable_metadata_keys_without_ttl);
        let mut space = fixture.create_impl();
        for address in 0..3 {
            space
                .write(DEFAULT_SPACE, address, Bytes::from("a"))
                .await?;
        }
        assert_ttl_state(&space, [Some("a"), Some("a"), Some("a"), None, None], 3).await?;

        env.sleep(Duration::from_millis(60)).await;
        space.write(DEFAULT_SPACE, 3, Bytes::from("b")).await?;
        assert_ttl_state(
            &space,
            [Some("a"), Some("a"), Some("a"), Some("b"), None],
            4,
        )
        .await?;

        env.sleep(Duration::from_millis(60)).await;
        assert_ttl_state(&space, [None, None, None, Some("b"), None], 0).await?;
        space.write(DEFAULT_SPACE, 0, Bytes::from("c")).await?;
        assert!(matches!(
            space.write(DEFAULT_SPACE, 3, Bytes::from("d")).await,
            Err(WriteOnceError::AddressAlreadyExists(3))
        ));
        assert_ttl_state(&space, [Some("c"), None, None, Some("b"), None], 1).await?;

        env.sleep(Duration::from_millis(150)).await;
        assert_ttl_state(&space, [None; 5], 0).await?;
        space.write(DEFAULT_SPACE, 4, Bytes::from("e")).await?;
        assert_ttl_state(&space, [None, None, None, None, Some("e")], 0).await?;
        Ok(())
    }

    /// Payload expiry must not free retained addresses or move the tail back,
    /// including when all payloads expire and a fresh client discovers the tail.
    #[scenario(sim_only, ttl_ms = 100, metadata_keys_without_ttl, retry)]
    pub async fn run_test_retained_versions_preserve_tail_after_payload_expiry<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        assert!(env.feature_flags().enable_metadata_keys_without_ttl);
        let mut writer = fixture.create_impl();
        for address in 0..3 {
            writer
                .write(DEFAULT_SPACE, address, Bytes::from("old"))
                .await?;
        }
        // Exercise the write cache and reads before advancing the storage clock.
        assert_eq!(
            writer.read(DEFAULT_SPACE, 0).await?,
            Some(Bytes::from("old"))
        );
        env.sleep(Duration::from_millis(60)).await;
        writer.write(DEFAULT_SPACE, 3, Bytes::from("live")).await?;
        env.sleep(Duration::from_millis(60)).await;

        let mut fresh = fixture.create_impl();
        for reader in [&writer, &fresh] {
            for address in 0..3 {
                assert!(matches!(reader.read(DEFAULT_SPACE, address).await,
                    Err(WriteOnceError::DataExpired(actual)) if actual == address));
            }
            assert_eq!(
                reader.read(DEFAULT_SPACE, 3).await?,
                Some(Bytes::from("live"))
            );
            assert_eq!(reader.read(DEFAULT_SPACE, 4).await?, None);
            assert_eq!(reader.tail(DEFAULT_SPACE).await?.contiguous_tail, 4);
        }
        assert!(matches!(
            fresh
                .write(DEFAULT_SPACE, 0, Bytes::from("overwrite"))
                .await,
            Err(WriteOnceError::AddressAlreadyExists(0))
        ));
        env.sleep(Duration::from_millis(100)).await;
        for address in 0..4 {
            assert!(matches!(fresh.read(DEFAULT_SPACE, address).await,
                Err(WriteOnceError::DataExpired(actual)) if actual == address));
        }
        assert_eq!(fresh.tail(DEFAULT_SPACE).await?.contiguous_tail, 4);
        fresh.write(DEFAULT_SPACE, 4, Bytes::from("after")).await?;
        assert_eq!(writer.tail(DEFAULT_SPACE).await?.contiguous_tail, 5);
        assert_eq!(
            writer.read(DEFAULT_SPACE, 4).await?,
            Some(Bytes::from("after"))
        );
        assert_eq!(fresh.read("other", 0).await?, None);
        assert_eq!(fresh.tail("other").await?.contiguous_tail, 0);
        Ok(())
    }

    // The scenarios above, through lossy storage with retries: no transient
    // error may reach the caller.

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_write_then_read_with_retry<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        run_test_write_then_read(fixture).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_read_nonexistent_with_retry<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        run_test_read_nonexistent(fixture).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_read_miss_then_write_with_retry<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        run_test_read_miss_then_write(fixture).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_space_isolation_with_retry<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        run_test_space_isolation(fixture).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_write_once_semantics_with_retry<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        run_test_write_once_semantics(fixture).await
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_different_clients_with_retry<F: WriteOnceSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        run_test_different_clients(fixture).await
    }

    /// Writers race for the same addresses, each with its own values, through
    /// lossy storage with retries. Each writer fills the current address before
    /// advancing, reading back conflicts and ambiguous writes to identify the
    /// winner. Each address has exactly one winner, whose value is stored, and
    /// no transient error reaches a writer.
    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05, retry)]
    pub async fn run_test_racing_writers_with_retry<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        const WRITERS: usize = 4;
        const ADDRESSES: u64 = 32;
        let value = |writer: usize, address: u64| Bytes::from(format!("{writer}-{address}"));

        let env = fixture.get_env();
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let mut space = fixture.create_impl();
                env.spawn(async move {
                    let mut won = Vec::new();
                    for address in 0..ADDRESSES {
                        let value = value(writer, address);
                        loop {
                            match space.write(DEFAULT_SPACE, address, value.clone()).await {
                                Ok(()) => {
                                    won.push(address);
                                    break;
                                }
                                Err(
                                    error @ (WriteOnceError::AddressAlreadyExists(_)
                                    | WriteOnceError::AmbiguousWrite(_)),
                                ) => {
                                    let stored = space.read(DEFAULT_SPACE, address).await?;
                                    ensure!(
                                        stored.is_some()
                                            || matches!(error, WriteOnceError::AmbiguousWrite(_)),
                                        "address {address} reported occupied but is empty"
                                    );
                                    let Some(stored) = stored else {
                                        continue;
                                    };
                                    if stored == value {
                                        won.push(address);
                                    }
                                    break;
                                }
                                Err(error) => bail!("writer {writer}: {error:#}"),
                            }
                        }
                    }
                    Ok(won)
                })
            })
            .collect();

        let mut winners = HashMap::new();
        for (writer, handle) in writers.into_iter().enumerate() {
            for address in handle.await.expect("writer task should complete")? {
                if let Some(other) = winners.insert(address, writer) {
                    bail!("writers {other} and {writer} both won address {address}");
                }
            }
        }

        let reader = fixture.create_impl();
        for address in 0..ADDRESSES {
            let Some(&writer) = winners.get(&address) else {
                bail!("no writer won address {address}");
            };
            assert_eq!(
                reader.read(DEFAULT_SPACE, address).await?,
                Some(value(writer, address)),
                "address {address}"
            );
        }

        Ok(())
    }
}
pub use defs::*;
