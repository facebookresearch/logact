/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(conditional_write_space_test_scenarios_list)]
mod defs {
    //! Test scenarios for ConditionalWriteSpace implementations

    use std::time::Duration;

    use agentbus_api::ConditionalWriteError;
    use agentbus_api::ConditionalWriteSpace;
    use agentbus_api::FenceVersion;
    use agentbus_api::FencedConditionalWriteSpace;
    use agentbus_api::FencedWriteOutcome;
    use agentbus_api::Version;
    use agentbus_api::VersionedValue;
    use agentbus_api::WriteFence;
    use agentbus_api::environment::Environment;
    use anyhow::Result;
    use bytes::Bytes;
    use conformance::ConformanceFixture;
    use rand::RngExt as _;

    use crate::conditional_write_space::fixtures::ConditionalWriteSpaceTestFixture;
    use crate::simulator::Simulator;

    const DEFAULT_SPACE: &str = "default";
    const DEFAULT_ADDRESS: u64 = 0;

    /// Test basic write then read cycle.
    #[scenario]
    pub async fn run_test_write_then_read<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();

        let ok = client
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("hello"))
            .await?;
        assert!(ok.is_some(), "first write should succeed");

        let entry = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?;
        let entry = entry.expect("should have a value");
        assert_eq!(entry.value, Bytes::from("hello"));
        assert_eq!(
            ok,
            Some(entry.version.clone()),
            "write should return the stored version"
        );

        Ok(())
    }

    /// Test reading an empty address returns None.
    #[scenario]
    pub async fn run_test_read_nonexistent<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let client = fixture.create_impl();

        let entry = client.read(DEFAULT_SPACE, 999).await?;
        assert_eq!(entry, None);

        Ok(())
    }

    /// Test that write with expected_version=None writes to an empty address.
    #[scenario]
    pub async fn run_test_conditional_write_create<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();

        let ok = client
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("value"))
            .await?;
        assert!(
            ok.is_some(),
            "create should succeed with expected_version=None"
        );

        let entry = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?;
        let entry = entry.expect("should have a value");
        assert_eq!(entry.value, Bytes::from("value"));

        // Second write with expected_version=None should fail (address occupied)
        let ok = client
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("value2"))
            .await?;
        assert!(ok.is_none(), "duplicate create should fail");

        // Original value unchanged
        let entry = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?;
        let entry = entry.expect("should have a value");
        assert_eq!(entry.value, Bytes::from("value"));

        Ok(())
    }

    /// Test that write fails when expected_version doesn't match.
    #[scenario]
    pub async fn run_test_conditional_write_version_mismatch<
        F: ConditionalWriteSpaceTestFixture,
    >(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();

        client
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("v1"))
            .await?;

        // Write with None should fail (address is occupied)
        let ok = client
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("v2"))
            .await?;
        assert!(
            ok.is_none(),
            "write with None to occupied address should fail"
        );

        // Read the current version, then use a wrong-but-well-formed version.
        // (Implementations may reject malformed versions with an error rather than
        // returning false, so we use an 8-byte value that simply won't match.)
        let entry = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        let mut bad_version = entry.version.clone();
        bad_version.0 = Bytes::from(999u64.to_be_bytes().to_vec());
        let ok = client
            .write(
                DEFAULT_SPACE,
                DEFAULT_ADDRESS,
                Some(bad_version),
                Bytes::from("v2"),
            )
            .await?;
        assert!(ok.is_none(), "write with wrong version should fail");

        // Value unchanged
        let entry = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(entry.value, Bytes::from("v1"));

        Ok(())
    }

    /// Test that write with the correct version updates the value and version.
    #[scenario]
    pub async fn run_test_conditional_write_update<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();

        client
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("v1"))
            .await?;

        let v1 = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        let ok = client
            .write(
                DEFAULT_SPACE,
                DEFAULT_ADDRESS,
                Some(v1.version.clone()),
                Bytes::from("v2"),
            )
            .await?;
        assert!(ok.is_some(), "update with correct version should succeed");

        let v2 = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(v2.value, Bytes::from("v2"));
        assert_eq!(ok, Some(v2.version.clone()));
        assert_ne!(
            v2.version, v1.version,
            "an update should change the version"
        );

        let ok = client
            .write(
                DEFAULT_SPACE,
                DEFAULT_ADDRESS,
                Some(v2.version.clone()),
                Bytes::from("v3"),
            )
            .await?;
        assert!(
            ok.is_some(),
            "second update with correct version should succeed"
        );

        let v3 = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(v3.value, Bytes::from("v3"));
        assert_eq!(ok, Some(v3.version.clone()));
        assert_ne!(
            v3.version, v2.version,
            "an update should change the version"
        );

        Ok(())
    }

    /// Versions returned by `write` are the stored versions, can be used for the
    /// next write without reading, and never repeat at an address. A superseded
    /// version is rejected.
    #[scenario]
    pub async fn run_test_write_returns_usable_versions<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();
        let mut versions: Vec<Version> = Vec::new();
        for round in 0..5 {
            let value = Bytes::from(format!("v{round}"));
            let version = client
                .write(
                    DEFAULT_SPACE,
                    DEFAULT_ADDRESS,
                    versions.last().cloned(),
                    value.clone(),
                )
                .await?
                .expect("a write with the returned version should succeed");
            let stored = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
            assert_eq!(
                stored,
                VersionedValue {
                    version: version.clone(),
                    value
                }
            );
            assert!(!versions.contains(&version), "versions must not repeat");
            versions.push(version);
        }

        let stale = versions[versions.len() - 2].clone();
        let ok = client
            .write(
                DEFAULT_SPACE,
                DEFAULT_ADDRESS,
                Some(stale),
                Bytes::from("stale"),
            )
            .await?;
        assert!(ok.is_none(), "a superseded version should be rejected");
        assert_eq!(
            client
                .read(DEFAULT_SPACE, DEFAULT_ADDRESS)
                .await?
                .unwrap()
                .version,
            versions[versions.len() - 1]
        );
        Ok(())
    }

    /// Test that two clients sharing state see each other's writes.
    #[scenario]
    pub async fn run_test_different_clients<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client1 = fixture.create_impl();
        let mut client2 = fixture.create_impl();

        client1
            .write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("from_c1"))
            .await?;

        // client2 sees client1's write
        let entry = client2.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(entry.value, Bytes::from("from_c1"));

        // client2 can update
        let ok = client2
            .write(
                DEFAULT_SPACE,
                DEFAULT_ADDRESS,
                Some(entry.version),
                Bytes::from("from_c2"),
            )
            .await?;
        assert!(ok.is_some());

        // client1 sees client2's update
        let entry = client1.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(entry.value, Bytes::from("from_c2"));

        Ok(())
    }

    /// Two tasks race to create the same address; exactly one succeeds.
    /// Sim-only: spawns via the simulator's deterministic scheduler (`Simulator::spawn`).
    #[scenario(sim_only)]
    pub async fn run_test_concurrent_writes<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = agentbus_simulator::Simulator>,
        F::Impl: ConditionalWriteSpace + Clone + 'static,
    {
        let reg = fixture.create_impl();
        let mut reg1 = reg.clone();
        let mut reg2 = reg.clone();
        let env = fixture.get_env();

        let h1 = env.spawn(async move {
            reg1.write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("r1"))
                .await
                .unwrap()
                .is_some()
        });
        let h2 = env.spawn(async move {
            reg2.write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("r2"))
                .await
                .unwrap()
                .is_some()
        });

        let ok1 = h1.await.expect("task 1 should complete");
        let ok2 = h2.await.expect("task 2 should complete");
        assert_concurrent_create(&reg, ok1, ok2).await
    }

    /// Integration counterpart of `run_test_concurrent_writes`: two real writers
    /// race via a `LocalSet` + `tokio::task::spawn_local` (the backends are
    /// `!Send`), exercising the real backend's compare-and-swap under contention.
    #[scenario(int_only)]
    pub async fn run_test_concurrent_writes_integration<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let reg = fixture.create_impl();
        let mut reg1 = reg.clone();
        let mut reg2 = reg.clone();

        let (ok1, ok2) = tokio::task::LocalSet::new()
            .run_until(async move {
                let h1 = tokio::task::spawn_local(async move {
                    reg1.write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("r1"))
                        .await
                        .unwrap()
                        .is_some()
                });
                let h2 = tokio::task::spawn_local(async move {
                    reg2.write(DEFAULT_SPACE, DEFAULT_ADDRESS, None, Bytes::from("r2"))
                        .await
                        .unwrap()
                        .is_some()
                });
                (
                    h1.await.expect("task 1 should complete"),
                    h2.await.expect("task 2 should complete"),
                )
            })
            .await;

        assert_concurrent_create(&reg, ok1, ok2).await
    }

    /// Shared assertion for the concurrent-create race: exactly one writer wins,
    /// and the stored value is the winner's.
    async fn assert_concurrent_create<I: ConditionalWriteSpace>(
        reg: &I,
        ok1: bool,
        ok2: bool,
    ) -> Result<()> {
        assert!(ok1 ^ ok2, "exactly one concurrent create should succeed");

        let entry = reg
            .read(DEFAULT_SPACE, DEFAULT_ADDRESS)
            .await?
            .expect("address should have a value");
        if ok1 {
            assert_eq!(entry.value, Bytes::from("r1"));
        } else {
            assert_eq!(entry.value, Bytes::from("r2"));
        }
        Ok(())
    }

    /// Multiple clients concurrently do read-then-conditional-write, racing on the
    /// same address. Invariant: the final payload equals the total successful writes
    /// across all clients, proving no write was lost or double-counted.
    /// Sim-only: spawns via the simulator's deterministic scheduler (`Simulator::spawn`).
    #[scenario(sim_only)]
    pub async fn run_test_multi_task_version_consistency<F>(fixture: &F) -> Result<()>
    where
        F: ConformanceFixture<Env = agentbus_simulator::Simulator>,
        F::Impl: ConditionalWriteSpace + Clone + 'static,
    {
        let reg = fixture.create_impl();
        let env = fixture.get_env();
        let num_clients = 5;
        let rounds: u64 = 10;

        let mut handles = Vec::new();
        for _ in 0..num_clients {
            handles.push(env.spawn(run_version_client(reg.clone(), rounds)));
        }

        let mut total_successes = 0u64;
        for handle in handles {
            total_successes += handle.await.expect("client task should complete");
        }
        assert_version_consistency(&reg, total_successes).await
    }

    /// Integration counterpart of `run_test_multi_task_version_consistency`: the
    /// same read-then-conditional-write race against a real backend, driven on a
    /// `LocalSet` via `tokio::task::spawn_local` (the backends are `!Send`).
    #[scenario(int_only)]
    pub async fn run_test_multi_task_version_consistency_integration<
        F: ConditionalWriteSpaceTestFixture,
    >(
        fixture: &F,
    ) -> Result<()> {
        let reg = fixture.create_impl();
        let num_clients = 5;
        let rounds: u64 = 10;

        let clients: Vec<_> = (0..num_clients).map(|_| reg.clone()).collect();
        let total_successes = tokio::task::LocalSet::new()
            .run_until(async move {
                let handles: Vec<_> = clients
                    .into_iter()
                    .map(|client| tokio::task::spawn_local(run_version_client(client, rounds)))
                    .collect();
                let mut total = 0u64;
                for handle in handles {
                    total += handle.await.expect("client task should complete");
                }
                total
            })
            .await;
        assert_version_consistency(&reg, total_successes).await
    }

    /// One client's read-then-conditional-write loop; returns how many of its writes
    /// won the CAS. Shared by the sim and integration variants above.
    async fn run_version_client<I: ConditionalWriteSpace>(mut client: I, rounds: u64) -> u64 {
        let mut successes = 0u64;
        for _ in 0..rounds {
            let current = client.read(DEFAULT_SPACE, DEFAULT_ADDRESS).await.unwrap();
            let (version, count) = match &current {
                Some(v) => {
                    let c: u64 = std::str::from_utf8(&v.value).unwrap().parse().unwrap();
                    (Some(v.version.clone()), c)
                }
                None => (None, 0),
            };
            let ok = client
                .write(
                    DEFAULT_SPACE,
                    DEFAULT_ADDRESS,
                    version,
                    Bytes::from(format!("{}", count + 1)),
                )
                .await
                .unwrap();
            if ok.is_some() {
                successes += 1;
            }
        }
        successes
    }

    /// Shared assertion: the stored count equals the total successful writes.
    async fn assert_version_consistency<I: ConditionalWriteSpace>(
        reg: &I,
        total_successes: u64,
    ) -> Result<()> {
        let entry = reg
            .read(DEFAULT_SPACE, DEFAULT_ADDRESS)
            .await?
            .expect("at least one write should have succeeded");
        let final_count: u64 = std::str::from_utf8(&entry.value).unwrap().parse().unwrap();
        assert_eq!(
            final_count, total_successes,
            "stored count must equal total successful writes"
        );
        Ok(())
    }

    /// Test that different space_ids are isolated: writes in one space do not
    /// affect reads in another, even at the same address.
    #[scenario]
    pub async fn run_test_space_id_isolation<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();

        let ok = client
            .write("space_a", DEFAULT_ADDRESS, None, Bytes::from("in_a"))
            .await?;
        assert!(ok.is_some(), "write to space_a should succeed");

        // Same address in space_b is unaffected
        let entry = client.read("space_b", DEFAULT_ADDRESS).await?;
        assert_eq!(entry, None, "space_b should be empty");

        // Writing to space_b with expected_version=None must succeed
        let ok = client
            .write("space_b", DEFAULT_ADDRESS, None, Bytes::from("in_b"))
            .await?;
        assert!(
            ok.is_some(),
            "write to space_b should succeed independently"
        );

        // Each space holds its own value
        let entry_a = client.read("space_a", DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(entry_a.value, Bytes::from("in_a"));

        let entry_b = client.read("space_b", DEFAULT_ADDRESS).await?.unwrap();
        assert_eq!(entry_b.value, Bytes::from("in_b"));

        Ok(())
    }

    #[scenario]
    pub async fn run_test_tail<F: ConditionalWriteSpaceTestFixture>(fixture: &F) -> Result<()> {
        let mut client = fixture.create_impl();

        let tail = client.tail(DEFAULT_SPACE).await?;
        assert_eq!(tail.contiguous_tail, 0, "empty space should have tail 0");
        assert!(tail.written_after_tail.is_empty());

        let version = client
            .write(DEFAULT_SPACE, 0, None, Bytes::from("a"))
            .await?
            .expect("first write should succeed");
        let tail = client.tail(DEFAULT_SPACE).await?;
        assert_eq!(
            tail.contiguous_tail, 1,
            "after writing addr 0, tail should be 1"
        );

        client
            .write(DEFAULT_SPACE, 1, None, Bytes::from("b"))
            .await?;
        let tail = client.tail(DEFAULT_SPACE).await?;
        assert_eq!(
            tail.contiguous_tail, 2,
            "after writing addrs 0 and 1, tail should be 2"
        );

        client
            .write(DEFAULT_SPACE, 0, Some(version), Bytes::from("a2"))
            .await?
            .expect("overwrite should succeed");
        let tail = client.tail(DEFAULT_SPACE).await?;
        assert_eq!(
            tail.contiguous_tail, 2,
            "overwriting existing addr should not change tail"
        );

        // Skip addr 2, write addr 3 — tail stops at first gap
        client
            .write(DEFAULT_SPACE, 3, None, Bytes::from("d"))
            .await?;
        let tail = client.tail(DEFAULT_SPACE).await?;
        assert_eq!(
            tail.contiguous_tail, 2,
            "tail should stop at first gap (addr 2)"
        );
        assert_eq!(tail.written_after_tail, [3].into());

        Ok(())
    }

    /// Check tail against the first hole in a random pattern of writes
    /// within the configured window.
    #[scenario]
    pub async fn run_test_tail_with_holes<F: ConditionalWriteSpaceTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let mut client = fixture.create_impl();
        let env = fixture.get_env();

        const NUM_ADDRESSES: u64 = 50;
        let window_start = NUM_ADDRESSES.saturating_sub(client.window_size().get());

        let mut written = vec![false; NUM_ADDRESSES as usize];
        for addr in 0..NUM_ADDRESSES {
            if addr < window_start || env.with_rng(|rng| rng.random_bool(0.7)) {
                client
                    .write(DEFAULT_SPACE, addr, None, Bytes::from(format!("{}", addr)))
                    .await?;
                written[addr as usize] = true;
            }
        }

        let contiguous_tail = written.iter().position(|&w| !w).unwrap_or(written.len()) as u64;

        let written_after_tail = written
            .into_iter()
            .enumerate()
            .skip(contiguous_tail as usize)
            .filter_map(|(address, is_written)| is_written.then_some(address as u64))
            .collect();

        let tail = client.tail(DEFAULT_SPACE).await?;
        assert_eq!(tail.contiguous_tail, contiguous_tail);
        assert_eq!(tail.written_after_tail, written_after_tail);

        Ok(())
    }

    const FENCED_ADDRESS: u64 = 0;

    async fn write_fence<C: FencedConditionalWriteSpace>(
        client: &mut C,
        space_id: &str,
        expected_version: Option<FenceVersion>,
        value: &'static str,
    ) -> Result<WriteFence> {
        let fence = client
            .write_fence(space_id, expected_version, Bytes::from(value))
            .await?
            .expect("fence write should succeed");
        assert_eq!(
            fence.value,
            Bytes::from(value),
            "should return the written value"
        );
        Ok(fence)
    }

    async fn write_fenced_at<C: FencedConditionalWriteSpace>(
        client: &mut C,
        fence: &WriteFence,
        expected_version: Option<Version>,
        value: &'static str,
    ) -> Result<FencedWriteOutcome> {
        Ok(client
            .write_fenced(
                DEFAULT_SPACE,
                FENCED_ADDRESS,
                expected_version,
                Bytes::from(value),
                &fence.version,
            )
            .await?)
    }

    /// The fence slot is a conditional register beside the space's addresses:
    /// it is invisible to `read` and `tail`, and fenced data looks like data
    /// written by `write`.
    #[scenario]
    pub async fn run_test_fence_slot_is_separate_from_addresses<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        assert_eq!(client.read_fence(DEFAULT_SPACE).await?, None);
        let fence = write_fence(&mut client, DEFAULT_SPACE, None, "lease-a").await?;
        assert_eq!(
            client
                .write_fence(DEFAULT_SPACE, None, Bytes::from("lease-b"))
                .await?,
            None,
            "an occupied fence slot must reject an insert"
        );
        assert_eq!(client.read_fence(DEFAULT_SPACE).await?, Some(fence.clone()));
        assert_eq!(client.read(DEFAULT_SPACE, 0).await?, None);
        assert_eq!(
            client.tail(DEFAULT_SPACE).await?.contiguous_tail,
            0,
            "the fence slot must not count as an address"
        );

        assert!(
            matches!(
                write_fenced_at(&mut client, &fence, None, "data").await?,
                FencedWriteOutcome::Written(_)
            ),
            "a matching fence should allow the insert"
        );
        client
            .write(DEFAULT_SPACE, 1, None, Bytes::from("plain"))
            .await?
            .expect("plain writes share the space");
        assert_eq!(client.tail(DEFAULT_SPACE).await?.contiguous_tail, 2);
        for (address, value) in [(0, "data"), (1, "plain")] {
            assert_eq!(
                client
                    .read(DEFAULT_SPACE, address)
                    .await?
                    .map(|entry| entry.value),
                Some(Bytes::from(value))
            );
        }
        let replaced = write_fence(
            &mut client,
            DEFAULT_SPACE,
            Some(fence.version.clone()),
            "lease-b",
        )
        .await?;
        assert_eq!(client.read_fence(DEFAULT_SPACE).await?, Some(replaced));
        assert_eq!(
            client
                .read(DEFAULT_SPACE, 0)
                .await?
                .map(|entry| entry.value),
            Some(Bytes::from("data")),
            "replacing the fence must not touch addresses"
        );
        Ok(())
    }

    /// Replacing the fence with a superseded version fails and leaves the slot
    /// unchanged, so a holder that read an old fence cannot take it over.
    #[scenario]
    pub async fn run_test_write_fence_rejects_stale_version<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        let stale = write_fence(&mut client, DEFAULT_SPACE, None, "lease-a").await?;
        let current = write_fence(
            &mut client,
            DEFAULT_SPACE,
            Some(stale.version.clone()),
            "lease-b",
        )
        .await?;

        assert_eq!(
            client
                .write_fence(DEFAULT_SPACE, Some(stale.version), Bytes::from("lease-c"))
                .await?,
            None,
            "a superseded fence version must reject the replace"
        );
        assert_eq!(
            client.read_fence(DEFAULT_SPACE).await?,
            Some(current),
            "a rejected replace must not change the fence"
        );
        Ok(())
    }

    /// A fenced insert succeeds at an empty address while the fence is at the
    /// expected version, and returns the stored version.
    #[scenario]
    pub async fn run_test_write_fenced_inserts_while_fence_matches<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        let fence = write_fence(&mut client, DEFAULT_SPACE, None, "lease-a").await?;

        let version = write_fenced_at(&mut client, &fence, None, "data").await?;

        let entry = client
            .read(DEFAULT_SPACE, FENCED_ADDRESS)
            .await?
            .expect("a matching fence should allow the insert");
        assert_eq!(entry.value, Bytes::from("data"));
        assert_eq!(
            version,
            FencedWriteOutcome::Written(entry.version),
            "should return the stored version"
        );
        assert_eq!(
            client.read_fence(DEFAULT_SPACE).await?,
            Some(fence),
            "a fenced insert must not change the fence"
        );
        Ok(())
    }

    /// A fenced insert fails without side effects when the fence's version
    /// differs from the expected one. Rewriting the fence with the same value
    /// still changes its version, so an old holder stays fenced out.
    #[scenario]
    pub async fn run_test_write_fenced_rejects_stale_fence<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        let stale = write_fence(&mut client, DEFAULT_SPACE, None, "lease-a").await?;
        let current = write_fence(
            &mut client,
            DEFAULT_SPACE,
            Some(stale.version.clone()),
            "lease-a",
        )
        .await?;

        assert_eq!(
            write_fenced_at(&mut client, &stale, None, "stale-version").await?,
            FencedWriteOutcome::FenceMismatch,
            "a superseded fence version must reject the insert"
        );

        assert_eq!(client.read(DEFAULT_SPACE, FENCED_ADDRESS).await?, None);
        assert_eq!(
            client.read_fence(DEFAULT_SPACE).await?,
            Some(current.clone()),
            "rejected inserts must not change the fence"
        );
        assert!(
            matches!(
                write_fenced_at(&mut client, &current, None, "current").await?,
                FencedWriteOutcome::Written(_)
            ),
            "the current fence should still allow the insert"
        );
        Ok(())
    }

    /// A fenced insert never overwrites an occupied address, even with a
    /// matching fence.
    #[scenario]
    pub async fn run_test_write_fenced_rejects_occupied_address<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        let fence = write_fence(&mut client, DEFAULT_SPACE, None, "lease-a").await?;
        let existing = client
            .write(DEFAULT_SPACE, FENCED_ADDRESS, None, Bytes::from("existing"))
            .await?
            .expect("first write should succeed");

        assert_eq!(
            write_fenced_at(&mut client, &fence, None, "replacement").await?,
            FencedWriteOutcome::AddressConflict
        );
        assert_eq!(
            client.read(DEFAULT_SPACE, FENCED_ADDRESS).await?,
            Some(VersionedValue {
                version: existing,
                value: Bytes::from("existing"),
            }),
            "a rejected insert must not change the occupied address"
        );
        Ok(())
    }

    /// A fenced write with an expected version replaces the address only while
    /// both the address and the fence are at their expected versions.
    #[scenario]
    pub async fn run_test_write_fenced_compares_address_version<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        let lease_a = write_fence(&mut client, DEFAULT_SPACE, None, "lease-a").await?;
        let FencedWriteOutcome::Written(first) =
            write_fenced_at(&mut client, &lease_a, None, "first").await?
        else {
            panic!("insert should succeed");
        };
        let FencedWriteOutcome::Written(second) =
            write_fenced_at(&mut client, &lease_a, Some(first.clone()), "second").await?
        else {
            panic!("a matching address version should allow the replace");
        };
        assert_eq!(
            write_fenced_at(&mut client, &lease_a, Some(first.clone()), "stale-address").await?,
            FencedWriteOutcome::AddressConflict,
            "a superseded address version must reject the replace"
        );

        let lease_b = write_fence(
            &mut client,
            DEFAULT_SPACE,
            Some(lease_a.version.clone()),
            "lease-b",
        )
        .await?;
        assert_eq!(
            write_fenced_at(&mut client, &lease_a, Some(second.clone()), "stale-fence").await?,
            FencedWriteOutcome::FenceMismatch,
            "a superseded fence must reject the replace"
        );
        assert_eq!(
            write_fenced_at(&mut client, &lease_a, Some(first), "stale-both").await?,
            FencedWriteOutcome::FenceMismatch,
            "a stale fence takes precedence over a stale address version"
        );
        let FencedWriteOutcome::Written(third) =
            write_fenced_at(&mut client, &lease_b, Some(second), "third").await?
        else {
            panic!("the current fence should allow the replace");
        };
        assert_eq!(
            client.read(DEFAULT_SPACE, FENCED_ADDRESS).await?,
            Some(VersionedValue {
                version: third,
                value: Bytes::from("third"),
            })
        );
        Ok(())
    }

    /// The fence's version and metadata-only payload survive entry TTLs.
    #[scenario(sim_only, ttl_ms = 100)]
    pub async fn run_test_fence_survives_payload_expiry<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
    {
        let env = fixture.get_env();
        let mut writer = fixture.create_impl();
        let fence = write_fence(&mut writer, DEFAULT_SPACE, None, "lease-a").await?;
        assert!(matches!(
            writer
                .write_fenced(DEFAULT_SPACE, 0, None, Bytes::from("data"), &fence.version,)
                .await?,
            FencedWriteOutcome::Written(_)
        ));
        env.sleep(Duration::from_millis(120)).await;
        let mut fresh = fixture.create_impl();
        assert!(matches!(
            fresh.read(DEFAULT_SPACE, 0).await,
            Err(ConditionalWriteError::DataExpired(0))
        ));
        assert_eq!(fresh.read_fence(DEFAULT_SPACE).await?, Some(fence.clone()));
        assert!(matches!(
            fresh
                .write_fenced(
                    DEFAULT_SPACE,
                    1,
                    None,
                    Bytes::from("after expiry"),
                    &fence.version,
                )
                .await?,
            FencedWriteOutcome::Written(_)
        ));
        Ok(())
    }

    /// Versions remain conditional-write guards after payload expiry. Fence
    /// payloads contain coordination metadata and must survive too.
    #[scenario(sim_only, ttl_ms = 100)]
    pub async fn run_test_retained_metadata_after_payload_expiry<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Env = Simulator, Impl: FencedConditionalWriteSpace>,
    {
        let env = fixture.get_env();
        let mut writer = fixture.create_impl();
        let fence = write_fence(&mut writer, DEFAULT_SPACE, None, "lease-a").await?;
        let plain_version = writer
            .write(DEFAULT_SPACE, 0, None, Bytes::from("plain"))
            .await?
            .expect("insert should succeed");
        let FencedWriteOutcome::Written(fenced_version) = writer
            .write_fenced(
                DEFAULT_SPACE,
                1,
                None,
                Bytes::from("fenced"),
                &fence.version,
            )
            .await?
        else {
            panic!("fenced insert should succeed");
        };
        env.sleep(Duration::from_millis(120)).await;

        let mut fresh = fixture.create_impl();
        for reader in [&writer, &fresh] {
            for address in 0..2 {
                assert!(matches!(reader.read(DEFAULT_SPACE, address).await,
                    Err(ConditionalWriteError::DataExpired(actual)) if actual == address));
            }
            assert_eq!(reader.read(DEFAULT_SPACE, 2).await?, None);
            assert_eq!(reader.read_fence(DEFAULT_SPACE).await?, Some(fence.clone()));
            assert_eq!(reader.tail(DEFAULT_SPACE).await?.contiguous_tail, 2);
        }
        assert_eq!(
            fresh
                .write(DEFAULT_SPACE, 0, None, Bytes::from("overwrite"))
                .await?,
            None
        );
        assert_eq!(
            fresh
                .write_fenced(
                    DEFAULT_SPACE,
                    1,
                    None,
                    Bytes::from("overwrite"),
                    &fence.version
                )
                .await?,
            FencedWriteOutcome::AddressConflict
        );
        // Retention must not prevent replacing data with its retained version.
        let next = fresh
            .write(
                DEFAULT_SPACE,
                0,
                Some(plain_version.clone()),
                Bytes::from("new"),
            )
            .await?
            .expect("retained version should match");
        assert_eq!(
            fresh
                .write(DEFAULT_SPACE, 0, Some(plain_version), Bytes::from("stale"))
                .await?,
            None
        );
        let FencedWriteOutcome::Written(_) = fresh
            .write_fenced(
                DEFAULT_SPACE,
                1,
                Some(fenced_version),
                Bytes::from("new fenced"),
                &fence.version,
            )
            .await?
        else {
            panic!("retained fenced version should match");
        };
        assert_eq!(
            fresh.read(DEFAULT_SPACE, 0).await?,
            Some(VersionedValue {
                version: next,
                value: Bytes::from("new")
            })
        );
        assert!(matches!(
            fresh
                .write_fenced(DEFAULT_SPACE, 2, None, Bytes::from("after"), &fence.version)
                .await?,
            FencedWriteOutcome::Written(_)
        ));
        assert_eq!(fresh.tail(DEFAULT_SPACE).await?.contiguous_tail, 3);

        // A permanent fence can still be replaced, invalidating the old writer.
        let replacement = write_fence(
            &mut fresh,
            DEFAULT_SPACE,
            Some(fence.version.clone()),
            "lease-b",
        )
        .await?;
        assert_eq!(
            writer
                .write_fenced(DEFAULT_SPACE, 3, None, Bytes::from("stale"), &fence.version)
                .await?,
            FencedWriteOutcome::FenceMismatch
        );
        env.sleep(Duration::from_millis(120)).await;
        assert_eq!(writer.read_fence(DEFAULT_SPACE).await?, Some(replacement));
        assert!(matches!(
            writer.read(DEFAULT_SPACE, 0).await,
            Err(ConditionalWriteError::DataExpired(0))
        ));
        assert_eq!(writer.tail(DEFAULT_SPACE).await?.contiguous_tail, 3);
        Ok(())
    }

    /// A fenced insert fails when the target space has no fence, even if another
    /// space holds an identical fence.
    #[scenario]
    pub async fn run_test_write_fenced_rejects_missing_fence<F>(fixture: &F) -> Result<()>
    where
        F: ConditionalWriteSpaceTestFixture<Impl: FencedConditionalWriteSpace>,
    {
        let mut client = fixture.create_impl();
        let elsewhere = write_fence(&mut client, "other", None, "lease-a").await?;

        assert_eq!(
            write_fenced_at(&mut client, &elsewhere, None, "data").await?,
            FencedWriteOutcome::FenceMismatch
        );
        assert_eq!(client.read(DEFAULT_SPACE, FENCED_ADDRESS).await?, None);
        assert_eq!(client.read_fence(DEFAULT_SPACE).await?, None);
        Ok(())
    }
}
pub use defs::*;
