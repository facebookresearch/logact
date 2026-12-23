/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(write_once_space_fenced_list)]
mod defs {
    //! Scenarios for fenced writers sharing conditional storage.

    use std::cell::Cell;
    use std::ops::Range;
    use std::rc::Rc;
    use std::time::Duration;

    use agentbus_api::Clock;
    use agentbus_api::WriteOnceError;
    use agentbus_api::WriteOnceResult;
    use agentbus_api::WriteOnceSpace;
    use agentbus_api::environment::Environment;
    use anyhow::Result;
    use anyhow::ensure;
    use bytes::Bytes;
    use futures::StreamExt as _;
    use futures::TryStreamExt as _;
    use futures::stream;

    use crate::simulator::Simulator;
    use crate::write_once_space::fixtures::WriteOnceSpaceTestFixture;

    /// Writers take a space's fence from each other at once instead of waiting
    /// for the previous writer.
    #[scenario(sim_only)]
    pub async fn run_writers_take_over_without_waiting<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let started = env.with_clock(|clock| clock.monotonic_time());
        let (mut first, mut second) = (fixture.create_impl(), fixture.create_impl());
        first.write("bus", 0, Bytes::from("first")).await?;
        second.write("bus", 1, Bytes::from("second")).await?;
        write_exclusive(&mut first, 2, Bytes::from("first again")).await?;
        let elapsed = env
            .with_clock(|clock| clock.monotonic_time())
            .duration_since(started);
        ensure!(
            elapsed < Duration::from_millis(100),
            "three writes with two takeovers took {elapsed:?}"
        );
        for (address, value) in [(0, "first"), (1, "second"), (2, "first again")] {
            ensure!(second.read("bus", address).await? == Some(Bytes::from(value)));
        }
        Ok(())
    }

    /// A handle and its clone write a space alternately with another handle,
    /// and every write lands.
    #[scenario]
    pub async fn run_clones_and_other_writers_interleave<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Impl: Clone>,
    {
        let mut writer = fixture.create_impl();
        let mut sibling = writer.clone();
        let mut other = fixture.create_impl();
        writer.write("bus", 0, Bytes::from("a")).await?;
        other.write("bus", 1, Bytes::from("x")).await?;
        write_exclusive(&mut sibling, 2, Bytes::from("b")).await?;
        writer.write("bus", 3, Bytes::from("c")).await?;
        for (address, value) in [(0, "a"), (1, "x"), (2, "b"), (3, "c")] {
            ensure!(other.read("bus", address).await? == Some(Bytes::from(value)));
        }
        Ok(())
    }

    /// Two writers write alternate addresses of one space at the same time, so
    /// each keeps taking the fence from the other. Both finish even if a
    /// takeover interrupts a write.
    #[scenario(sim_only, latency_ms = 20)]
    pub async fn run_contending_writers_both_finish<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        const ADDRESSES: u64 = 32;
        let mut even = fixture.create_impl();
        let mut odd = fixture.create_impl();
        let window_size = even.window_size().get().min(ADDRESSES);
        let write = async |space: &mut F::Impl, addresses: Range<u64>, parity: u64| {
            for address in addresses.filter(|address| address % 2 == parity) {
                let value = Bytes::from(address.to_string());
                write_exclusive(space, address, value).await?;
            }
            anyhow::Ok(())
        };
        // The writers can overlap within a window. Finish both halves before
        // advancing so a fast writer cannot leave a hole below the next window.
        for start in (0..ADDRESSES).step_by(window_size as usize) {
            let end = (start + window_size).min(ADDRESSES);
            futures::try_join!(
                write(&mut even, start..end, 0),
                write(&mut odd, start..end, 1)
            )?;
        }
        let reader = fixture.create_impl();
        for address in 0..ADDRESSES {
            ensure!(reader.read("bus", address).await? == Some(Bytes::from(address.to_string())));
        }
        Ok(())
    }

    /// Repeats `operation` while it gives up with a retryable error.
    async fn until_available<T>(
        mut operation: impl AsyncFnMut() -> WriteOnceResult<T>,
    ) -> WriteOnceResult<T> {
        loop {
            match operation().await {
                Err(WriteOnceError::BackendUnavailable(_)) => {}
                result => return result,
            }
        }
    }

    /// Writes a filler at `address` until the address holds a value.
    async fn fill(space: &mut impl WriteOnceSpace, address: u64) -> WriteOnceResult<()> {
        let value = Bytes::from(format!("fill:{address}"));
        loop {
            match space.write("bus", address, value.clone()).await {
                Ok(()) | Err(WriteOnceError::AddressAlreadyExists(_)) => return Ok(()),
                Err(
                    WriteOnceError::AmbiguousWrite(_)
                    | WriteOnceError::Timeout(_)
                    | WriteOnceError::BackendUnavailable(_),
                ) => {}
                Err(
                    error @ (WriteOnceError::DataExpired(_) | WriteOnceError::InternalError(_)),
                ) => {
                    return Err(error);
                }
            }
        }
    }

    // These writers have an address to themselves. Retry the same value after
    // an ambiguous reply and verify the bytes if the retry finds it occupied.
    async fn write_exclusive(
        space: &mut impl WriteOnceSpace,
        address: u64,
        value: Bytes,
    ) -> WriteOnceResult<()> {
        let mut ambiguous = false;
        loop {
            let result =
                until_available(async || space.write("bus", address, value.clone()).await).await;
            match result {
                Err(WriteOnceError::AmbiguousWrite(uncertain)) if uncertain == address => {
                    ambiguous = true;
                }
                Err(WriteOnceError::AddressAlreadyExists(occupied))
                    if ambiguous && occupied == address =>
                {
                    let stored = until_available(async || space.read("bus", address).await).await?;
                    return if stored == Some(value) {
                        Ok(())
                    } else {
                        result
                    };
                }
                result => return result,
            }
        }
    }

    /// Writers race on the same addresses of one space while the network delays
    /// and loses requests. Each result agrees with what the address holds
    /// afterwards: success means the writer's value, `AddressAlreadyExists`
    /// another value, and any other definite error not the writer's value. Only
    /// `AmbiguousWrite` and `Timeout` leave the outcome open.
    #[scenario(sim_only, latency_ms = 20, loss = 0.1)]
    pub async fn run_write_outcomes_match_storage<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        const WRITERS: u64 = 3;
        const ADDRESSES: u64 = 24;
        let writes = (0..WRITERS).map(|writer| {
            let mut space = fixture.create_impl();
            async move {
                let window_size = space.window_size().get();
                let mut results: Vec<(u64, Bytes, WriteOnceResult<()>)> = Vec::new();
                for address in 0..ADDRESSES {
                    // The window assumption needs the address a window back written.
                    // It is if our write there succeeded or found it taken; else fill it.
                    if let Some(behind) = address.checked_sub(window_size)
                        && !matches!(
                            results[behind as usize].2,
                            Ok(()) | Err(WriteOnceError::AddressAlreadyExists(_))
                        )
                    {
                        fill(&mut space, behind).await?;
                    }
                    let value = Bytes::from(format!("{writer}:{address}"));
                    let result = space.write("bus", address, value.clone()).await;
                    results.push((address, value, result));
                }
                anyhow::Ok(results)
            }
        });
        let results: Vec<_> = stream::iter(writes)
            .buffer_unordered(WRITERS as usize)
            .try_collect()
            .await?;

        fixture.get_env().latency_injector().disable();
        let reader = fixture.create_impl();
        for (address, value, result) in results.into_iter().flatten() {
            let stored = reader.read("bus", address).await?;
            let holds_value = stored.as_ref() == Some(&value);
            let consistent = match &result {
                Ok(()) => holds_value,
                Err(WriteOnceError::DataExpired(_)) => false,
                Err(WriteOnceError::AddressAlreadyExists(_)) => stored.is_some() && !holds_value,
                Err(WriteOnceError::AmbiguousWrite(_) | WriteOnceError::Timeout(_)) => true,
                Err(WriteOnceError::BackendUnavailable(_) | WriteOnceError::InternalError(_)) => {
                    !holds_value
                }
            };
            ensure!(
                consistent,
                "writing {value:?} at {address} returned {result:?}, but the address holds {stored:?}"
            );
        }
        Ok(())
    }

    /// Writers race to write the same addresses of one space, some of which
    /// already hold a value. Every address keeps its first value: writes to an
    /// occupied address leave it unchanged. At most one writer can get a
    /// success reply for each free address. If none does, the address holds a
    /// value from a write with an ambiguous reply, or no value if every write
    /// to it was ambiguous.
    #[scenario(sim_only, latency_ms = 20)]
    pub async fn run_each_address_keeps_its_first_value_under_contention<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        const WRITERS: u64 = 3;
        const OCCUPIED: u64 = 6;
        const ADDRESSES: u64 = 12;
        let mut first = fixture.create_impl();
        for address in 0..OCCUPIED {
            first
                .write("bus", address, Bytes::from(format!("first:{address}")))
                .await?;
        }
        let writes = (0..WRITERS).map(|writer| {
            let mut space = fixture.create_impl();
            async move {
                let mut won = Vec::new();
                let mut ambiguous = Vec::new();
                for address in 0..ADDRESSES {
                    let value = Bytes::from(format!("{writer}:{address}"));
                    match until_available(async || space.write("bus", address, value.clone()).await)
                        .await
                    {
                        Ok(()) => won.push(address),
                        Err(WriteOnceError::AddressAlreadyExists(_)) => {}
                        Err(WriteOnceError::AmbiguousWrite(uncertain)) if uncertain == address => {
                            ambiguous.push(address);
                        }
                        Err(error) => anyhow::bail!("writer {writer} writing {address}: {error:?}"),
                    }
                }
                Ok((writer, won, ambiguous))
            }
        });
        let winners: Vec<_> = stream::iter(writes)
            .buffer_unordered(WRITERS as usize)
            .try_collect()
            .await?;

        let reader = fixture.create_impl();
        for address in 0..ADDRESSES {
            let won_by: Vec<u64> = winners
                .iter()
                .filter(|(_, won, _)| won.contains(&address))
                .map(|(writer, _, _)| *writer)
                .collect();
            let stored = reader.read("bus", address).await?;
            let expected = match won_by.as_slice() {
                [] if address < OCCUPIED => format!("first:{address}"),
                [writer] if address >= OCCUPIED => format!("{writer}:{address}"),
                [] => {
                    let explained = match &stored {
                        None => winners
                            .iter()
                            .all(|(_, _, ambiguous)| ambiguous.contains(&address)),
                        Some(value) => winners.iter().any(|(writer, _, ambiguous)| {
                            ambiguous.contains(&address) && *value == format!("{writer}:{address}")
                        }),
                    };
                    ensure!(
                        explained,
                        "no successful or ambiguous write explains {stored:?} at {address}"
                    );
                    continue;
                }
                _ => anyhow::bail!("writes to {address} succeeded for writers {won_by:?}"),
            };
            ensure!(stored == Some(Bytes::from(expected)));
        }
        Ok(())
    }

    /// Two writers take a space from each other on every write while a reader
    /// keeps querying it. Every write acknowledged or read back before a
    /// `read` or `tail` starts is visible to it.
    #[scenario(sim_only, latency_ms = 20)]
    pub async fn run_reads_see_acknowledged_writes_during_takeovers<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        const ADDRESSES: u64 = 16;
        let confirmed = Rc::new(Cell::new(0));
        let writes = {
            let confirmed = confirmed.clone();
            let mut writers = [fixture.create_impl(), fixture.create_impl()];
            async move {
                for address in 0..ADDRESSES {
                    let writer = &mut writers[(address % 2) as usize];
                    let value = Bytes::from(address.to_string());
                    write_exclusive(writer, address, value).await?;
                    confirmed.set(address + 1);
                }
                anyhow::Ok(())
            }
        };
        let reads = {
            let reader = fixture.create_impl();
            async move {
                while confirmed.get() < ADDRESSES {
                    let seen = confirmed.get();
                    if let Some(last) = seen.checked_sub(1) {
                        let value =
                            until_available(async || reader.read("bus", last).await).await?;
                        ensure!(
                            value == Some(Bytes::from(last.to_string())),
                            "a read of confirmed address {last} returned {value:?}"
                        );
                    }
                    let tail = until_available(async || reader.tail("bus").await)
                        .await?
                        .contiguous_tail;
                    ensure!(
                        tail >= seen,
                        "tail {tail} is behind {seen} confirmed writes"
                    );
                }
                Ok(())
            }
        };
        futures::try_join!(writes, reads)?;
        Ok(())
    }

    /// With a fence TTL shorter than the network latency, every fence expires
    /// before its write lands. The write must still give up quickly, with a
    /// retryable error.
    #[scenario(sim_only, ttl_ms = 1, latency_ms = 100)]
    pub async fn run_a_write_whose_fence_keeps_expiring_gives_up<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let started = env.with_clock(|clock| clock.monotonic_time());
        let result = fixture
            .create_impl()
            .write("bus", 0, Bytes::from("value"))
            .await;
        let elapsed = env
            .with_clock(|clock| clock.monotonic_time())
            .duration_since(started);
        ensure!(
            matches!(result, Ok(()) | Err(WriteOnceError::BackendUnavailable(_))),
            "unexpected result {result:?}"
        );
        ensure!(
            elapsed <= Duration::from_secs(2),
            "the write took {elapsed:?} to give up"
        );
        Ok(())
    }
}
pub use defs::*;
