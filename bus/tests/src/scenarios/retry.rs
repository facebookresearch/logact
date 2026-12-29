/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(agentbus_retry_list)]
mod defs {
    //! AgentBus behavior under injected latency and loss with retries: reads
    //! always succeed, and appends land at most once.

    use std::collections::HashMap;
    use std::rc::Rc;
    use std::time::Duration;

    use agent_bus_proto_rust::agent_bus::*;
    use agentbus_api::AgentBus;
    use agentbus_api::AgentBusError;
    use agentbus_api::RetryConfig;
    use agentbus_api::environment::Environment;
    use agentbus_simulator::Simulator;
    use anyhow::Result;
    use conformance::ConformanceFixture;
    use rand::RngExt as _;

    use crate::common::helpers::append_string_intention;
    use crate::common::helpers::read_linearizable_snapshot;
    use crate::fixtures::AgentBusTestFixture;
    use crate::impls::retrying_agentbus::RetryingAgentBus;

    /// Longer than a request still in flight when injection stops can take to
    /// land: these scenarios' hops take at most 65s.
    const DRAIN: Duration = Duration::from_secs(120);

    /// `bus`, retrying each read up to 30 times. Each read makes several storage
    /// calls, and an attempt fails if any of them times out, so it takes more
    /// attempts than one storage call does.
    fn with_read_retries<B, E>(bus: B, env: Rc<E>) -> RetryingAgentBus<B, E> {
        let retry = RetryConfig::try_new(30, Duration::from_millis(10), Duration::from_secs(1))
            .expect("the retry policy should be valid");
        RetryingAgentBus::new(bus, env, retry)
    }

    fn texts(entries: &[BusEntry]) -> Vec<String> {
        entries
            .iter()
            .map(
                |entry| match entry.payload.as_ref().and_then(|p| p.payload.as_ref()) {
                    Some(payload::Payload::Intention(Intention {
                        intention: Some(intention::Intention::StringIntention(text)),
                        ..
                    })) => text.clone(),
                    other => panic!("expected an intention, got {other:?}"),
                },
            )
            .collect()
    }

    fn append_request(bus_id: &str, text: String) -> AppendRequest {
        AppendRequest {
            bus_id: Some(BusId {
                agent_bus_id: bus_id.to_owned(),
            }),
            payload: Some(Payload {
                payload: Some(payload::Payload::Intention(Intention {
                    intention: Some(intention::Intention::StringIntention(text)),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05)]
    pub async fn run_test_reads_under_loss_succeed<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator>,
    {
        const ENTRIES: i64 = 5;
        let env = fixture.get_env();
        let bus = with_read_retries(fixture.create_impl(), env.clone());
        let bus_id = format!("retry-{}", env.with_rng(|rng| rng.random::<u64>()));
        let id = Some(BusId {
            agent_bus_id: bus_id.clone(),
        });
        let values: Vec<String> = (0..ENTRIES).map(|i| i.to_string()).collect();

        env.latency_injector().disable();
        for value in &values {
            append_string_intention(&bus, bus_id.clone(), value.clone()).await;
        }
        env.latency_injector().enable();

        for _ in 0..20 {
            let tail = bus
                .check_tail(CheckTailRequest { bus_id: id.clone() })
                .await?;
            assert_eq!(tail.tail_position, ENTRIES);
            let poll = bus
                .poll(PollRequest {
                    bus_id: id.clone(),
                    start_log_position: 0,
                    max_entries: ENTRIES as i32,
                    filter: None,
                })
                .await?;
            assert_eq!(texts(&poll.entries), values);
            let read = bus
                .read_next(ReadNextRequest {
                    bus_id: id.clone(),
                    start_log_position: 0,
                    end_log_position: ENTRIES,
                    max_entries: ENTRIES as i32,
                    filter: None,
                })
                .await?;
            assert_eq!(texts(&read.entries), values);
            assert_eq!(read.next_start_position, ENTRIES);
        }
        Ok(())
    }

    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05)]
    pub async fn run_test_appends_under_loss_land_at_most_once<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator>,
    {
        appends_under_loss_land_at_most_once(fixture, 4, 4).await
    }

    // Clients share servers, so appends through one server run concurrently.
    #[scenario(sim_only, latency_ms = 65000, zipf = 1.2, loss = 0.05)]
    pub async fn run_test_concurrent_appends_under_loss_land_at_most_once<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator>,
    {
        appends_under_loss_land_at_most_once(fixture, 8, 2).await
    }

    /// Each of `clients` appends through one of `servers` bus instances.
    async fn appends_under_loss_land_at_most_once<F>(
        fixture: &F,
        clients: usize,
        servers: usize,
    ) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator>,
    {
        const APPENDS: usize = 16;
        let env = fixture.get_env();
        let bus_id = format!("retry-{}", env.with_rng(|rng| rng.random::<u64>()));
        let servers: Vec<_> = (0..servers)
            .map(|_| Rc::new(with_read_retries(fixture.create_impl(), env.clone())))
            .collect();

        let tasks: Vec<_> = (0..clients)
            .map(|client| {
                let (bus, bus_id) = (servers[client % servers.len()].clone(), bus_id.clone());
                env.spawn(async move {
                    let mut acked = Vec::new();
                    for i in 0..APPENDS {
                        let text = format!("{client}-{i}");
                        match bus.append(append_request(&bus_id, text.clone())).await {
                            Ok(response) => acked.push((text, response.log_position)),
                            Err(AgentBusError::Timeout(_) | AgentBusError::Unavailable(_)) => {}
                            Err(error) => panic!("append {text} failed: {error:?}"),
                        }
                        bus.check_tail(CheckTailRequest {
                            bus_id: Some(BusId {
                                agent_bus_id: bus_id.clone(),
                            }),
                        })
                        .await
                        .expect("check_tail should be retried to success");
                    }
                    acked
                })
            })
            .collect();
        let mut acked = Vec::new();
        for task in tasks {
            acked.extend(task.await?);
        }

        env.latency_injector().disable();
        env.sleep(DRAIN).await;
        let bus = fixture.create_impl();
        // Reading fails on a hole, and skips the junk that fills a failed
        // append's position.
        let (entries, tail) =
            read_linearizable_snapshot(&bus, bus_id.clone(), 0, None, &*env, None).await;
        let log = texts(&entries);
        let positions: HashMap<&str, i64> = log
            .iter()
            .zip(&entries)
            .map(|(text, entry)| {
                let header = entry.header.as_ref().expect("an entry has a header");
                (text.as_str(), header.log_position)
            })
            .collect();
        assert_eq!(
            positions.len(),
            log.len(),
            "an append landed twice: {log:?}"
        );
        for text in &log {
            let (client, i) = text.split_once('-').expect("an appended payload");
            assert!(client.parse::<usize>()? < clients && i.parse::<usize>()? < APPENDS);
        }
        for (text, position) in &acked {
            assert_eq!(positions.get(text.as_str()), Some(position));
        }

        let position = append_string_intention(&bus, bus_id, "after".to_owned()).await;
        assert_eq!(position, tail);
        Ok(())
    }
}
pub use defs::*;
