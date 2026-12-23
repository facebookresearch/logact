/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(agentbus_ttl_list)]
mod defs {
    //! AgentBus behavior when entries expire underneath it, selected with
    //! `ttl_ms = <int>`.

    use std::time::Duration;

    use agent_bus_proto_rust::agent_bus::*;
    use agentbus_api::AgentBus;
    use agentbus_api::AgentBusError;
    use agentbus_api::BusResult;
    use agentbus_api::WriteOnceError;
    use agentbus_api::environment::Environment;
    use anyhow::Result;
    use rand::RngExt as _;

    use crate::common::helpers::append_string_intention;
    use crate::fixtures::TailWindowFixture;
    use crate::simulator::Simulator;

    fn positions(entries: &[BusEntry]) -> Vec<i64> {
        entries
            .iter()
            .filter_map(|entry| entry.header.as_ref().map(|header| header.log_position))
            .collect()
    }

    #[scenario(sim_only, ttl_ms = 1000)]
    pub async fn run_test_expired_entries_are_not_found<F: TailWindowFixture>(
        fixture: &F,
    ) -> Result<()> {
        let env = fixture.get_env();
        let bus = fixture.create_impl();
        let bus_id = format!("ttl-{}", env.with_rng(|rng| rng.random::<u64>()));
        for position in 0..3 {
            append_string_intention(&bus, bus_id.clone(), position.to_string()).await;
        }
        env.sleep(Duration::from_millis(600)).await;
        // A tail window of entries survives, so the bus finds the tail above them.
        let surviving = 3..3 + fixture.tail_window_size() as i64;
        for position in surviving.clone() {
            append_string_intention(&bus, bus_id.clone(), position.to_string()).await;
        }
        env.sleep(Duration::from_millis(600)).await;

        let id = Some(BusId {
            agent_bus_id: bus_id.clone(),
        });
        let tail = bus
            .check_tail(CheckTailRequest { bus_id: id.clone() })
            .await?
            .tail_position;
        assert_eq!(tail, surviving.end);
        for filter in [
            None,
            Some(PayloadTypeFilter {
                payload_types: vec![SelectivePollType::Vote as i32],
            }),
        ] {
            assert!(matches!(
                bus.read_next(ReadNextRequest {
                    bus_id: id.clone(),
                    start_log_position: 0,
                    end_log_position: tail,
                    max_entries: 10,
                    filter: filter.clone(),
                })
                .await,
                Err(AgentBusError::PositionNotFound(_))
            ));
            assert!(matches!(
                bus.poll(PollRequest {
                    bus_id: id.clone(),
                    start_log_position: 0,
                    max_entries: 10,
                    filter: filter.clone(),
                })
                .await,
                Err(AgentBusError::PositionNotFound(_))
            ));
        }
        let read = bus
            .read_next(ReadNextRequest {
                bus_id: id.clone(),
                start_log_position: surviving.start,
                end_log_position: tail,
                max_entries: 10,
                ..Default::default()
            })
            .await?;
        assert_eq!(positions(&read.entries), Vec::from_iter(surviving.clone()));
        assert_eq!(read.next_start_position, tail);
        let polled = bus
            .poll(PollRequest {
                bus_id: id,
                start_log_position: surviving.start,
                max_entries: 10,
                ..Default::default()
            })
            .await?;
        assert_eq!(positions(&polled.entries), Vec::from_iter(surviving));
        assert_eq!(
            append_string_intention(&bus, bus_id, tail.to_string()).await,
            tail
        );
        Ok(())
    }

    #[scenario(sim_only, ttl_ms = 1000)]
    pub async fn run_test_append_discovers_surviving_tail_after_expiry<F: TailWindowFixture>(
        fixture: &F,
    ) -> Result<()> {
        let env = fixture.get_env();
        let bus = fixture.create_impl();
        let append = async |bus: &F::Impl, bus_id: &str, position: i64| {
            append_string_intention(bus, bus_id.to_owned(), position.to_string()).await
        };
        for position in 0..2 {
            assert_eq!(append(&bus, "a", position).await, position);
        }
        env.sleep(Duration::from_millis(600)).await;
        // A tail window of entries survives, so the bus finds the tail above them.
        let surviving = 2..2 + fixture.tail_window_size() as i64;
        for position in surviving.clone() {
            assert_eq!(append(&bus, "a", position).await, position);
        }
        env.sleep(Duration::from_millis(600)).await;

        let fresh = fixture.create_impl();
        let tail = surviving.end;
        assert_eq!(
            append(&fresh, "a", tail).await,
            tail,
            "a fresh writer must discover the surviving suffix before writing"
        );
        assert_eq!(append(&bus, "b", 0).await, 0);
        assert_eq!(
            append(&bus, "a", tail + 1).await,
            tail + 1,
            "a writer must follow the surviving tail without reclaiming expired positions"
        );
        assert!(matches!(
            bus.read_next(ReadNextRequest {
                bus_id: Some(BusId {
                    agent_bus_id: "a".to_owned(),
                }),
                start_log_position: 0,
                end_log_position: 1,
                max_entries: 1,
                ..Default::default()
            })
            .await,
            Err(AgentBusError::PositionNotFound(_))
        ));
        let read = bus
            .read_next(ReadNextRequest {
                bus_id: Some(BusId {
                    agent_bus_id: "a".to_owned(),
                }),
                start_log_position: surviving.start,
                end_log_position: tail + 2,
                max_entries: 10,
                ..Default::default()
            })
            .await?;
        assert_eq!(
            positions(&read.entries),
            Vec::from_iter(surviving.start..tail + 2)
        );
        Ok(())
    }

    /// All payloads expire, yet both an existing bus and a fresh server must
    /// retain the tail and append at new positions. Filtered reads cannot skip
    /// expired history or turn it into an empty successful response.
    #[scenario(sim_only, ttl_ms = 1000, retry)]
    pub async fn run_test_payload_expiry_preserves_tail<F>(fixture: &F) -> Result<()>
    where
        F: TailWindowFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let bus = fixture.create_impl();
        let id = Some(BusId {
            agent_bus_id: "retained".to_owned(),
        });
        for position in 0..3 {
            assert_eq!(
                append_string_intention(&bus, "retained".to_owned(), position.to_string()).await,
                position
            );
        }
        // Warm any read/write caches before actual simulator-clock expiry.
        assert_eq!(
            bus.poll(PollRequest {
                bus_id: id.clone(),
                max_entries: 3,
                ..Default::default()
            })
            .await?
            .entries
            .len(),
            3
        );
        env.sleep(Duration::from_millis(1200)).await;
        let fresh = fixture.create_impl();
        for reader in [&bus, &fresh] {
            assert_eq!(
                reader
                    .check_tail(CheckTailRequest { bus_id: id.clone() })
                    .await?
                    .tail_position,
                3
            );
            for filter in [
                None,
                Some(PayloadTypeFilter {
                    payload_types: vec![SelectivePollType::Vote as i32],
                }),
            ] {
                for result in expired_read_results(reader, "retained", filter).await {
                    assert!(
                        matches!(result, Err(AgentBusError::PositionNotFound(_))),
                        "expired history must fail: {result:?}"
                    );
                }
            }
        }
        assert_eq!(
            append_string_intention(&fresh, "retained".to_owned(), "fresh".to_owned()).await,
            3
        );
        assert_eq!(
            append_string_intention(&bus, "retained".to_owned(), "existing".to_owned()).await,
            4
        );
        assert_eq!(
            bus.check_tail(CheckTailRequest { bus_id: id.clone() })
                .await?
                .tail_position,
            5
        );
        let read = fresh
            .read_next(ReadNextRequest {
                bus_id: id.clone(),
                start_log_position: 3,
                end_log_position: 5,
                max_entries: 2,
                ..Default::default()
            })
            .await?;
        assert_eq!(positions(&read.entries), vec![3, 4]);
        assert_eq!(read.next_start_position, 5);
        assert_eq!(
            append_string_intention(&fresh, "other".to_owned(), "isolated".to_owned()).await,
            0
        );
        Ok(())
    }

    /// The production storage wrappers must preserve the specific storage cause
    /// alongside the public bus history-loss error. Other bus implementations
    /// need only satisfy the public contract tested above.
    #[scenario_for(agentbus_tests::fixtures::simtest::BusProductionShape, suffix = expired_data_cause, sim_only, ttl_ms = 1000, retry)]
    pub async fn run_test_expired_data_preserves_bus_error_cause<F>(fixture: &F) -> Result<()>
    where
        F: TailWindowFixture<Env = Simulator>,
    {
        run_test_payload_expiry_preserves_tail(fixture).await?;
        let bus = fixture.create_impl();
        for filter in [
            None,
            Some(PayloadTypeFilter {
                payload_types: vec![SelectivePollType::Vote as i32],
            }),
        ] {
            for result in expired_read_results(&bus, "retained", filter).await {
                let Err(AgentBusError::PositionNotFound(source)) = result else {
                    panic!("expired history must fail: {result:?}");
                };
                assert!(matches!(
                    source.downcast_ref::<WriteOnceError>(),
                    Some(WriteOnceError::DataExpired(0))
                ));
            }
        }
        Ok(())
    }

    async fn expired_read_results<B: AgentBus>(
        bus: &B,
        bus_id: &str,
        filter: Option<PayloadTypeFilter>,
    ) -> [BusResult<()>; 2] {
        let id = Some(BusId {
            agent_bus_id: bus_id.to_owned(),
        });
        [
            bus.poll(PollRequest {
                bus_id: id.clone(),
                start_log_position: 0,
                max_entries: 3,
                filter: filter.clone(),
            })
            .await
            .map(|_| ()),
            bus.read_next(ReadNextRequest {
                bus_id: id.clone(),
                start_log_position: 0,
                end_log_position: 3,
                max_entries: 3,
                filter,
            })
            .await
            .map(|_| ()),
        ]
    }
}

pub use defs::*;
