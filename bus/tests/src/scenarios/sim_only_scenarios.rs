/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(agentbus_sim_only_scenarios_list)]
mod defs {
    use agentbus_api::AgentBus;
    use agentbus_api::BusId;
    use agentbus_api::PollRequest;
    use agentbus_api::payload;

    use crate::common::helpers::append_decider_policy;
    use crate::fixtures::ConformanceFixture;
    use crate::fixtures::simtest::InMemoryWriteOnceAgentBusFixture;

    #[scenario_for(agentbus_tests::fixtures::simtest::InMemoryWriteOnceAgentBusFixture<2>, suffix = write_once_in_memory, sim_only)]
    pub async fn recently_used_positions_survive_eviction_across_clones(
        fixture: &InMemoryWriteOnceAgentBusFixture<2>,
    ) -> anyhow::Result<()> {
        let metrics = fixture.metrics();
        let bus = fixture.create_impl();
        let clone = bus.clone();
        assert_eq!(append_decider_policy(&bus, "a".to_owned(), 0).await, 0);
        assert_eq!(append_decider_policy(&bus, "b".to_owned(), 0).await, 0);
        assert_eq!(append_decider_policy(&clone, "a".to_owned(), 1).await, 1);
        assert_eq!(append_decider_policy(&bus, "c".to_owned(), 0).await, 0);
        assert_eq!(append_decider_policy(&clone, "a".to_owned(), 2).await, 2);
        assert_eq!(
            metrics.counter("tail.write_once_space.num_calls"),
            3,
            "cache hits must refresh recency and preserve the shared append hint"
        );

        assert_eq!(append_decider_policy(&clone, "b".to_owned(), 1).await, 1);
        assert_eq!(
            metrics.counter("tail.write_once_space.num_calls"),
            4,
            "the least recently used bus must lose its cached position"
        );
        assert_eq!(append_decider_policy(&bus, "d".to_owned(), 0).await, 0);
        assert_eq!(append_decider_policy(&clone, "e".to_owned(), 0).await, 0);
        let other = fixture.create_impl();
        assert_eq!(append_decider_policy(&other, "b".to_owned(), 2).await, 2);
        assert_eq!(
            metrics.counter("tail.write_once_space.num_calls"),
            7,
            "a separate writer must discover its own append position"
        );
        assert_eq!(append_decider_policy(&clone, "b".to_owned(), 3).await, 3);
        assert_eq!(
            metrics.counter("tail.write_once_space.num_calls"),
            8,
            "an evicted position must be rediscovered from storage"
        );
        let response = bus
            .poll(PollRequest {
                bus_id: Some(BusId {
                    agent_bus_id: "b".to_owned(),
                }),
                max_entries: 4,
                ..Default::default()
            })
            .await
            .expect("poll should recover all written entries");
        assert!(response.complete);
        let entries: Vec<_> = response
            .entries
            .into_iter()
            .map(|entry| {
                (
                    entry
                        .header
                        .expect("entry should have a header")
                        .log_position,
                    entry.payload.expect("entry should have a payload").payload,
                )
            })
            .collect();
        assert_eq!(
            entries,
            vec![
                (0, Some(payload::Payload::DeciderPolicy(0))),
                (1, Some(payload::Payload::DeciderPolicy(1))),
                (2, Some(payload::Payload::DeciderPolicy(2))),
                (3, Some(payload::Payload::DeciderPolicy(3))),
            ],
            "eviction must preserve existing entries and append ordering"
        );
        Ok(())
    }
}
pub use defs::*;
