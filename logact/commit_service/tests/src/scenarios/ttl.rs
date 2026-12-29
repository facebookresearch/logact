/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(commit_service_ttl_list)]
mod defs {
    use std::time::Duration;

    use agent_bus_proto_rust::agent_bus::Abort;
    use agent_bus_proto_rust::agent_bus::AppendRequest;
    use agent_bus_proto_rust::agent_bus::CheckTailRequest;
    use agent_bus_proto_rust::agent_bus::DeciderPolicy;
    use agent_bus_proto_rust::agent_bus::Payload;
    use agent_bus_proto_rust::agent_bus::ReadNextRequest;
    use agent_bus_proto_rust::agent_bus::intention;
    use agent_bus_proto_rust::agent_bus::payload;
    use agentbus_api::AgentBus;
    use agentbus_api::AgentBusError;
    use agentbus_api::BusId;
    use agentbus_api::Environment;
    use anyhow::Result;
    use logact_commit_service_api::CommitError;
    use logact_commit_service_api::CommitIntentionCommand;
    use logact_commit_service_api::CommitSvc;
    use logact_commit_service_api::CreateBusCommand;
    use rand::RngExt as _;

    use crate::fixtures::CheckpointFixture;
    use crate::fixtures::DeciderPolicyFixture;
    use crate::simulator::Simulator;

    fn command(bus_id: &str, value: &str) -> CommitIntentionCommand {
        CommitIntentionCommand {
            bus_id: BusId {
                agent_bus_id: bus_id.to_owned(),
            },
            intention: intention::Intention::StringIntention(value.to_owned()),
        }
    }

    /// An abort of no intention, as a filler entry.
    fn abort(bus_id: &str) -> AppendRequest {
        AppendRequest {
            bus_id: Some(BusId {
                agent_bus_id: bus_id.to_owned(),
            }),
            payload: Some(Payload {
                payload: Some(payload::Payload::Abort(Abort {
                    intention_id: -1,
                    ..Default::default()
                })),
            }),
        }
    }

    async fn tail<S: CommitSvc>(service: &S, bus_id: &str) -> Result<i64> {
        Ok(service
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: bus_id.to_owned(),
                }),
            })
            .await?
            .tail_position)
    }

    async fn check_checkpointed_history_can_expire<F: CheckpointFixture>(
        fixture: &F,
        allow_data_loss: bool,
    ) -> Result<()> {
        let env = fixture.get_env();
        let bus_id = format!("ttl-{}", env.with_rng(|rng| rng.random::<u64>()));
        let service = fixture.create_impl();
        for value in ["a", "b"] {
            assert!(
                service
                    .commit_intention(command(&bus_id, value))
                    .await?
                    .approved
            );
        }
        env.sleep(Duration::from_secs(18 * 24 * 60 * 60)).await;
        assert!(
            service
                .commit_intention(command(&bus_id, "c"))
                .await?
                .approved
        );
        env.sleep(Duration::from_secs(18 * 24 * 60 * 60)).await;
        assert!(matches!(
            service
                .agent_bus()
                .read_next(ReadNextRequest {
                    bus_id: Some(BusId {
                        agent_bus_id: bus_id.clone(),
                    }),
                    start_log_position: 0,
                    end_log_position: 1,
                    max_entries: 1,
                    ..Default::default()
                })
                .await,
            Err(AgentBusError::PositionNotFound(_))
        ));
        let tail_before = tail(&service, &bus_id).await?;
        match service.commit_intention(command(&bus_id, "d")).await {
            Ok(outcome) => assert!(outcome.approved),
            Err(CommitError::CheckpointStoreUnavailable(_)) => {
                assert_eq!(tail(&service, &bus_id).await?, tail_before);
            }
            Err(CommitError::BusDataLoss(_))
                if allow_data_loss || !fixture.is_checkpoint_durable() => {}
            // A strayed request can reach a server that last wrote before the
            // history expired. It cannot read back who took its next position.
            Err(CommitError::Timeout(_)) if allow_data_loss => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    #[scenario(sim_only, ttl_ms = 2592000000, sticky = 1.0)]
    pub async fn run_test_checkpointed_history_can_expire<F: CheckpointFixture>(
        fixture: &F,
    ) -> Result<()> {
        check_checkpointed_history_can_expire(fixture, false).await
    }

    #[scenario(sim_only, ttl_ms = 2592000000, sticky = 0.0)]
    pub async fn run_test_checkpointed_history_can_expire_with_misrouting<F: CheckpointFixture>(
        fixture: &F,
    ) -> Result<()> {
        check_checkpointed_history_can_expire(fixture, true).await
    }

    #[scenario(sim_only, ttl_ms = 1000, sticky = 1.0)]
    pub async fn run_test_fresh_server_after_checkpointed_expiry<F: CheckpointFixture>(
        fixture: &F,
    ) -> Result<()> {
        let env = fixture.get_env();
        let bus_id = format!("ttl-fresh-{}", env.with_rng(|rng| rng.random::<u64>()));
        let service = fixture.create_impl();
        assert!(
            service
                .commit_intention(command(&bus_id, "a"))
                .await?
                .approved
        );
        env.sleep(Duration::from_millis(600)).await;
        let outcome = service.commit_intention(command(&bus_id, "b")).await?;
        assert!(outcome.approved);
        // A tail window of entries survives, so a fresh server finds the tail
        // above them. Aborts fill the window without a commit's replay.
        let surviving_end = outcome.log_position + fixture.tail_window_size() as i64;
        let mut tail_before = tail(&service, &bus_id).await?;
        while tail_before < surviving_end {
            tail_before = service
                .agent_bus()
                .append(abort(&bus_id))
                .await?
                .log_position
                + 1;
        }
        env.sleep(Duration::from_millis(600)).await;
        let fresh = fixture.create_impl();
        assert!(matches!(
            fresh
                .agent_bus()
                .read_next(ReadNextRequest {
                    bus_id: Some(BusId {
                        agent_bus_id: bus_id.clone(),
                    }),
                    start_log_position: 0,
                    end_log_position: 1,
                    max_entries: 1,
                    ..Default::default()
                })
                .await,
            Err(AgentBusError::PositionNotFound(_))
        ));
        match fresh
            .commit_intention(command(&bus_id, "after expiry"))
            .await
        {
            Ok(outcome) => assert!(outcome.approved),
            Err(CommitError::CheckpointStoreUnavailable(_)) => {
                let tail_after = tail(&fresh, &bus_id).await?;
                assert!(tail_after == tail_before || tail_after == 0);
                return Ok(());
            }
            Err(CommitError::BusDataLoss(_)) if !fixture.is_checkpoint_durable() => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        assert!(
            fresh
                .agent_bus()
                .check_tail(CheckTailRequest {
                    bus_id: Some(BusId {
                        agent_bus_id: bus_id,
                    }),
                })
                .await?
                .tail_position
                > tail_before
        );
        Ok(())
    }

    #[scenario(sim_only, ttl_ms = 1000, sticky = 1.0)]
    pub async fn run_test_replay_detects_expired_history<F: CheckpointFixture>(
        fixture: &F,
    ) -> Result<()> {
        let env = fixture.get_env();
        let bus_id = format!("ttl-replay-{}", env.with_rng(|rng| rng.random::<u64>()));
        let service = fixture.create_impl();
        service
            .create_bus(CreateBusCommand {
                bus_id: bus_id.clone(),
            })
            .await?;
        assert_eq!(
            service
                .agent_bus()
                .append(abort(&bus_id))
                .await?
                .log_position,
            1
        );
        env.sleep(Duration::from_millis(1200)).await;
        // A tail window of entries survives, so the bus finds the tail above them.
        let surviving = 2..2 + fixture.tail_window_size() as i64;
        for position in surviving.clone() {
            assert_eq!(
                service
                    .agent_bus()
                    .append(abort(&bus_id))
                    .await?
                    .log_position,
                position
            );
        }
        let result = service
            .commit_intention(command(&bus_id, "after expiry"))
            .await;
        let tail = service
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: bus_id,
                }),
            })
            .await?
            .tail_position;
        // Without a durable checkpoint, the loss may be detected before the
        // intention is appended.
        match result {
            Err(CommitError::BusDataLoss(_)) => assert!(
                tail == surviving.end + 1
                    || (!fixture.is_checkpoint_durable() && tail == surviving.end),
                "data loss must not append a fallback abort"
            ),
            Err(CommitError::CheckpointStoreUnavailable(_)) => assert_eq!(tail, surviving.end),
            other => {
                anyhow::bail!("expected BusDataLoss or CheckpointStoreUnavailable, got {other:?}")
            }
        }
        Ok(())
    }

    /// `create_impl()` may build a fresh server or return a handle to existing
    /// replicas. A fresh write-once bus can reclaim expired positions, so the new
    /// policy and intention advance its post-expiry tail by two. A bus retaining
    /// its append position writes past the expired entries, advancing the
    /// pre-expiry tail by two. Both must report `BusDataLoss` without a fallback
    /// abort, or fail to load their checkpoint without appending anything.
    #[scenario(sim_only, ttl_ms = 1000, sticky = 1.0)]
    pub async fn run_test_detects_lost_bus_tail<F>(fixture: &F) -> Result<()>
    where
        F: CheckpointFixture + DeciderPolicyFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let bus_id = format!("ttl-policy-{}", env.with_rng(|rng| rng.random::<u64>()));
        let service = fixture.create_impl();
        service
            .create_bus(CreateBusCommand {
                bus_id: bus_id.clone(),
            })
            .await?;
        service
            .agent_bus()
            .append(AppendRequest {
                bus_id: Some(BusId {
                    agent_bus_id: bus_id.clone(),
                }),
                payload: Some(Payload {
                    payload: Some(payload::Payload::Abort(Abort {
                        intention_id: -1,
                        ..Default::default()
                    })),
                }),
            })
            .await?;
        let tail_before_expiry = service
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: bus_id.clone(),
                }),
            })
            .await?
            .tail_position;
        env.sleep(Duration::from_millis(1200)).await;
        fixture
            .set_decider_policy(DeciderPolicy::OffByDefault)
            .await?;
        let fresh = fixture.create_impl();
        let tail = fresh
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: bus_id.clone(),
                }),
            })
            .await?
            .tail_position;
        let result = fresh
            .commit_intention(command(&bus_id, "after expiry"))
            .await;
        let tail_after = fresh
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: bus_id,
                }),
            })
            .await?
            .tail_position;
        let durable = fixture.is_checkpoint_durable();
        match result {
            Err(CommitError::CheckpointStoreUnavailable(_)) => assert_eq!(tail_after, tail),
            // The loss may be detected before anything is appended: without a
            // durable checkpoint, or by a bus that finds an expired position
            // within its tail window.
            Err(CommitError::BusDataLoss(_)) => assert!(
                tail_after == tail + 2
                    || tail_after == tail_before_expiry + 2
                    || tail_after == tail,
                "data loss must leave at most the new policy and intention appended"
            ),
            // Without a durable checkpoint, a bus whose entries have all
            // expired and been reclaimed looks new.
            Ok(_) if !durable && tail == 0 => {}
            other => {
                anyhow::bail!("expected BusDataLoss or CheckpointStoreUnavailable, got {other:?}")
            }
        }
        Ok(())
    }
}

pub use defs::*;
