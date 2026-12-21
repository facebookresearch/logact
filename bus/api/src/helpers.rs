/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Helper functions for AgentBus implementations

use std::collections::BTreeMap;

use agent_bus_proto_rust::agent_bus::BusEntry;
use agent_bus_proto_rust::agent_bus::BusId;
use agent_bus_proto_rust::agent_bus::Payload;
use agent_bus_proto_rust::agent_bus::PayloadTypeFilter;
use agent_bus_proto_rust::agent_bus::ReadNextRequest;
use agent_bus_proto_rust::agent_bus::SelectivePollType;
use agent_bus_proto_rust::agent_bus::payload;
use serde_json;

/// Returns the SelectivePollType for a payload, or None if the payload is empty
/// or junk.
pub fn get_payload_type(payload: &Payload) -> Option<i32> {
    match &payload.payload {
        Some(payload::Payload::Intention(_)) => Some(SelectivePollType::Intention as i32),
        Some(payload::Payload::Vote(_)) => Some(SelectivePollType::Vote as i32),
        Some(payload::Payload::DeciderPolicy(_)) => Some(SelectivePollType::DeciderPolicy as i32),
        Some(payload::Payload::VoterPolicy(_)) => Some(SelectivePollType::VoterPolicy as i32),
        Some(payload::Payload::Commit(_)) => Some(SelectivePollType::Commit as i32),
        Some(payload::Payload::Abort(_)) => Some(SelectivePollType::Abort as i32),
        Some(payload::Payload::Control(_)) => Some(SelectivePollType::Control as i32),
        Some(payload::Payload::InferenceInput(_)) => Some(SelectivePollType::InferenceInput as i32),
        Some(payload::Payload::InferenceOutput(_)) => {
            Some(SelectivePollType::InferenceOutput as i32)
        }
        Some(payload::Payload::ActionOutput(_)) => Some(SelectivePollType::ActionOutput as i32),
        Some(payload::Payload::AgentInput(_)) => Some(SelectivePollType::AgentInput as i32),
        Some(payload::Payload::AgentOutput(_)) => Some(SelectivePollType::AgentOutput as i32),
        Some(payload::Payload::Mail(_)) => Some(SelectivePollType::Mail as i32),
        Some(payload::Payload::Junk(_)) | None => None,
    }
}

/// Checks if a payload matches the given filter.
/// Returns false for junk, which readers skip.
/// Returns true for an unknown payload, one with no value: this binary cannot
/// decode it, as with a newer or removed payload type, so it matches every
/// filter and readers decide what to do with it.
/// Otherwise returns true if filter is None (no filtering) or if the payload type is in the filter.
pub fn payload_matches_filter(payload: &Payload, filter: &Option<Vec<i32>>) -> bool {
    match (&payload.payload, filter) {
        (Some(payload::Payload::Junk(_)), _) => false,
        (None, _) | (Some(_), None) => true,
        (Some(_), Some(types)) => {
            get_payload_type(payload).is_some_and(|payload_type| types.contains(&payload_type))
        }
    }
}

/// Returns false for an unknown payload, one with no value or whose inner value
/// is missing: these stand for entries a reader cannot decode, as with a type
/// added by a newer binary, and are never appended.
pub fn is_known(payload: &Payload) -> bool {
    match &payload.payload {
        None => false,
        Some(payload::Payload::Intention(value)) => value.intention.is_some(),
        Some(payload::Payload::InferenceInput(value)) => value.inference_input.is_some(),
        Some(payload::Payload::InferenceOutput(value)) => value.inference_output.is_some(),
        Some(payload::Payload::ActionOutput(value)) => value.action_output.is_some(),
        Some(payload::Payload::AgentInput(value)) => value.agent_input.is_some(),
        Some(payload::Payload::AgentOutput(value)) => value.agent_output.is_some(),
        Some(payload::Payload::Vote(value)) => value
            .abstract_vote
            .as_ref()
            .is_none_or(|vote| vote.vote_type.is_some()),
        Some(payload::Payload::Control(value)) => value.control.is_some(),
        Some(
            payload::Payload::DeciderPolicy(_)
            | payload::Payload::VoterPolicy(_)
            | payload::Payload::Commit(_)
            | payload::Payload::Abort(_)
            | payload::Payload::Mail(_)
            | payload::Payload::Junk(_),
        ) => true,
    }
}

/// Parsed bus entry — payload type name and string content.
///
/// Structured payloads (vote, commit, abort, mail) are JSON-serialized.
/// String payloads (intention, inference_input, etc.) are returned as-is.
pub struct ParsedEntry {
    pub entry_type: &'static str,
    pub content: String,
}

fn voter_config_type(config: Option<&agent_bus_proto_rust::agent_bus::VoterConfig>) -> String {
    config
        .and_then(|config| match config.config.as_ref() {
            Some(agent_bus_proto_rust::agent_bus::voter_config::Config::Llm(_)) => {
                Some("llm".to_string())
            }
            Some(agent_bus_proto_rust::agent_bus::voter_config::Config::RuleBased(_)) => {
                Some("rule_based".to_string())
            }
            Some(agent_bus_proto_rust::agent_bus::voter_config::Config::Custom(any)) => {
                Some(any.type_url.clone())
            }
            None => None,
        })
        .unwrap_or_else(|| "none".to_string())
}

/// Parse a BusEntry's payload into a type name and content string.
///
/// This is the canonical conversion used by both the bus CLI and the kernel
/// server's HTTP API. Adding a new payload type? Add a branch here.
pub fn parse_entry(entry: &BusEntry) -> ParsedEntry {
    use crate::PayloadType;

    let payload = match &entry.payload {
        Some(p) => p,
        None => {
            return ParsedEntry {
                entry_type: "unknown",
                content: String::new(),
            };
        }
    };

    let inner = match &payload.payload {
        Some(p) => p,
        None => {
            return ParsedEntry {
                entry_type: "unknown",
                content: String::new(),
            };
        }
    };

    match inner {
        payload::Payload::Intention(i) => {
            let content = match &i.intention {
                Some(agent_bus_proto_rust::agent_bus::intention::Intention::StringIntention(s)) => {
                    s.clone()
                }
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::Intention.as_str(),
                content,
            }
        }
        payload::Payload::Vote(v) => {
            let mut fields = serde_json::Map::new();
            fields.insert(
                "intention_id".to_string(),
                serde_json::json!(v.intention_id),
            );
            if let Some(vt) = &v.abstract_vote {
                if let Some(agent_bus_proto_rust::agent_bus::vote_type::VoteType::BooleanVote(b)) =
                    &vt.vote_type
                {
                    fields.insert("boolean_vote".to_string(), serde_json::json!(b));
                }
            }
            if !v.reason.is_empty() {
                fields.insert("reason".to_string(), serde_json::json!(&v.reason));
            }
            fields.insert("voter_id".to_string(), serde_json::json!(&v.voter_id));
            if v.voter_config.is_some() {
                fields.insert(
                    "voter_config_type".to_string(),
                    serde_json::json!(voter_config_type(v.voter_config.as_ref())),
                );
            }
            ParsedEntry {
                entry_type: PayloadType::Vote.as_str(),
                content: serde_json::to_string(&fields).unwrap_or_default(),
            }
        }
        payload::Payload::Commit(c) => ParsedEntry {
            entry_type: PayloadType::Commit.as_str(),
            content: serde_json::json!({
                "intention_id": c.intention_id,
                "reason": c.reason,
            })
            .to_string(),
        },
        payload::Payload::Abort(a) => ParsedEntry {
            entry_type: PayloadType::Abort.as_str(),
            content: serde_json::json!({
                "intention_id": a.intention_id,
                "reason": a.reason,
            })
            .to_string(),
        },
        payload::Payload::InferenceInput(ii) => {
            let content = match &ii.inference_input {
                Some(
                    agent_bus_proto_rust::agent_bus::inference_input::InferenceInput::StringInferenceInput(s),
                ) => s.clone(),
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::InferenceInput.as_str(),
                content,
            }
        }
        payload::Payload::InferenceOutput(io) => {
            let content = match &io.inference_output {
                Some(
                    agent_bus_proto_rust::agent_bus::inference_output::InferenceOutput::StringInferenceOutput(
                        s,
                    ),
                ) => s.clone(),
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::InferenceOutput.as_str(),
                content,
            }
        }
        payload::Payload::ActionOutput(ao) => {
            let content = match &ao.action_output {
                Some(
                    agent_bus_proto_rust::agent_bus::action_output::ActionOutput::StringActionOutput(
                        s,
                    ),
                ) => s.clone(),
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::ActionOutput.as_str(),
                content,
            }
        }
        payload::Payload::AgentInput(ai) => {
            let content = match &ai.agent_input {
                Some(
                    agent_bus_proto_rust::agent_bus::agent_input::AgentInput::StringAgentInput(s),
                ) => s.clone(),
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::AgentInput.as_str(),
                content,
            }
        }
        payload::Payload::AgentOutput(ao) => {
            let content = match &ao.agent_output {
                Some(
                    agent_bus_proto_rust::agent_bus::agent_output::AgentOutput::StringAgentOutput(
                        s,
                    ),
                ) => s.clone(),
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::AgentOutput.as_str(),
                content,
            }
        }
        payload::Payload::VoterPolicy(vp) => {
            let content = vp
                .config
                .as_ref()
                .map(|any| format!("type={}", any.type_url))
                .unwrap_or_else(|| "no config".to_string());
            ParsedEntry {
                entry_type: PayloadType::VoterPolicy.as_str(),
                content,
            }
        }
        payload::Payload::Control(c) => {
            let content = match &c.control {
                Some(agent_bus_proto_rust::agent_bus::control::Control::BaseEngineControl(
                    control,
                )) => match control.control.as_ref() {
                    Some(
                        agent_bus_proto_rust::agent_bus::base_engine_control::Control::PolicyBatch(
                            batch,
                        ),
                    ) => {
                        let voter_ops = batch
                            .voter_ops
                            .iter()
                            .map(|(voter_id, op)| {
                                let value = match op.op.as_ref() {
                                    Some(agent_bus_proto_rust::agent_bus::voter_op::Op::Add(
                                        add,
                                    )) => serde_json::json!({
                                        "operation": "add",
                                        "config_type": voter_config_type(add.config.as_ref()),
                                    }),
                                    Some(
                                        agent_bus_proto_rust::agent_bus::voter_op::Op::Remove(_),
                                    ) => serde_json::json!({ "operation": "remove" }),
                                    None => serde_json::json!({ "operation": "none" }),
                                };
                                (voter_id, value)
                            })
                            .collect::<BTreeMap<_, _>>();
                        serde_json::json!({
                            "control_type": "base_engine_control",
                            "base_engine_control_type": "policy_batch",
                            "expected_current_version": batch.expected_current_version,
                            "new_version": batch.new_version,
                            "decider_policy": batch.decider_policy,
                            "voter_ops": voter_ops,
                        })
                        .to_string()
                    }
                    None => serde_json::json!({
                        "control_type": "base_engine_control",
                        "base_engine_control_type": "none",
                    })
                    .to_string(),
                },
                None => String::new(),
            };
            ParsedEntry {
                entry_type: PayloadType::Control.as_str(),
                content,
            }
        }
        payload::Payload::DeciderPolicy(dp) => ParsedEntry {
            entry_type: PayloadType::DeciderPolicy.as_str(),
            content: dp.to_string(),
        },
        payload::Payload::Mail(m) => {
            let (body, msg_id, reply_to) = match &m.content {
                Some(agent_bus_proto_rust::agent_bus::mail::Content::Message(msg)) => {
                    (msg.body.clone(), msg.message_id.clone(), String::new())
                }
                Some(agent_bus_proto_rust::agent_bus::mail::Content::Reply(r)) => {
                    let (body, mid) = r
                        .message
                        .as_ref()
                        .map(|msg| (msg.body.clone(), msg.message_id.clone()))
                        .unwrap_or_default();
                    (body, mid, r.in_reply_to.clone())
                }
                None => (String::new(), String::new(), String::new()),
            };
            ParsedEntry {
                entry_type: PayloadType::Mail.as_str(),
                content: serde_json::json!({
                    "from": m.sender_agent_id,
                    "content": body,
                    "message_id": msg_id,
                    "in_reply_to": reply_to,
                })
                .to_string(),
            }
        }
        payload::Payload::Junk(_) => ParsedEntry {
            entry_type: "junk",
            content: String::new(),
        },
    }
}

/// Drain up to `max_entries` entries from `[start_log_position, end_log_position)`
/// via a loop of `read_next` calls. Returns `(entries, final_cursor)`.
pub async fn read_range<B: crate::AgentBus>(
    bus: &B,
    agent_bus_id: &str,
    start_log_position: i64,
    end_log_position: i64,
    max_entries: i32,
    filter: Option<PayloadTypeFilter>,
) -> crate::BusResult<(Vec<BusEntry>, i64)> {
    let mut cursor = start_log_position;
    let mut remaining = max_entries;
    let mut entries: Vec<BusEntry> = Vec::new();
    while cursor < end_log_position && remaining > 0 {
        let resp = bus
            .read_next(ReadNextRequest {
                bus_id: Some(BusId {
                    agent_bus_id: agent_bus_id.to_string(),
                }),
                start_log_position: cursor,
                end_log_position,
                max_entries: remaining,
                filter: filter.clone(),
            })
            .await?;
        // Defensive: read_next guarantees forward progress.
        if resp.next_start_position <= cursor {
            return Err(crate::AgentBusError::Internal(anyhow::anyhow!(
                "read_next did not advance cursor (stuck at {})",
                cursor
            )));
        }
        remaining -= resp.entries.len() as i32;
        cursor = resp.next_start_position;
        entries.extend(resp.entries);
    }
    Ok((entries, cursor))
}

#[cfg(test)]
mod tests {
    use agent_bus_proto_rust::agent_bus::AgentOutput;
    use agent_bus_proto_rust::agent_bus::Vote;
    use agent_bus_proto_rust::agent_bus::agent_output;

    use super::*;

    #[test]
    fn junk_matches_no_filter_and_unknown_matches_every_filter() {
        let payload = |payload| Payload {
            payload: Some(payload),
        };
        let junk = payload(payload::Payload::Junk(Default::default()));
        let output = payload(payload::Payload::AgentOutput(Default::default()));
        let intentions = Some(vec![SelectivePollType::Intention as i32]);
        assert!(!payload_matches_filter(&junk, &None), "readers skip junk");
        assert!(
            payload_matches_filter(&output, &None),
            "no filter matches the rest"
        );
        assert!(!payload_matches_filter(&output, &intentions));
        for filter in [None, intentions] {
            assert!(
                payload_matches_filter(&Payload::default(), &filter),
                "readers see unknown payloads whatever the filter"
            );
        }
    }

    #[test]
    fn payloads_with_missing_values_are_not_known() {
        let payload = |payload| Payload {
            payload: Some(payload),
        };
        let unknown = [
            Payload::default(),
            payload(payload::Payload::Intention(Default::default())),
            payload(payload::Payload::InferenceInput(Default::default())),
            payload(payload::Payload::InferenceOutput(Default::default())),
            payload(payload::Payload::ActionOutput(Default::default())),
            payload(payload::Payload::AgentInput(Default::default())),
            payload(payload::Payload::AgentOutput(Default::default())),
            payload(payload::Payload::Vote(Vote {
                abstract_vote: Some(Default::default()),
                ..Default::default()
            })),
            payload(payload::Payload::Control(Default::default())),
        ];
        for payload in &unknown {
            assert!(!is_known(payload), "{payload:?} should be unknown");
        }
        assert!(is_known(&payload(payload::Payload::AgentOutput(
            AgentOutput {
                agent_output: Some(agent_output::AgentOutput::StringAgentOutput("x".into())),
            }
        ))));
        assert!(
            is_known(&payload(payload::Payload::Vote(Default::default()))),
            "a vote with no vote type is known"
        );
        assert!(is_known(&payload(payload::Payload::Commit(
            Default::default()
        ))));
    }
}
