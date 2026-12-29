/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Bound;
use std::rc::Rc;
use std::time::Duration;

use agent_bus_proto_rust::agent_bus::BusEntry;
use agent_bus_proto_rust::agent_bus::BusId;
use agent_bus_proto_rust::agent_bus::CheckTailRequest;
use agent_bus_proto_rust::agent_bus::DeciderPolicy;
use agent_bus_proto_rust::agent_bus::ReadNextRequest;
use agent_bus_proto_rust::agent_bus::ReadNextResponse;
use agent_bus_proto_rust::agent_bus::intention;
use agentbus_api::AgentBus;
use agentbus_api::AgentBusError;
use agentbus_api::BusResult;
use agentbus_api::Environment;
use agentbus_simulator::Simulator;
use agentbus_tests::decisions::DecisionReader;
use agentbus_tests::impls::retrying_agentbus::RetryingAgentBus;
use agentbus_tests::impls::retrying_agentbus::with_read_retries;
use anyhow::Context as _;
use anyhow::Result;
use linearizability::history::Observation;
use linearizability::history::OperationId;
use linearizability::history::UnknownOperation;
use linearizability::object::Client;
use linearizability::object::HistoryFor;
use linearizability::object::LinearizabilityImplementation;
use linearizability::object::LinearizableObject;
use linearizability::object::OperationResult;
use linearizability::object::candidate_from_ordered_tags;
use linearizability::object::run_linearizability_test;
use logact_commit_service_api::CommitError;
use logact_commit_service_api::CommitIntentionCommand;
use logact_commit_service_api::CommitIntentionOutcome;
use logact_commit_service_api::CommitResult;
use logact_commit_service_api::CommitSvc;
use logact_commit_service_api::CreateBusCommand;
use logact_commit_service_tests::fixtures::CommitServiceTestFixture;
use logact_commit_service_tests::fixtures::DeciderPolicyFixture;
use logact_commit_service_tests::fixtures::SettableDeciderPolicy as _;
use logact_commit_service_tests::fixtures::denying_voter;
use rand::RngExt as _;

use crate::counter::CounterCommand;
use crate::counter::CounterCommandExt as _;
use crate::counter::CounterError;
use crate::counter::CounterOperation;
use crate::counter::CounterOutput;
use crate::counter::CounterSpec;
use crate::counter::counter_command;

/// Each counter intention and its decision, if any.
type CounterLog = BTreeMap<i64, (CounterCommand, Option<bool>)>;

/// The reason V1 records when it aborts an intention it found no decision for.
const FORCED_ABORT_REASON: &str = "no decision before the log was drained";

/// The most entries a client reads at once. A read makes a storage call per
/// entry and fails if any of them does, so under loss only short reads get
/// through [`RetriedReads`].
pub const READ_PAGE_ENTRIES: i32 = 8;

#[derive(Default)]
struct CounterReplay {
    counter: CounterSpec,
    next_log_position: i64,
    applied_through: Option<i64>,
    intentions: BTreeMap<i64, CounterCommand>,
    decisions: HashMap<i64, bool>,
    forced_aborts: usize,
    decision_reader: DecisionReader,
}

impl CounterReplay {
    fn process_entry(&mut self, entry: &BusEntry) -> Result<()> {
        let position = entry
            .header
            .as_ref()
            .context("AgentBus entry has no header")?
            .log_position;
        if let Some(command) = counter_command(entry)? {
            anyhow::ensure!(
                self.intentions.insert(position, command).is_none(),
                "duplicate counter intention at {position}"
            );
        }
        let decision = self.decision_reader.observe(entry).map(|decision| {
            if !decision.approved && decision.reason == FORCED_ABORT_REASON {
                self.forced_aborts += 1;
            }
            (decision.intention_id, decision.approved)
        });
        if let Some((intention, approved)) = decision {
            if let Some(previous) = self.decisions.insert(intention, approved) {
                anyhow::ensure!(
                    previous == approved,
                    "conflicting decisions for intention {intention}"
                );
            }
        }
        Ok(())
    }

    fn replay_through(&mut self, through_position: i64) -> Option<i64> {
        if self.next_log_position <= through_position {
            return None;
        }
        let start = self
            .applied_through
            .map_or(Bound::Unbounded, Bound::Excluded);
        for (&position, command) in self
            .intentions
            .range((start, Bound::Included(through_position)))
        {
            if *self.decisions.get(&position)? {
                self.counter.apply(command.operation);
            }
            self.applied_through = Some(position);
        }
        Some(self.counter.value())
    }

    fn counter_log(&self) -> CounterLog {
        self.intentions
            .iter()
            .map(|(&position, &command)| {
                (position, (command, self.decisions.get(&position).copied()))
            })
            .collect()
    }
}

/// `service`, as a client sees it over lossy hops: it retries reads of the
/// service's bus, but not commits, which are not idempotent.
pub struct RetriedReads<S: CommitSvc> {
    service: S,
    bus: RetryingAgentBus<S::Bus, Simulator>,
}

impl<S: CommitSvc<Bus: Clone> + Clone> Clone for RetriedReads<S> {
    fn clone(&self) -> Self {
        Self {
            service: self.service.clone(),
            bus: self.bus.clone(),
        }
    }
}

impl<S: CommitSvc<Bus: Clone>> RetriedReads<S> {
    pub fn new(service: S, environment: Rc<Simulator>) -> Self {
        Self {
            bus: with_read_retries(service.agent_bus().clone(), environment),
            service,
        }
    }
}

impl<S: CommitSvc> CommitSvc for RetriedReads<S> {
    type Bus = RetryingAgentBus<S::Bus, Simulator>;

    fn agent_bus(&self) -> &Self::Bus {
        &self.bus
    }

    async fn create_bus(&self, request: CreateBusCommand) -> CommitResult<()> {
        self.service.create_bus(request).await
    }

    async fn commit_intention(
        &self,
        request: CommitIntentionCommand,
    ) -> CommitResult<CommitIntentionOutcome> {
        self.service.commit_intention(request).await
    }
}

pub struct CommitServiceCounter<S> {
    service: S,
    environment: Rc<Simulator>,
    agent_id: String,
    replay: RefCell<CounterReplay>,
    max_poll_entries: i32,
}

impl<S> CommitServiceCounter<S> {
    pub(crate) fn new(service: S, agent_id: String, environment: Rc<Simulator>) -> Self {
        Self {
            service,
            environment,
            agent_id,
            replay: RefCell::new(CounterReplay::default()),
            max_poll_entries: READ_PAGE_ENTRIES,
        }
    }
}

impl<S: CommitSvc> LinearizableObject for CommitServiceCounter<S> {
    type Spec = CounterSpec;
    type Tag = i64;

    async fn execute(
        &self,
        id: OperationId,
        operation: CounterOperation,
    ) -> Option<OperationResult<CounterOutput, Self::Tag>> {
        self.execute_counter(CounterCommand::new(id, operation))
            .await
            .unwrap_or_else(|error| {
                panic!("CommitService counter adapter should execute: {error:#}")
            })
    }
}

impl<S: CommitSvc> CommitServiceCounter<S> {
    /// Reads the entries up to the current tail, or returns `None` after a
    /// short sleep when the replay has caught up.
    async fn poll(&self) -> BusResult<Option<ReadNextResponse>> {
        let cursor = self.replay.borrow().next_log_position;
        let tail = self
            .service
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: self.agent_id.clone(),
                }),
            })
            .await?
            .tail_position;
        if tail <= cursor {
            self.environment.sleep(Duration::from_millis(50)).await;
            return Ok(None);
        }
        self.service
            .agent_bus()
            .read_next(ReadNextRequest {
                bus_id: Some(BusId {
                    agent_bus_id: self.agent_id.clone(),
                }),
                start_log_position: cursor,
                max_entries: self.max_poll_entries,
                filter: None,
                end_log_position: tail,
            })
            .await
            .map(Some)
    }

    fn process_poll(&self, response: Option<ReadNextResponse>) -> Result<()> {
        let Some(response) = response else {
            return Ok(());
        };
        let mut replay = self.replay.borrow_mut();
        let cursor = replay.next_log_position;
        anyhow::ensure!(
            response.next_start_position >= cursor
                && (response.entries.is_empty() || response.next_start_position > cursor),
            "counter poll made no progress from log position {cursor}"
        );
        for entry in response.entries {
            replay.process_entry(&entry)?;
        }
        replay.next_log_position = response.next_start_position;
        Ok(())
    }

    pub(crate) async fn execute_counter(
        &self,
        command: CounterCommand,
    ) -> Result<Option<OperationResult<CounterOutput, i64>>> {
        let result = self
            .service
            .commit_intention(CommitIntentionCommand {
                bus_id: BusId {
                    agent_bus_id: self.agent_id.clone(),
                },
                intention: intention::Intention::StringIntention(command.encode()),
            })
            .await;
        let Some(response) = commit_response(result)? else {
            return Ok(None);
        };
        loop {
            {
                let mut replay = self.replay.borrow_mut();
                if replay.next_log_position > response.log_position {
                    anyhow::ensure!(
                        replay.intentions.get(&response.log_position) == Some(&command),
                        "counter response at {} does not match command {command:?}",
                        response.log_position
                    );
                    if let Some(value) = replay.replay_through(response.log_position) {
                        let approved = replay.decisions[&response.log_position];
                        anyhow::ensure!(
                            approved == response.approved,
                            "counter response at {} disagrees with its logged decision",
                            response.log_position
                        );
                        return Ok(Some(OperationResult {
                            output: if command.operation.is_write() && !approved {
                                Err(CounterError::Denied)
                            } else {
                                Ok(value)
                            },
                            tag: response.log_position,
                            completed_at: None,
                        }));
                    }
                }
            }
            let response = match self.poll().await {
                Err(AgentBusError::Timeout(_) | AgentBusError::Unavailable(_)) => return Ok(None),
                result => result.context("counter poll failed")?,
            };
            self.process_poll(response)?;
        }
    }

    async fn counter_log(&self) -> Result<CounterLog> {
        let tail = self
            .service
            .agent_bus()
            .check_tail(CheckTailRequest {
                bus_id: Some(BusId {
                    agent_bus_id: self.agent_id.clone(),
                }),
            })
            .await?
            .tail_position;
        while self.replay.borrow().next_log_position < tail {
            let response = self.poll().await.context("counter poll failed")?;
            self.process_poll(response)?;
        }
        Ok(self.replay.borrow().counter_log())
    }
}

pub struct CommitServiceCounterImplementation<F>
where
    F: CommitServiceTestFixture<Env = Simulator>,
{
    fixture: Rc<F>,
    environment: Rc<Simulator>,
    agent_id: String,
    clients: Rc<RefCell<Vec<Rc<CommitServiceCounter<RetriedReads<F::Impl>>>>>>,
}

impl<F> CommitServiceCounterImplementation<F>
where
    F: CommitServiceTestFixture<Env = Simulator>,
{
    pub fn new(fixture: Rc<F>) -> Self {
        let environment = fixture.get_env();
        let agent_id = format!(
            "counter-{}",
            environment.with_rng(|rng| rng.random::<u64>())
        );
        Self {
            fixture,
            environment,
            agent_id,
            clients: Rc::default(),
        }
    }
}

impl<F> CommitServiceCounterImplementation<F>
where
    F: CommitServiceTestFixture<Env = Simulator>,
{
    /// The most forced aborts any client has replayed from the log.
    pub fn forced_aborts(&self) -> usize {
        self.clients
            .borrow()
            .iter()
            .map(|client| client.replay.borrow().forced_aborts)
            .max()
            .unwrap_or(0)
    }
}

impl<F> LinearizabilityImplementation for CommitServiceCounterImplementation<F>
where
    F: CommitServiceTestFixture<Env = Simulator>,
    F::Impl: CommitSvc<Bus: Clone> + 'static,
{
    type Object = CommitServiceCounter<RetriedReads<F::Impl>>;

    fn environment(&self) -> Rc<Simulator> {
        self.environment.clone()
    }

    fn create(&self, _client: usize) -> Rc<Self::Object> {
        let client = Rc::new(CommitServiceCounter::new(
            RetriedReads::new(self.fixture.create_impl(), self.environment.clone()),
            self.agent_id.clone(),
            self.environment.clone(),
        ));
        self.clients.borrow_mut().push(client.clone());
        client
    }

    async fn candidate(&self, history: &HistoryFor<Self::Object>) -> Result<Vec<OperationId>> {
        let clients = self.clients.borrow().clone();
        let mut logs = Vec::with_capacity(clients.len());
        for client in clients {
            logs.push(client.counter_log().await?);
        }
        let landed = verify_log_evidence(
            &history.observations(),
            &history.unknown_operations(),
            &logs,
        )?;
        candidate_from_ordered_tags::<CounterSpec, _>(history, landed)
    }
}

/// Returns the response or `None` for an expected failure with an unknown outcome.
pub fn commit_response(
    result: CommitResult<CommitIntentionOutcome>,
) -> Result<Option<CommitIntentionOutcome>> {
    match result {
        Err(
            CommitError::Concurrency(_)
            | CommitError::Timeout(_)
            | CommitError::Unavailable(_)
            | CommitError::CheckpointStoreUnavailable(_),
        ) => Ok(None),
        result => result.map(Some).context("commit_intention failed"),
    }
}

/// Checks the completed operations against the log, and returns the operations
/// with an unknown outcome that took effect, with their intention positions.
fn verify_log_evidence(
    observations: &[Observation<CounterOperation, CounterOutput, i64>],
    unknown: &[UnknownOperation<CounterOperation>],
    logs: &[CounterLog],
) -> Result<Vec<(OperationId, i64)>> {
    let log = logs
        .first()
        .context("counter should retain at least one client")?;
    for (client, observed) in logs.iter().enumerate().skip(1) {
        anyhow::ensure!(
            observed == log,
            "CommitService client {client} counter history differs from client 0"
        );
    }
    let mut observed_positions = HashSet::new();
    for observation in observations {
        let position = observation.completed.tag;
        anyhow::ensure!(
            observed_positions.insert(position),
            "duplicate counter response position {position}"
        );
        let (command, approved) = log
            .get(&position)
            .with_context(|| format!("counter response at {position} has no logged intention"))?;
        anyhow::ensure!(
            command.id == observation.id && command.operation == observation.completed.operation,
            "counter response at {position} does not match its logged command"
        );
        let approved =
            approved.with_context(|| format!("counter response at {position} has no decision"))?;
        anyhow::ensure!(
            observation.completed.output.is_ok() == (approved || !command.operation.is_write()),
            "counter response at {position} disagrees with its logged decision"
        );
    }

    let unknown: HashMap<_, _> = unknown
        .iter()
        .map(|operation| (operation.id, operation.operation))
        .collect();
    let mut logged_unknown = HashSet::new();
    let mut landed = Vec::new();
    for (&position, (command, approved)) in log {
        if observed_positions.contains(&position) {
            continue;
        }
        anyhow::ensure!(
            unknown.get(&command.id) == Some(&command.operation),
            "logged intention at {position} matches no counter operation"
        );
        anyhow::ensure!(
            logged_unknown.insert(command.id),
            "operation {:?} is logged twice",
            command.id
        );
        if *approved == Some(true) && command.operation.is_write() {
            landed.push((command.id, position));
        }
    }
    Ok(landed)
}

/// Run a counter under `FIRST_BOOLEAN_WINS` with a voter that denies every
/// decrement, so increments commit and decrements abort.
pub async fn run_counter_with_denials<F>(fixture: Rc<F>) -> Result<()>
where
    F: DeciderPolicyFixture<Env = Simulator>,
    F::Impl: CommitSvc<Bus: Clone> + 'static,
{
    fixture
        .set_decider_policy(DeciderPolicy::FirstBooleanWins)
        .await?;
    let decrement = format!("|{}", CounterOperation::Decrement.name());
    fixture
        .policy_controller()
        .set_voters(HashMap::from([(
            "deny-decrements".to_string(),
            denying_voter(&decrement),
        )]))
        .await?;
    let environment = fixture.get_env();
    let write_count = environment.with_rng(|rng| rng.random_range(6..12));
    let operations = (0..write_count)
        .map(|_| {
            if environment.with_rng(|rng| rng.random_range(0..2)) == 0 {
                CounterOperation::Increment
            } else {
                CounterOperation::Decrement
            }
        })
        .collect::<Vec<_>>();
    let increments = operations
        .iter()
        .filter(|operation| **operation == CounterOperation::Increment)
        .count();
    let implementation = Rc::new(CommitServiceCounterImplementation::new(fixture));
    let clients = implementation.clients.clone();
    run_linearizability_test(vec![Client::new("counter", operations)], implementation).await?;
    let client = clients.borrow()[0].clone();
    let log = client.replay.borrow().counter_log();
    let committed = log
        .values()
        .filter(|(_, approved)| *approved == Some(true))
        .count();
    let aborted = log
        .values()
        .filter(|(_, approved)| *approved == Some(false))
        .count();
    anyhow::ensure!(
        log.len() == write_count && committed == increments && aborted == write_count - increments,
        "of {write_count} writes, the {increments} increments should commit and the rest \
         abort: got committed={committed}, aborted={aborted}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use agent_bus_proto_rust::agent_bus::Abort;
    use agent_bus_proto_rust::agent_bus::Commit;
    use agent_bus_proto_rust::agent_bus::Header;
    use agent_bus_proto_rust::agent_bus::Intention;
    use agent_bus_proto_rust::agent_bus::Payload;
    use agent_bus_proto_rust::agent_bus::payload;

    use super::*;

    fn command(client: usize, sequence: usize, operation: CounterOperation) -> CounterCommand {
        CounterCommand::new(OperationId { client, sequence }, operation)
    }

    fn entry(position: i64, payload: payload::Payload) -> BusEntry {
        BusEntry {
            header: Some(Header {
                log_position: position,
                ..Default::default()
            }),
            payload: Some(Payload {
                payload: Some(payload),
            }),
        }
    }

    fn intention(position: i64, command: CounterCommand) -> BusEntry {
        entry(
            position,
            payload::Payload::Intention(Intention {
                intention: Some(intention::Intention::StringIntention(command.encode())),
                ..Default::default()
            }),
        )
    }

    fn decision(position: i64, intention_id: i64, approved: bool) -> BusEntry {
        entry(
            position,
            if approved {
                payload::Payload::Commit(Commit {
                    intention_id,
                    ..Default::default()
                })
            } else {
                payload::Payload::Abort(Abort {
                    intention_id,
                    ..Default::default()
                })
            },
        )
    }

    #[test]
    fn replay_waits_for_earlier_decisions_and_stops_at_the_requested_intention() {
        let mut replay = CounterReplay::default();
        for entry in [
            intention(0, command(0, 0, CounterOperation::Increment)),
            intention(1, command(1, 0, CounterOperation::Decrement)),
            intention(2, command(2, 0, CounterOperation::Increment)),
            decision(3, 2, true),
            decision(4, 1, false),
        ] {
            replay.process_entry(&entry).unwrap();
        }
        replay.next_log_position = 5;
        assert_eq!(replay.replay_through(2), None);
        assert_eq!(replay.counter.value(), 0);

        replay.process_entry(&decision(5, 0, true)).unwrap();
        replay.next_log_position = 6;
        assert_eq!(replay.replay_through(0), Some(1));
        assert_eq!(replay.replay_through(2), Some(2));
        assert_eq!(replay.replay_through(2), Some(2));
    }

    #[test]
    fn log_evidence_rejects_corrupted_responses_and_client_histories() {
        let command = command(0, 0, CounterOperation::Increment);
        let observation = Observation {
            id: command.id,
            start_time: agentbus_api::MonotonicInstant::from_duration_since_clock_origin(
                Duration::ZERO,
            ),
            end_time: agentbus_api::MonotonicInstant::from_duration_since_clock_origin(
                Duration::ZERO,
            ),
            completed_at: None,
            completed: linearizability::history::CompletedOperation {
                operation: command.operation,
                output: Ok(1),
                tag: 0,
            },
        };
        let log = CounterLog::from([(0, (command, Some(true)))]);
        verify_log_evidence(
            std::slice::from_ref(&observation),
            &[],
            std::slice::from_ref(&log),
        )
        .unwrap();
        for (mutated, expected) in [
            (
                Observation {
                    id: OperationId {
                        client: 1,
                        sequence: 0,
                    },
                    ..observation.clone()
                },
                "logged command",
            ),
            (
                Observation {
                    completed: linearizability::history::CompletedOperation {
                        operation: CounterOperation::Decrement,
                        ..observation.completed.clone()
                    },
                    ..observation.clone()
                },
                "logged command",
            ),
            (
                Observation {
                    completed: linearizability::history::CompletedOperation {
                        output: Err(CounterError::Denied),
                        ..observation.completed.clone()
                    },
                    ..observation.clone()
                },
                "logged decision",
            ),
            (
                Observation {
                    completed: linearizability::history::CompletedOperation {
                        tag: 1,
                        ..observation.completed.clone()
                    },
                    ..observation.clone()
                },
                "no logged intention",
            ),
        ] {
            let error =
                verify_log_evidence(&[mutated], &[], std::slice::from_ref(&log)).unwrap_err();
            assert!(error.to_string().contains(expected));
        }
        let error = verify_log_evidence(
            &[observation.clone(), observation.clone()],
            &[],
            std::slice::from_ref(&log),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate counter response position")
        );
        let error = verify_log_evidence(&[], &[], std::slice::from_ref(&log)).unwrap_err();
        assert!(error.to_string().contains("matches no counter operation"));
        let error =
            verify_log_evidence(&[observation], &[], &[log, CounterLog::new()]).unwrap_err();
        assert!(error.to_string().contains("history differs"));
    }
}

conformance::define_driver! {
    $,
    root = counter_suite,
    module = commit_service,
    scenario_mods = [adapter],
    fixtures = counter_commit_service_fixtures,
    suite = commit_service_adapter,
}
