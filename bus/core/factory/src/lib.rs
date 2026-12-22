/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::path::Path;
use std::rc::Rc;

use agentbus_api::Observability;
use agentbus_api::RequestGate;
use agentbus_api::WriteOnceSpace;
use agentbus_conditional_write_space::FencedWriteOnceSpace;
use agentbus_core::AgentBusMetrics;
use agentbus_core::AgentbusLogger;
use agentbus_core::RealEnvironment;
use agentbus_core::client::AgentBusClient;
use agentbus_core::server_lib::ParsedBackend;
use agentbus_sqlite::SqliteConditionalWriteSpace;
use agentbus_sqlite::SqliteDb;
use agentbus_writeonce::InMemoryWriteOnceSpace;
use agentbus_writeonce::ObservableWriteOnceSpace;
use agentbus_writeonce::WindowedSequencer;
use agentbus_writeonce::WriteOnceAgentBusV2;
use anyhow::Result;
use channeled_svc_agentbus::ChanneledAgentBus as GatedAgentBus;

/// Shared, type-erased metrics factory.
///
/// The boxed callable keeps the factories non-generic over it to avoid large
/// per-closure AgentBus construction codegen.
pub type MakeMetrics = Box<dyn Fn() -> Result<Rc<dyn AgentBusMetrics>> + 'static>;

/// Shared, type-erased logger factory.
pub type MakeLogger = Box<dyn Fn() -> Result<Rc<dyn AgentbusLogger>> + 'static>;

/// Builds an `AgentBus` behind a `channeled_svc` channel from a parsed backend.
pub trait ChanneledAgentBusFactory: Sized {
    /// Build the requested backend on `env` behind a `channeled_svc`
    /// `ChanneledAgentBus` that admits each operation through `gate`.
    fn build_gated_on<G: RequestGate + 'static>(
        self,
        env: Rc<RealEnvironment>,
        backend: ParsedBackend,
        gate: G,
    ) -> Result<GatedAgentBus>;
}

/// Factory for OSS/core AgentBus backends.
pub struct CoreAgentBusFactory {
    make_metrics: MakeMetrics,
    logger_factory: MakeLogger,
}

impl CoreAgentBusFactory {
    pub fn new(make_metrics: MakeMetrics, logger_factory: MakeLogger) -> Self {
        Self {
            make_metrics,
            logger_factory,
        }
    }
}

impl ChanneledAgentBusFactory for CoreAgentBusFactory {
    fn build_gated_on<G: RequestGate + 'static>(
        self,
        env: Rc<RealEnvironment>,
        backend: ParsedBackend,
        gate: G,
    ) -> Result<GatedAgentBus> {
        let Self {
            make_metrics,
            logger_factory,
        } = self;
        match backend {
            ParsedBackend::Memory => {
                let space = ObservableWriteOnceSpace::new(
                    InMemoryWriteOnceSpace::new(WindowedSequencer::WINDOW_SIZE),
                    Observability {
                        metrics: make_metrics()?,
                        logger: logger_factory()?,
                        environment: env.clone(),
                    },
                );
                Ok(build_write_once_bus(space, env, gate))
            }
            ParsedBackend::Http(grpc_url) => {
                let endpoint = tonic::transport::Channel::from_shared(grpc_url)?;
                Ok(GatedAgentBus::spawn_on(
                    env,
                    AgentBusClient::new(endpoint.connect_lazy()),
                    gate,
                ))
            }
            ParsedBackend::Sqlite(path) => {
                let db = SqliteDb::open(Path::new(&path))?;
                let space = FencedWriteOnceSpace::without_write_cache(
                    SqliteConditionalWriteSpace::new(&db, WindowedSequencer::WINDOW_SIZE)?,
                    env.clone(),
                );
                let space = ObservableWriteOnceSpace::new(
                    space,
                    Observability {
                        metrics: make_metrics()?,
                        logger: logger_factory()?,
                        environment: env.clone(),
                    },
                );
                Ok(build_write_once_bus(space, env, gate))
            }
            ParsedBackend::Other(url) => {
                anyhow::bail!(
                    "Unsupported URL '{}'. Supported schemes: memory://, http://, https://, sqlite://",
                    url
                );
            }
        }
    }
}

/// Builds a write-once bus over `space` behind a `channeled_svc`
/// `ChanneledAgentBus` that admits each operation through `gate`.
pub fn build_write_once_bus<S, G>(space: S, env: Rc<RealEnvironment>, gate: G) -> GatedAgentBus
where
    S: WriteOnceSpace + Clone + 'static,
    G: RequestGate + 'static,
{
    let bus = WriteOnceAgentBusV2::<_, _, WindowedSequencer>::new(space, env.clone());
    GatedAgentBus::spawn_on(env, bus, gate)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use agentbus_api::EligibilityGate;
    use agentbus_api::ExtremelyUnsafeNoOpGate;
    use agentbus_api::RequestContext;
    use agentbus_conditional_write_space::WriteOnceSpaceAdapter;
    use agentbus_core::AgentBus;
    use agentbus_core::AgentBusError;
    use agentbus_core::AgentOutput;
    use agentbus_core::AppendRequest;
    use agentbus_core::BusId;
    use agentbus_core::NoopLogger;
    use agentbus_core::NoopMetrics;
    use agentbus_core::Payload;
    use agentbus_core::PollRequest;
    use agentbus_core::agent_output;
    use agentbus_core::payload;

    use super::*;

    /// A factory that counts how many metrics and logger handles it builds.
    fn factory(builds: &Rc<Cell<usize>>) -> CoreAgentBusFactory {
        let (metrics_builds, logger_builds) = (builds.clone(), builds.clone());
        CoreAgentBusFactory::new(
            Box::new(move || {
                metrics_builds.set(metrics_builds.get() + 1);
                Ok(Rc::new(NoopMetrics) as Rc<dyn AgentBusMetrics>)
            }),
            Box::new(move || {
                logger_builds.set(logger_builds.get() + 1);
                Ok(Rc::new(NoopLogger) as Rc<dyn AgentbusLogger>)
            }),
        )
    }

    /// alice is eligible, bob is not, and carol's lookup fails.
    fn gate(env: &Rc<RealEnvironment>) -> EligibilityGate<RealEnvironment> {
        EligibilityGate::new(
            |unixname: String| async move {
                match unixname.as_str() {
                    "carol" => Err(anyhow::anyhow!("lookup failed")),
                    user => Ok(user == "alice"),
                }
            },
            env.clone(),
        )
    }

    fn bus_id() -> Option<BusId> {
        Some(BusId {
            agent_bus_id: "codex.alice.factory".to_owned(),
        })
    }

    fn append() -> AppendRequest {
        AppendRequest {
            bus_id: bus_id(),
            payload: Some(Payload {
                payload: Some(payload::Payload::AgentOutput(AgentOutput {
                    agent_output: Some(agent_output::AgentOutput::StringAgentOutput(
                        "output".into(),
                    )),
                })),
            }),
            ..Default::default()
        }
    }

    fn poll() -> PollRequest {
        PollRequest {
            bus_id: bus_id(),
            max_entries: 10,
            ..Default::default()
        }
    }

    fn alice() -> RequestContext {
        RequestContext::default().with_user("alice")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn build_gated_on_admits_requests_through_the_gate() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let env = Rc::new(RealEnvironment::new());
                let bus = factory(&Rc::default())
                    .build_gated_on(env.clone(), ParsedBackend::Memory, gate(&env))
                    .unwrap();
                let bob = bus.for_caller(RequestContext::default().with_user("bob"));
                let carol = bus.for_caller(RequestContext::default().with_user("carol"));

                for error in [
                    bus.append(append()).await.expect_err("no caller"),
                    bob.append(append()).await.expect_err("bob is not eligible"),
                    bob.poll(poll()).await.expect_err("bob is not eligible"),
                ] {
                    assert!(
                        matches!(error, AgentBusError::InvalidArgument(_)),
                        "{error:?}"
                    );
                }
                let error = carol
                    .append(append())
                    .await
                    .expect_err("carol's lookup fails");
                assert!(matches!(error, AgentBusError::Unavailable(_)), "{error:?}");

                let alice = bus.for_caller(alice());
                alice.append(append()).await.expect("alice is eligible");
                assert_eq!(
                    alice.poll(poll()).await.unwrap().entries.len(),
                    1,
                    "only alice's append should apply"
                );
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn build_gated_on_builds_one_observable_backend() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("bus.db").display().to_string();
                let env = Rc::new(RealEnvironment::new());

                let builds = Rc::default();
                factory(&builds)
                    .build_gated_on(env.clone(), ParsedBackend::Sqlite(path), gate(&env))
                    .unwrap()
                    .for_caller(alice())
                    .append(append())
                    .await
                    .expect("alice is eligible");
                assert_eq!(builds.get(), 2, "one metrics and one logger handle");
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sqlite_factory_fences_writes_on_an_existing_bus() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("bus.db").display().to_string();
                let fences = || async {
                    SqliteDb::open(Path::new(&path))
                        .unwrap()
                        .query_rows("SELECT COUNT(*) FROM conditional_write_fence", (), |row| {
                            row.get::<_, i64>(0)
                        })
                        .await
                        .unwrap()
                };
                let db = SqliteDb::open(Path::new(&path)).unwrap();
                let backing =
                    SqliteConditionalWriteSpace::new(&db, WindowedSequencer::WINDOW_SIZE).unwrap();
                let plain = build_write_once_bus(
                    WriteOnceSpaceAdapter::new(backing),
                    Rc::new(RealEnvironment::new()),
                    ExtremelyUnsafeNoOpGate,
                );
                plain.append(append()).await.unwrap();
                assert_eq!(fences().await, vec![0]);

                for earlier in 1..=2 {
                    let env = Rc::new(RealEnvironment::new());
                    let bus = factory(&Rc::default())
                        .build_gated_on(
                            env,
                            ParsedBackend::Sqlite(path.clone()),
                            ExtremelyUnsafeNoOpGate,
                        )
                        .unwrap();
                    assert_eq!(
                        bus.poll(poll()).await.unwrap().entries.len(),
                        earlier,
                        "stage {earlier} should read every earlier stage's append"
                    );
                    bus.append(append()).await.unwrap();
                    assert_eq!(fences().await, vec![1]);
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unsupported_backends_fail() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let env = Rc::new(RealEnvironment::new());
                let backend = ParsedBackend::Other("unknown://bus".to_owned());
                assert!(
                    factory(&Rc::default())
                        .build_gated_on(env.clone(), backend, gate(&env))
                        .is_err()
                );
            })
            .await;
    }
}
