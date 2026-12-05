use crate::{ChildSpec, Restart, Shutdown, StartError, Strategy, SupervisorError};
use oxbeam_core::{Actor, ActorRef, Context, ExitReason, Pid, Process};
use std::time::Duration;
struct SupervisorActor;
impl Actor for SupervisorActor {
    type Call = ();
    type Reply = ();
    type Cast = ();
    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
}
/// Entry point for building a supervisor.
pub struct Supervisor;
impl Supervisor {
    /// Creates a supervisor builder.
    pub fn builder() -> SupervisorBuilder {
        SupervisorBuilder {
            strategy: Strategy::default(),
            max_restarts: 3,
            period: Duration::from_secs(5),
            children: Vec::new(),
        }
    }
}
/// Configures a supervisor and its children.
#[must_use]
#[derive(Clone)]
pub struct SupervisorBuilder {
    strategy: Strategy,
    max_restarts: u32,
    period: Duration,
    children: Vec<ChildSpec>,
}
impl SupervisorBuilder {
    /// Sets the restart strategy.
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = strategy;
        self
    }
    /// Sets the maximum restart intensity.
    pub fn intensity(mut self, max_restarts: u32, period: Duration) -> Self {
        self.max_restarts = max_restarts;
        self.period = period;
        self
    }
    /// Adds a child in start order.
    pub fn child(mut self, spec: ChildSpec) -> Self {
        self.children.push(spec);
        self
    }
    /// Starts the supervisor.
    pub async fn start(self) -> Result<SupervisorRef, StartError> {
        Err(StartError::ChildFailed {
            id: "stub".into(),
            reason: ExitReason::Error("stub".into()),
        })
    }
    /// Creates a child specification for a nested supervisor.
    pub fn into_child_spec(self, id: impl Into<String>) -> ChildSpec {
        ChildSpec::new(id, || async { Err(ExitReason::Error("stub".into())) })
            .shutdown(Shutdown::Infinity)
    }
}
/// A handle to a supervisor.
#[derive(Clone, Debug)]
pub struct SupervisorRef {
    actor: ActorRef<SupervisorActor>,
}
impl SupervisorRef {
    /// Returns the supervisor process identifier.
    pub fn pid(&self) -> Pid {
        self.actor.pid()
    }
    /// Returns the supervisor process.
    pub fn process(&self) -> Process {
        self.actor.process()
    }
    /// Lists supervised children.
    pub async fn which_children(&self) -> Result<Vec<ChildInfo>, SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Terminates a child by identifier.
    pub async fn terminate_child(&self, _id: &str) -> Result<(), SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Restarts a child by identifier.
    pub async fn restart_child(&self, _id: &str) -> Result<Process, SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Stops the supervisor.
    pub async fn stop(&self) -> ExitReason {
        ExitReason::Error("stub".into())
    }
}
/// Information about a supervised child.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct ChildInfo {
    /// The child identifier.
    pub id: String,
    /// The running process, if any.
    pub process: Option<Process>,
    /// The restart policy.
    pub restart: Restart,
}
