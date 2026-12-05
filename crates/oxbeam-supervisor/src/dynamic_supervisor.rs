use crate::{ChildSpec, StartError, SupervisorError};
use oxbeam_core::{Actor, ActorRef, Context, ExitReason, Pid, Process};
use std::time::Duration;
struct DynamicActor;
impl Actor for DynamicActor {
    type Call = ();
    type Reply = ();
    type Cast = ();
    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
}
/// Entry point for building a dynamic supervisor.
pub struct DynamicSupervisor;
impl DynamicSupervisor {
    /// Creates a dynamic supervisor builder.
    pub fn builder() -> DynamicSupervisorBuilder {
        DynamicSupervisorBuilder
    }
}
/// Configures a dynamic supervisor.
#[must_use]
pub struct DynamicSupervisorBuilder;
impl DynamicSupervisorBuilder {
    /// Sets the maximum restart intensity.
    pub fn intensity(self, _max_restarts: u32, _period: Duration) -> Self {
        self
    }
    /// Sets the maximum number of children.
    pub fn max_children(self, _max: usize) -> Self {
        self
    }
    /// Starts the supervisor.
    pub async fn start(self) -> Result<DynamicSupervisorRef, StartError> {
        Err(StartError::ChildFailed {
            id: "stub".into(),
            reason: ExitReason::Error("stub".into()),
        })
    }
}
/// A handle to a dynamic supervisor.
#[derive(Clone, Debug)]
pub struct DynamicSupervisorRef {
    actor: ActorRef<DynamicActor>,
}
impl DynamicSupervisorRef {
    /// Returns the supervisor process identifier.
    pub fn pid(&self) -> Pid {
        self.actor.pid()
    }
    /// Returns the supervisor process.
    pub fn process(&self) -> Process {
        self.actor.process()
    }
    /// Starts a child.
    pub async fn start_child(&self, _spec: ChildSpec) -> Result<Process, SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Terminates a child by process identifier.
    pub async fn terminate_child(&self, _pid: Pid) -> Result<(), SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Counts supervised children.
    pub async fn count_children(&self) -> Result<usize, SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Lists supervised processes.
    pub async fn which_children(&self) -> Result<Vec<Process>, SupervisorError> {
        Err(SupervisorError::NotFound)
    }
    /// Stops the supervisor.
    pub async fn stop(&self) -> ExitReason {
        ExitReason::Error("stub".into())
    }
}
