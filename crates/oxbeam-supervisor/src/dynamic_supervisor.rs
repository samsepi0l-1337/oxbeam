use crate::supervisor::{Call, MANAGEMENT_CALL_TIMEOUT, Reply, SupervisorActor};
use crate::{ChildSpec, StartError, Strategy, SupervisorError};
use oxbeam_core::{ActorRef, ExitReason, Pid, Process};
use std::{collections::VecDeque, time::Duration};

/// Entry point for building a dynamic supervisor.
pub struct DynamicSupervisor;
impl DynamicSupervisor {
    /// Creates a dynamic supervisor builder.
    pub fn builder() -> DynamicSupervisorBuilder {
        DynamicSupervisorBuilder {
            max_restarts: 3,
            period: Duration::from_secs(5),
            max_children: usize::MAX,
        }
    }
}
/// Configures a dynamic supervisor.
#[must_use]
pub struct DynamicSupervisorBuilder {
    max_restarts: u32,
    period: Duration,
    max_children: usize,
}
impl DynamicSupervisorBuilder {
    /// Sets the maximum restart intensity.
    pub fn intensity(mut self, max_restarts: u32, period: Duration) -> Self {
        self.max_restarts = max_restarts;
        self.period = period;
        self
    }
    /// Sets the maximum number of children.
    pub fn max_children(mut self, max: usize) -> Self {
        self.max_children = max;
        self
    }
    /// Starts the supervisor.
    pub async fn start(self) -> Result<DynamicSupervisorRef, StartError> {
        let actor = SupervisorActor {
            children: Vec::new(),
            strategy: Strategy::OneForOne,
            max_restarts: self.max_restarts,
            period: self.period,
            times: VecDeque::new(),
            dynamic: true,
            max_children: self.max_children,
            failure: None,
        };
        oxbeam_core::start(actor)
            .await
            .map(|actor| DynamicSupervisorRef { actor })
            .map_err(|reason| StartError::ChildFailed {
                id: String::new(),
                reason,
            })
    }
}
/// A handle to a dynamic supervisor.
#[derive(Clone, Debug)]
pub struct DynamicSupervisorRef {
    actor: ActorRef<SupervisorActor>,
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
    pub async fn start_child(&self, spec: ChildSpec) -> Result<Process, SupervisorError> {
        match self
            .actor
            .call_timeout(Call::Start(spec), MANAGEMENT_CALL_TIMEOUT)
            .await
            .map_err(SupervisorError::Call)?
        {
            Reply::Process(v) => v,
            _ => unreachable!(),
        }
    }
    /// Terminates a child by process identifier.
    pub async fn terminate_child(&self, pid: Pid) -> Result<(), SupervisorError> {
        match self
            .actor
            .call_timeout(Call::TerminatePid(pid), MANAGEMENT_CALL_TIMEOUT)
            .await
            .map_err(SupervisorError::Call)?
        {
            Reply::Unit(v) => v,
            _ => unreachable!(),
        }
    }
    /// Counts supervised children.
    pub async fn count_children(&self) -> Result<usize, SupervisorError> {
        Ok(self.which_children().await?.len())
    }
    /// Lists supervised processes.
    pub async fn which_children(&self) -> Result<Vec<Process>, SupervisorError> {
        match self
            .actor
            .call(Call::List)
            .await
            .map_err(SupervisorError::Call)?
        {
            Reply::List(v) => Ok(v.into_iter().filter_map(|c| c.process).collect()),
            _ => unreachable!(),
        }
    }
    /// Stops the supervisor.
    pub async fn stop(&self) -> ExitReason {
        self.actor.stop(ExitReason::Shutdown);
        self.actor.wait().await
    }
}
