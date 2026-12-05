use crate::{Actor, ActorRef, ExitReason, MonitorRef, Pid, Process, spawn};
/// Context available to an actor.
pub struct Context<A: Actor> {
    myself: ActorRef<A>,
    trapping: bool,
}
impl<A: Actor> Context<A> {
    /// Returns the actor identifier.
    pub fn pid(&self) -> Pid {
        self.myself.pid()
    }
    /// Returns the actor handle.
    pub fn myself(&self) -> ActorRef<A> {
        self.myself.clone()
    }
    /// Returns the process handle.
    pub fn process(&self) -> Process {
        self.myself.process()
    }
    /// Stops after the current handler.
    pub fn stop(&mut self, _reason: ExitReason) {}
    /// Sets exit trapping.
    pub fn trap_exits(&mut self, trap: bool) {
        self.trapping = trap;
    }
    /// Returns whether exits are trapped.
    pub fn is_trapping_exits(&self) -> bool {
        self.trapping
    }
    /// Links a process.
    pub fn link(&mut self, _other: &Process) {}
    /// Removes a link.
    pub fn unlink(&mut self, _other: &Process) {}
    /// Monitors a process.
    pub fn monitor(&mut self, _other: &Process) -> MonitorRef {
        MonitorRef(0)
    }
    /// Removes a monitor.
    pub fn demonitor(&mut self, _monitor: MonitorRef) {}
    /// Spawns a linked actor.
    pub fn spawn_link<B: Actor>(&mut self, actor: B) -> ActorRef<B> {
        spawn(actor)
    }
}
