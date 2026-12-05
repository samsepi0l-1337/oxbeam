use crate::{Actor, ActorRef, ExitReason, MonitorRef, Pid, Process, spawn};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
/// Context available to an actor.
pub struct Context<A: Actor> {
    myself: ActorRef<A>,
    pub(crate) trapping: Arc<AtomicBool>,
    pub(crate) reason: Option<ExitReason>,
}
impl<A: Actor> Context<A> {
    pub(crate) fn new(myself: ActorRef<A>) -> Self {
        Self {
            myself,
            trapping: Arc::new(AtomicBool::new(false)),
            reason: None,
        }
    }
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
    pub fn stop(&mut self, reason: ExitReason) {
        self.reason = Some(reason);
    }
    /// Sets exit trapping.
    pub fn trap_exits(&mut self, trap: bool) {
        self.trapping.store(trap, Ordering::Relaxed);
    }
    /// Returns whether exits are trapped.
    pub fn is_trapping_exits(&self) -> bool {
        self.trapping.load(Ordering::Relaxed)
    }
    /// Links a process.
    pub fn link(&mut self, other: &Process) {
        self.process().link(other);
    }
    /// Removes a link.
    pub fn unlink(&mut self, other: &Process) {
        self.process().unlink(other);
    }
    /// Monitors a process.
    pub fn monitor(&mut self, other: &Process) -> MonitorRef {
        self.process().monitor(other)
    }
    /// Removes a monitor.
    pub fn demonitor(&mut self, monitor: MonitorRef) {
        self.process().demonitor(monitor);
    }
    /// Spawns a linked actor.
    pub fn spawn_link<B: Actor>(&mut self, actor: B) -> ActorRef<B> {
        let child = spawn(actor);
        self.link(&child.process());
        child
    }
}
