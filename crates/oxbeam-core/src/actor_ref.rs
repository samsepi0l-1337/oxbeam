use crate::{Actor, CallError, ExitReason, Pid, Process, SendError};
use std::{fmt, future::Future, time::Duration};
use tokio::sync::mpsc;
pub(crate) enum Envelope<A: Actor> {
    Call(A::Call, tokio::sync::oneshot::Sender<A::Reply>),
    Cast(A::Cast),
}
/// A typed actor handle.
pub struct ActorRef<A: Actor> {
    process: Process,
    sender: mpsc::UnboundedSender<Envelope<A>>,
}
impl<A: Actor> ActorRef<A> {
    pub(crate) fn new(process: Process, sender: mpsc::UnboundedSender<Envelope<A>>) -> Self {
        Self { process, sender }
    }
    /// Default call timeout.
    pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(5);
    /// Returns the process identifier.
    pub fn pid(&self) -> Pid {
        self.process.pid()
    }
    /// Returns the type-erased handle.
    pub fn process(&self) -> Process {
        self.process.clone()
    }
    /// Returns whether the actor is alive.
    pub fn is_alive(&self) -> bool {
        self.process.is_alive()
    }
    /// Sends a request and waits for its reply.
    pub async fn call(&self, msg: A::Call) -> Result<A::Reply, CallError> {
        self.call_timeout(msg, Self::DEFAULT_CALL_TIMEOUT).await
    }
    /// Sends a request with a timeout.
    pub async fn call_timeout(
        &self,
        msg: A::Call,
        timeout: Duration,
    ) -> Result<A::Reply, CallError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if !self.is_alive() || self.sender.send(Envelope::Call(msg, tx)).is_err() {
            return Err(CallError::NoProc);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => Err(CallError::Exited(self.process.wait().await)),
            Err(_) => Err(CallError::Timeout),
        }
    }
    /// Sends a one-way message.
    pub fn cast(&self, msg: A::Cast) -> Result<(), SendError> {
        if !self.is_alive() {
            return Err(SendError);
        }
        self.sender.send(Envelope::Cast(msg)).map_err(|_| SendError)
    }
    /// Requests a graceful stop.
    pub fn stop(&self, reason: ExitReason) {
        self.process.stop(reason);
    }
    /// Kills the actor.
    pub fn kill(&self) {
        self.process.kill();
    }
    /// Waits for the actor to exit.
    pub fn wait(&self) -> impl Future<Output = ExitReason> + Send + 'static {
        self.process.wait()
    }
}
impl<A: Actor> Clone for ActorRef<A> {
    fn clone(&self) -> Self {
        Self {
            process: self.process.clone(),
            sender: self.sender.clone(),
        }
    }
}
impl<A: Actor> fmt::Debug for ActorRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorRef")
            .field("process", &self.process)
            .finish()
    }
}
impl<A: Actor> From<ActorRef<A>> for Process {
    fn from(actor: ActorRef<A>) -> Self {
        actor.process
    }
}
