use crate::{Context, ExitReason, MonitorRef, Pid};
use std::future::Future;
/// An actor handling messages in a process.
pub trait Actor: Sized + Send + 'static {
    /// Request type.
    type Call: Send + 'static;
    /// Reply type.
    type Reply: Send + 'static;
    /// One-way message type.
    type Cast: Send + 'static;
    /// Initializes the actor.
    fn init(
        &mut self,
        _ctx: &mut Context<Self>,
    ) -> impl Future<Output = Result<(), ExitReason>> + Send {
        async { Ok(()) }
    }
    /// Handles a request.
    fn handle_call(
        &mut self,
        msg: Self::Call,
        ctx: &mut Context<Self>,
    ) -> impl Future<Output = Self::Reply> + Send;
    /// Handles a one-way message.
    fn handle_cast(
        &mut self,
        msg: Self::Cast,
        ctx: &mut Context<Self>,
    ) -> impl Future<Output = ()> + Send;
    /// Handles a trapped exit; stops by default for non-normal reasons.
    fn handle_exit(
        &mut self,
        _from: Pid,
        reason: ExitReason,
        ctx: &mut Context<Self>,
    ) -> impl Future<Output = ()> + Send {
        async move {
            if !reason.is_normal() {
                ctx.stop(reason);
            }
        }
    }
    /// Handles a monitor notification.
    fn handle_down(
        &mut self,
        _monitor: MonitorRef,
        _pid: Pid,
        _reason: ExitReason,
        _ctx: &mut Context<Self>,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Runs on graceful stops, but not after panic or kill.
    fn terminate(&mut self, _reason: &ExitReason) -> impl Future<Output = ()> + Send {
        async {}
    }
}
