use crate::ExitReason;
/// An error from an actor call.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    /// The call timed out.
    #[error("call timed out")]
    Timeout,
    /// The process is not alive.
    #[error("process is not alive")]
    NoProc,
    /// The process exited before replying.
    #[error("process exited: {0}")]
    Exited(ExitReason),
}
/// A message could not be sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("process is not alive")]
pub struct SendError;
