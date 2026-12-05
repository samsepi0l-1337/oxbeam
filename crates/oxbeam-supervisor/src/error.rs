use oxbeam_core::{CallError, ExitReason};
/// A supervisor could not start.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StartError {
    /// A child failed to start.
    #[error("child {id} failed to start: {reason}")]
    ChildFailed {
        /// The child identifier.
        id: String,
        /// The failure reason.
        reason: ExitReason,
    },
}
/// An operation on a supervisor failed.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SupervisorError {
    /// The child was not found.
    #[error("child not found")]
    NotFound,
    /// The child is already running.
    #[error("child is running")]
    Running,
    /// The child limit was reached.
    #[error("maximum children reached")]
    MaxChildren,
    /// A child failed to start.
    #[error("child failed to start: {0}")]
    StartFailed(ExitReason),
    /// A supervisor call failed.
    #[error("supervisor call failed: {0}")]
    Call(CallError),
}
