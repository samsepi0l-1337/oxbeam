/// An error returned by a task.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TaskError {
    /// The task timed out.
    #[error("task timed out")]
    Timeout,
    /// The task panicked with a message.
    #[error("task panicked: {0}")]
    Panicked(String),
    /// The task was cancelled.
    #[error("task cancelled")]
    Cancelled,
}

/// An error returned by a task supervisor.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TaskSupervisorError {
    /// The supervisor reached its child limit.
    #[error("maximum children reached")]
    MaxChildren,
    /// The supervisor is shutting down.
    #[error("supervisor is shutting down")]
    ShuttingDown,
}
