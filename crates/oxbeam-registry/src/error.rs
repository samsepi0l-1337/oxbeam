use oxbeam_core::Pid;

/// An error from registering a process.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RegisterError {
    /// The key belongs to the given process.
    #[error("key already registered by {0}")]
    AlreadyRegistered(Pid),
    /// The process is not alive.
    #[error("process is not alive")]
    NoProc,
}
