use std::fmt;
/// The reason a process exited.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ExitReason {
    /// Normal completion.
    Normal,
    /// Graceful shutdown.
    Shutdown,
    /// Forced termination.
    Killed,
    /// A panic.
    Panic(String),
    /// An error.
    Error(String),
}
impl ExitReason {
    /// Returns whether this is normal completion.
    #[must_use]
    pub fn is_normal(&self) -> bool {
        matches!(self, Self::Normal)
    }
    /// Returns whether this is normal completion or shutdown.
    #[must_use]
    pub fn is_graceful(&self) -> bool {
        matches!(self, Self::Normal | Self::Shutdown)
    }
}
impl fmt::Display for ExitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => f.write_str("normal"),
            Self::Shutdown => f.write_str("shutdown"),
            Self::Killed => f.write_str("killed"),
            Self::Panic(s) => write!(f, "panic: {s}"),
            Self::Error(s) => write!(f, "error: {s}"),
        }
    }
}
