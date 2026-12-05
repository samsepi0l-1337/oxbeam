use std::time::Duration;
/// Determines which children restart after a failure.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Strategy {
    /// Restart the failed child.
    #[default]
    OneForOne,
    /// Restart all children.
    OneForAll,
    /// Restart the failed child and later children.
    RestForOne,
}
/// Determines when a child is restarted.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Restart {
    /// Always restart.
    #[default]
    Permanent,
    /// Restart after abnormal exits.
    Transient,
    /// Never restart.
    Temporary,
}
/// Determines how a child is stopped.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Shutdown {
    /// Kill immediately.
    BrutalKill,
    /// Wait before killing.
    Timeout(Duration),
    /// Wait indefinitely.
    ///
    /// The supervisor waits for shutdown in its own handler. A child that
    /// calls its supervisor from its stop path waits until that work ends,
    /// as in OTP.
    Infinity,
}
impl Default for Shutdown {
    fn default() -> Self {
        Self::Timeout(Duration::from_secs(5))
    }
}
