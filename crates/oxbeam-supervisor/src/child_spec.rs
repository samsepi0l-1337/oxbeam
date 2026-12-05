use crate::{Restart, Shutdown};
use oxbeam_core::{ExitReason, Process};
use std::{fmt, future::Future, pin::Pin, sync::Arc};
type StartFuture = Pin<Box<dyn Future<Output = Result<Process, ExitReason>> + Send>>;
type StartFn = dyn Fn() -> StartFuture + Send + Sync;
/// A child process specification.
#[derive(Clone)]
pub struct ChildSpec {
    id: String,
    pub(crate) start: Arc<StartFn>,
    pub(crate) restart: Restart,
    pub(crate) shutdown: Shutdown,
}
impl ChildSpec {
    /// Creates a child specification with default policies.
    ///
    /// The supervisor waits for the start closure in its own handler. A start
    /// closure that calls its supervisor waits until that work ends, as in OTP.
    pub fn new<F, Fut>(id: impl Into<String>, start: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Process, ExitReason>> + Send + 'static,
    {
        Self {
            id: id.into(),
            start: Arc::new(move || Box::pin(start())),
            restart: Restart::default(),
            shutdown: Shutdown::default(),
        }
    }
    /// Sets the restart policy.
    #[must_use]
    pub fn restart(mut self, restart: Restart) -> Self {
        self.restart = restart;
        self
    }
    /// Sets the shutdown policy.
    #[must_use]
    pub fn shutdown(mut self, shutdown: Shutdown) -> Self {
        self.shutdown = shutdown;
        self
    }
    /// Returns the child identifier.
    pub fn id(&self) -> &str {
        &self.id
    }
}
impl fmt::Debug for ChildSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChildSpec")
            .field("id", &self.id)
            .field("restart", &self.restart)
            .field("shutdown", &self.shutdown)
            .finish_non_exhaustive()
    }
}
