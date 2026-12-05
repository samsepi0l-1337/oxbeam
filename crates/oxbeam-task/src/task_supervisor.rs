use crate::{Task, TaskSupervisorError};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Default)]
struct Inner;
/// Supervises independent tasks.
#[derive(Clone, Debug, Default)]
pub struct TaskSupervisor {
    inner: Arc<Inner>,
}
impl TaskSupervisor {
    /// Creates a supervisor without a child limit.
    pub fn new() -> Self {
        Self::default()
    }
    /// Creates a supervisor with a child limit.
    #[must_use]
    pub fn with_max_children(_max: usize) -> Self {
        Self::default()
    }
    /// Starts a child without returning its result; panics do not reach the caller.
    pub fn start_child<F>(&self, _future: F) -> Result<(), TaskSupervisorError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        Err(TaskSupervisorError::ShuttingDown)
    }
    /// Starts an unlinked child whose result or panic is returned to its caller.
    pub fn async_nolink<F, T>(&self, _future: F) -> Result<Task<T>, TaskSupervisorError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Err(TaskSupervisorError::ShuttingDown)
    }
    /// Returns the number of running children.
    pub fn children(&self) -> usize {
        let _ = &self.inner;
        0
    }
    /// Waits for children up to the timeout, then aborts the remainder.
    pub async fn shutdown(&self, _timeout: Duration) {}
}
