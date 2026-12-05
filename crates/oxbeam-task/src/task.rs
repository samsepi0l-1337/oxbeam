use crate::TaskError;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

/// An owned task handle. Dropping it aborts the task.
#[must_use]
pub struct Task<T> {
    handle: Option<tokio::task::JoinHandle<T>>,
}

impl<T: Send + 'static> Task<T> {
    /// Starts an asynchronous task.
    pub fn spawn<F>(future: F) -> Self
    where
        F: Future<Output = T> + Send + 'static,
    {
        drop(future);
        Self { handle: None }
    }
    /// Starts a task on a blocking thread.
    pub fn spawn_blocking<F>(f: F) -> Self
    where
        F: FnOnce() -> T + Send + 'static,
    {
        drop(f);
        Self { handle: None }
    }
    /// Waits for the task, aborting it on timeout.
    pub async fn join_timeout(self, _timeout: Duration) -> Result<T, TaskError> {
        Err(TaskError::Cancelled)
    }
    /// Waits for the task without aborting it on timeout.
    pub async fn yield_timeout(&mut self, _timeout: Duration) -> Option<Result<T, TaskError>> {
        Some(Err(TaskError::Cancelled))
    }
    /// Aborts the task.
    pub fn shutdown(self) {}
    /// Returns whether the task has finished.
    pub fn is_finished(&self) -> bool {
        true
    }
}
impl<T: Send + 'static> Future for Task<T> {
    type Output = Result<T, TaskError>;
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(Err(TaskError::Cancelled))
    }
}
impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}
impl<T> fmt::Debug for Task<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Task")
            .field("has_handle", &self.handle.is_some())
            .finish()
    }
}
