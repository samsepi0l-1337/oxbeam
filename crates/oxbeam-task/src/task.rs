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
    pub(crate) fn from_handle(handle: tokio::task::JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }
    /// Starts an asynchronous task.
    pub fn spawn<F>(future: F) -> Self
    where
        F: Future<Output = T> + Send + 'static,
    {
        Self {
            handle: Some(tokio::spawn(future)),
        }
    }
    /// Starts a task on a blocking thread.
    pub fn spawn_blocking<F>(f: F) -> Self
    where
        F: FnOnce() -> T + Send + 'static,
    {
        Self {
            handle: Some(tokio::task::spawn_blocking(f)),
        }
    }
    /// Waits for the task, aborting it on timeout.
    pub async fn join_timeout(mut self, timeout: Duration) -> Result<T, TaskError> {
        tokio::time::timeout(timeout, &mut self)
            .await
            .unwrap_or(Err(TaskError::Timeout))
    }
    /// Waits for the task without aborting it on timeout.
    pub async fn yield_timeout(&mut self, timeout: Duration) -> Option<Result<T, TaskError>> {
        tokio::time::timeout(timeout, self).await.ok()
    }
    /// Aborts the task.
    pub fn shutdown(self) {}
    /// Returns whether the task has finished.
    pub fn is_finished(&self) -> bool {
        self.handle
            .as_ref()
            .is_none_or(tokio::task::JoinHandle::is_finished)
    }

    pub(crate) fn abort_handle(&self) -> tokio::task::AbortHandle {
        self.handle
            .as_ref()
            .expect("task handle exists")
            .abort_handle()
    }

    pub(crate) fn detach(mut self) {
        drop(self.handle.take());
    }
}
impl<T: Send + 'static> Future for Task<T> {
    type Output = Result<T, TaskError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let handle = self.handle.as_mut().expect("task polled after completion");
        match Pin::new(handle).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.handle.take();
                Poll::Ready(result.map_err(|error| {
                    if error.is_panic() {
                        let payload = error.into_panic();
                        let message = payload
                            .downcast_ref::<&str>()
                            .map(|s| (*s).to_owned())
                            .or_else(|| payload.downcast_ref::<String>().cloned())
                            .unwrap_or_else(|| "unknown panic".to_owned());
                        TaskError::Panicked(message)
                    } else {
                        TaskError::Cancelled
                    }
                }))
            }
        }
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
