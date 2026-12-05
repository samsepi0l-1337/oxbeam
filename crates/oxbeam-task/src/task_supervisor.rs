use crate::{Task, TaskSupervisorError};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Default)]
struct Inner {
    state: Mutex<State>,
    max_children: Option<usize>,
}

#[derive(Debug, Default)]
struct State {
    shutting_down: bool,
    children: Vec<tokio::task::AbortHandle>,
}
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
    pub fn with_max_children(max: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                max_children: Some(max),
            }),
        }
    }
    /// Starts a child without returning its result; panics do not reach the caller.
    ///
    /// # Panics
    /// Panics if called outside a Tokio runtime.
    pub fn start_child<F>(&self, future: F) -> Result<(), TaskSupervisorError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.async_nolink(future)?.detach();
        Ok(())
    }
    /// Starts an unlinked child whose result or panic is returned to its caller.
    ///
    /// # Panics
    /// Panics if called outside a Tokio runtime.
    pub fn async_nolink<F, T>(&self, future: F) -> Result<Task<T>, TaskSupervisorError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let runtime = tokio::runtime::Handle::current();
        let mut state = self
            .inner
            .state
            .lock()
            .expect("supervisor state lock poisoned");
        if state.shutting_down {
            return Err(TaskSupervisorError::ShuttingDown);
        }
        state.children.retain(|child| !child.is_finished());
        if self
            .inner
            .max_children
            .is_some_and(|max| state.children.len() >= max)
        {
            return Err(TaskSupervisorError::MaxChildren);
        }
        let task = Task::from_handle(runtime.spawn(future));
        state.children.push(task.abort_handle());
        Ok(task)
    }
    /// Returns the number of running children.
    pub fn children(&self) -> usize {
        let mut state = self
            .inner
            .state
            .lock()
            .expect("supervisor state lock poisoned");
        state.children.retain(|child| !child.is_finished());
        state.children.len()
    }
    /// Waits for children up to the timeout, then aborts the remainder.
    pub async fn shutdown(&self, timeout: Duration) {
        {
            let mut state = self
                .inner
                .state
                .lock()
                .expect("supervisor state lock poisoned");
            state.shutting_down = true;
        }
        let wait = async {
            while self.children() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        if tokio::time::timeout(timeout, wait).await.is_err() {
            {
                let state = self
                    .inner
                    .state
                    .lock()
                    .expect("supervisor state lock poisoned");
                for child in &state.children {
                    child.abort();
                }
            }
            while self.children() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}
