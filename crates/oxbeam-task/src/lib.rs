//! Elixir-style tasks run work concurrently and return results to their owner.
//! Panic handling requires `panic = "unwind"`.

mod async_stream;
mod error;
mod task;
mod task_supervisor;

pub use async_stream::{StreamOptions, async_stream, blocking_stream};
pub use error::{TaskError, TaskSupervisorError};
pub use task::Task;
pub use task_supervisor::TaskSupervisor;
