//! Elixir/OTP-inspired actors, supervision trees, registries, and parallel tasks.
//!
//! Supervision and retries aim to avoid permanent outages from process crashes.
//! This single-node library cannot cover hardware, operating system, or power faults.
//! Crash isolation requires `panic = "unwind"`.

mod application;
mod call_named;

pub use application::{Application, ApplicationRef, Backoff};
pub use call_named::{CallNamedError, RetryPolicy, call_named};
pub use oxbeam_core::{
    Actor, ActorRef, CallError, Context, ExitReason, MonitorRef, Pid, Process, SendError, spawn,
    start,
};

/// Supervision trees and child specifications.
pub mod supervisor {
    pub use oxbeam_supervisor::{
        ChildInfo, ChildSpec, DynamicSupervisor, DynamicSupervisorBuilder, DynamicSupervisorRef,
        Restart, Shutdown, StartError, Strategy, Supervisor, SupervisorBuilder, SupervisorError,
        SupervisorRef,
    };
}

/// Process registration and lookup.
pub mod registry {
    pub use oxbeam_registry::{Keys, RegisterError, Registry};
}

/// Concurrent tasks and streams.
pub mod task {
    pub use oxbeam_task::{
        StreamOptions, Task, TaskError, TaskSupervisor, TaskSupervisorError, async_stream,
        blocking_stream,
    };
}
