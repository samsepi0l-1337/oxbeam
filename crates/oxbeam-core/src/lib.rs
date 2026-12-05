//! Elixir/OTP-inspired actors and processes. Requires `panic = "unwind"`.
mod actor;
mod actor_ref;
mod context;
mod error;
mod exit_reason;
mod pid;
mod process;
mod spawn;
pub use actor::Actor;
pub use actor_ref::ActorRef;
pub use context::Context;
pub use error::{CallError, SendError};
pub use exit_reason::ExitReason;
pub use pid::Pid;
pub use process::{MonitorRef, Process};
pub use spawn::{spawn, start};
