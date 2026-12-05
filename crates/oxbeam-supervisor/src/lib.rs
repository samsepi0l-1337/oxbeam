//! OTP supervision trees restart children according to a strategy.
//! Restart intensity limits repeated failures, which can escalate to a parent.
mod child_spec;
mod dynamic_supervisor;
mod error;
mod strategy;
mod supervisor;
pub use child_spec::ChildSpec;
pub use dynamic_supervisor::{DynamicSupervisor, DynamicSupervisorBuilder, DynamicSupervisorRef};
pub use error::{StartError, SupervisorError};
pub use strategy::{Restart, Shutdown, Strategy};
pub use supervisor::{ChildInfo, Supervisor, SupervisorBuilder, SupervisorRef};
