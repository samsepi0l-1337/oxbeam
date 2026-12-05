use crate::{ExitReason, Pid};
use std::{
    cmp::Ordering,
    fmt,
    future::Future,
    hash::{Hash, Hasher},
    sync::Arc,
};
/// A monitor identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MonitorRef(pub(crate) u64);
struct Cell {
    pid: Pid,
}
/// A type-erased process handle.
#[derive(Clone)]
pub struct Process {
    cell: Arc<Cell>,
}
impl Process {
    pub(crate) fn new() -> Self {
        Self {
            cell: Arc::new(Cell { pid: Pid::new() }),
        }
    }
    /// Returns the process identifier.
    pub fn pid(&self) -> Pid {
        self.cell.pid
    }
    /// Returns whether the process is alive.
    pub fn is_alive(&self) -> bool {
        false
    }
    /// Returns the exit reason when dead.
    pub fn exit_reason(&self) -> Option<ExitReason> {
        Some(ExitReason::Error("stub".into()))
    }
    /// Requests a graceful stop.
    pub fn stop(&self, _reason: ExitReason) {}
    /// Kills the process immediately.
    pub fn kill(&self) {}
    /// Waits for the process to exit.
    pub fn wait(&self) -> impl Future<Output = ExitReason> + Send + 'static {
        std::future::ready(ExitReason::Error("stub".into()))
    }
}
impl fmt::Debug for Process {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Process").field("pid", &self.pid()).finish()
    }
}
impl PartialEq for Process {
    fn eq(&self, other: &Self) -> bool {
        self.pid() == other.pid()
    }
}
impl Eq for Process {}
impl Hash for Process {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.pid().hash(state);
    }
}
impl PartialOrd for Process {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Process {
    fn cmp(&self, other: &Self) -> Ordering {
        self.pid().cmp(&other.pid())
    }
}
