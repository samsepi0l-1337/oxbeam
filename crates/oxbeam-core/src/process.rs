use crate::{ExitReason, Pid};
use std::collections::HashMap;
use std::{
    cmp::Ordering,
    fmt,
    future::Future,
    hash::{Hash, Hasher},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering as AtomicOrdering},
    },
};
use tokio::sync::{mpsc, watch};
use tokio::task::AbortHandle;
static NEXT_MONITOR: AtomicU64 = AtomicU64::new(1);
pub(crate) enum Signal {
    Stop(ExitReason),
    Exit(Pid, ExitReason),
    Down(MonitorRef, Pid, ExitReason),
}
/// A monitor identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MonitorRef(pub(crate) u64);
struct Cell {
    pid: Pid,
    state: Mutex<State>,
    signal: mpsc::UnboundedSender<Signal>,
    exited: watch::Sender<Option<ExitReason>>,
}
struct State {
    reason: Option<ExitReason>,
    links: HashMap<Pid, Process>,
    monitors: HashMap<MonitorRef, Process>,
    watching: HashMap<MonitorRef, Process>,
    abort: Option<AbortHandle>,
}
/// A type-erased process handle.
#[derive(Clone)]
pub struct Process {
    cell: Arc<Cell>,
}
impl Process {
    pub(crate) fn new(signal: mpsc::UnboundedSender<Signal>) -> Self {
        let (exited, _) = watch::channel(None);
        Self {
            cell: Arc::new(Cell {
                pid: Pid::new(),
                signal,
                exited,
                state: Mutex::new(State {
                    reason: None,
                    links: HashMap::new(),
                    monitors: HashMap::new(),
                    watching: HashMap::new(),
                    abort: None,
                }),
            }),
        }
    }
    pub(crate) fn set_abort(&self, abort: AbortHandle) {
        self.cell
            .state
            .lock()
            .expect("process state poisoned")
            .abort = Some(abort);
    }
    pub(crate) fn finish(&self, reason: ExitReason) {
        let (links, monitors, watching) = {
            let mut state = self.cell.state.lock().expect("process state poisoned");
            if state.reason.is_some() {
                return;
            }
            state.reason = Some(reason.clone());
            (
                std::mem::take(&mut state.links),
                std::mem::take(&mut state.monitors),
                std::mem::take(&mut state.watching),
            )
        };
        self.cell.exited.send_replace(Some(reason.clone()));
        if reason.is_graceful() {
            tracing::debug!(pid = %self.pid(), %reason, "process exited");
        } else {
            tracing::error!(pid = %self.pid(), %reason, "process exited");
        }
        for (_, peer) in links {
            let _ = peer
                .cell
                .signal
                .send(Signal::Exit(self.pid(), reason.clone()));
        }
        for (r, peer) in monitors {
            let _ = peer
                .cell
                .signal
                .send(Signal::Down(r, self.pid(), reason.clone()));
        }
        for (r, peer) in watching {
            peer.cell
                .state
                .lock()
                .expect("process state poisoned")
                .monitors
                .remove(&r);
        }
    }
    pub(crate) fn link(&self, other: &Process) {
        if self == other {
            return;
        }
        let (first, second) = if self < other {
            (self, other)
        } else {
            (other, self)
        };
        let mut a = first.cell.state.lock().expect("process state poisoned");
        let mut b = second.cell.state.lock().expect("process state poisoned");
        let (mine, theirs) = if self == first {
            (&mut a, &mut b)
        } else {
            (&mut b, &mut a)
        };
        if mine.reason.is_some() {
            return;
        }
        mine.links.insert(other.pid(), other.clone());
        if let Some(reason) = &theirs.reason {
            let _ = self
                .cell
                .signal
                .send(Signal::Exit(other.pid(), reason.clone()));
        } else {
            theirs.links.insert(self.pid(), self.clone());
        }
    }
    pub(crate) fn unlink(&self, other: &Process) {
        if self == other {
            return;
        }
        let (first, second) = if self < other {
            (self, other)
        } else {
            (other, self)
        };
        let mut a = first.cell.state.lock().expect("process state poisoned");
        let mut b = second.cell.state.lock().expect("process state poisoned");
        a.links.remove(&second.pid());
        b.links.remove(&first.pid());
    }
    pub(crate) fn monitor(&self, other: &Process) -> MonitorRef {
        let r = MonitorRef(NEXT_MONITOR.fetch_add(1, AtomicOrdering::Relaxed));
        if self == other {
            let mut s = self.cell.state.lock().expect("process state poisoned");
            s.monitors.insert(r, self.clone());
            s.watching.insert(r, self.clone());
            return r;
        }
        let (first, second) = if self < other {
            (self, other)
        } else {
            (other, self)
        };
        let mut a = first.cell.state.lock().expect("process state poisoned");
        let mut b = second.cell.state.lock().expect("process state poisoned");
        let (mine, theirs) = if self == first {
            (&mut a, &mut b)
        } else {
            (&mut b, &mut a)
        };
        if mine.reason.is_some() {
            return r;
        }
        mine.watching.insert(r, other.clone());
        if let Some(reason) = &theirs.reason {
            let _ = self
                .cell
                .signal
                .send(Signal::Down(r, other.pid(), reason.clone()));
        } else {
            theirs.monitors.insert(r, self.clone());
        }
        r
    }
    pub(crate) fn demonitor(&self, r: MonitorRef) {
        let peer = self
            .cell
            .state
            .lock()
            .expect("process state poisoned")
            .watching
            .remove(&r);
        if let Some(peer) = peer {
            peer.cell
                .state
                .lock()
                .expect("process state poisoned")
                .monitors
                .remove(&r);
        }
    }
    pub(crate) fn take_link(&self, pid: Pid) -> bool {
        self.cell
            .state
            .lock()
            .expect("process state poisoned")
            .links
            .remove(&pid)
            .is_some()
    }
    pub(crate) fn has_link(&self, pid: Pid) -> bool {
        self.cell
            .state
            .lock()
            .expect("process state poisoned")
            .links
            .contains_key(&pid)
    }
    pub(crate) fn take_monitor(&self, r: MonitorRef) -> bool {
        self.cell
            .state
            .lock()
            .expect("process state poisoned")
            .watching
            .remove(&r)
            .is_some()
    }
    /// Returns the process identifier.
    pub fn pid(&self) -> Pid {
        self.cell.pid
    }
    /// Returns whether the process is alive.
    pub fn is_alive(&self) -> bool {
        self.exit_reason().is_none()
    }
    /// Returns the exit reason when dead.
    pub fn exit_reason(&self) -> Option<ExitReason> {
        self.cell
            .state
            .lock()
            .expect("process state poisoned")
            .reason
            .clone()
    }
    /// Requests a graceful stop.
    pub fn stop(&self, reason: ExitReason) {
        let _ = self.cell.signal.send(Signal::Stop(reason));
    }
    /// Kills the process immediately.
    pub fn kill(&self) {
        if let Some(abort) = &self
            .cell
            .state
            .lock()
            .expect("process state poisoned")
            .abort
        {
            abort.abort();
        }
    }
    /// Waits for the process to exit.
    pub fn wait(&self) -> impl Future<Output = ExitReason> + Send + 'static {
        let mut rx = self.cell.exited.subscribe();
        async move {
            loop {
                if let Some(reason) = rx.borrow_and_update().clone() {
                    return reason;
                }
                if rx.changed().await.is_err() {
                    return ExitReason::Killed;
                }
            }
        }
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
