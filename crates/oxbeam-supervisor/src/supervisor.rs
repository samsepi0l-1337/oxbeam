use crate::{ChildSpec, Restart, Shutdown, StartError, Strategy, SupervisorError};
use oxbeam_core::{Actor, ActorRef, Context, ExitReason, Pid, Process};
use std::{
    collections::{HashSet, VecDeque},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

// Allow long-running child starts and shutdowns to complete (up to 24 hours).
pub(crate) const MANAGEMENT_CALL_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) struct ChildState {
    pub(crate) spec: ChildSpec,
    pub(crate) process: Option<Process>,
}
pub(crate) struct SupervisorActor {
    pub(crate) children: Vec<ChildState>,
    pub(crate) strategy: Strategy,
    pub(crate) max_restarts: u32,
    pub(crate) period: Duration,
    pub(crate) times: VecDeque<Instant>,
    pub(crate) dynamic: bool,
    pub(crate) max_children: usize,
    pub(crate) failure: Option<oneshot::Sender<StartError>>,
}
pub(crate) enum Call {
    List,
    TerminateId(String),
    RestartId(String),
    Start(ChildSpec),
    TerminatePid(Pid),
}
pub(crate) enum Reply {
    List(Vec<ChildInfo>),
    Unit(Result<(), SupervisorError>),
    Process(Result<Process, SupervisorError>),
}

struct StartGuard(Option<JoinHandle<Result<Process, ExitReason>>>);

impl Drop for StartGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            tokio::spawn(async move {
                if let Ok(Ok(process)) = handle.await {
                    process.kill();
                }
            });
        }
    }
}

async fn start_child_guarded(spec: &ChildSpec) -> Result<Process, ExitReason> {
    let start = spec.start.clone();
    let mut guard = StartGuard(Some(tokio::spawn(async move { start().await })));
    let result = guard.0.as_mut().expect("start handle present").await;
    guard.0.take();
    match result {
        Ok(result) => result,
        Err(err) if err.is_panic() => {
            let payload = err.into_panic();
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "unknown panic".into());
            Err(ExitReason::Panic(message))
        }
        Err(_) => Err(ExitReason::Killed),
    }
}

async fn shutdown(process: Process, policy: Shutdown) {
    match policy {
        Shutdown::BrutalKill => process.kill(),
        Shutdown::Timeout(duration) => {
            process.stop(ExitReason::Shutdown);
            if tokio::time::timeout(duration, process.wait())
                .await
                .is_err()
            {
                process.kill();
            }
        }
        Shutdown::Infinity => process.stop(ExitReason::Shutdown),
    }
    process.wait().await;
}
impl SupervisorActor {
    async fn stop_at(&mut self, index: usize, ctx: &mut Context<Self>) {
        if let Some(p) = self.children[index].process.clone() {
            ctx.unlink(&p);
            shutdown(p, self.children[index].spec.shutdown).await;
            self.children[index].process = None;
        }
    }
    async fn start_at(
        &mut self,
        index: usize,
        ctx: &mut Context<Self>,
    ) -> Result<Process, ExitReason> {
        let p = start_child_guarded(&self.children[index].spec).await?;
        ctx.link(&p);
        self.children[index].process = Some(p.clone());
        Ok(p)
    }
    fn record_restart(&mut self) -> bool {
        let now = Instant::now();
        while self
            .times
            .front()
            .is_some_and(|t| now.duration_since(*t) > self.period)
        {
            self.times.pop_front();
        }
        self.times.push_back(now);
        self.times.len() <= self.max_restarts as usize
    }
}
impl Actor for SupervisorActor {
    type Call = Call;
    type Reply = Reply;
    type Cast = ();
    async fn init(&mut self, ctx: &mut Context<Self>) -> Result<(), ExitReason> {
        ctx.trap_exits(true);
        for i in 0..self.children.len() {
            if let Err(reason) = self.start_at(i, ctx).await {
                let id = self.children[i].spec.id().to_owned();
                for j in (0..i).rev() {
                    self.stop_at(j, ctx).await;
                }
                if let Some(tx) = self.failure.take() {
                    let _ = tx.send(StartError::ChildFailed {
                        id,
                        reason: reason.clone(),
                    });
                }
                return Err(reason);
            }
        }
        Ok(())
    }
    async fn handle_call(&mut self, call: Call, ctx: &mut Context<Self>) -> Reply {
        match call {
            Call::List => Reply::List(
                self.children
                    .iter()
                    .map(|c| ChildInfo {
                        id: c.spec.id().to_owned(),
                        process: c.process.clone(),
                        restart: c.spec.restart,
                    })
                    .collect(),
            ),
            Call::Start(spec) => {
                if self.children.len() >= self.max_children {
                    return Reply::Process(Err(SupervisorError::MaxChildren));
                }
                self.children.push(ChildState {
                    spec,
                    process: None,
                });
                let i = self.children.len() - 1;
                let result = self
                    .start_at(i, ctx)
                    .await
                    .map_err(SupervisorError::StartFailed);
                if result.is_err() {
                    self.children.pop();
                }
                Reply::Process(result)
            }
            Call::TerminateId(id) => {
                let Some(i) = self.children.iter().position(|c| c.spec.id() == id) else {
                    return Reply::Unit(Err(SupervisorError::NotFound));
                };
                self.stop_at(i, ctx).await;
                if self.children[i].spec.restart == Restart::Temporary {
                    self.children.remove(i);
                }
                Reply::Unit(Ok(()))
            }
            Call::TerminatePid(pid) => {
                let Some(i) = self
                    .children
                    .iter()
                    .position(|c| c.process.as_ref().is_some_and(|p| p.pid() == pid))
                else {
                    return Reply::Unit(Err(SupervisorError::NotFound));
                };
                self.stop_at(i, ctx).await;
                self.children.remove(i);
                Reply::Unit(Ok(()))
            }
            Call::RestartId(id) => {
                let Some(i) = self.children.iter().position(|c| c.spec.id() == id) else {
                    return Reply::Process(Err(SupervisorError::NotFound));
                };
                if self.children[i].process.is_some() {
                    return Reply::Process(Err(SupervisorError::Running));
                }
                Reply::Process(
                    self.start_at(i, ctx)
                        .await
                        .map_err(SupervisorError::StartFailed),
                )
            }
        }
    }
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_exit(&mut self, from: Pid, reason: ExitReason, ctx: &mut Context<Self>) {
        let Some(i) = self
            .children
            .iter()
            .position(|c| c.process.as_ref().is_some_and(|p| p.pid() == from))
        else {
            if !reason.is_normal() {
                ctx.stop(reason);
            }
            return;
        };
        self.children[i].process = None;
        let policy = self.children[i].spec.restart;
        if policy == Restart::Temporary {
            self.children.remove(i);
            return;
        }
        if policy == Restart::Transient && reason.is_graceful() {
            if self.dynamic {
                self.children.remove(i);
            }
            return;
        }
        let start = match self.strategy {
            Strategy::OneForAll => 0,
            _ => i,
        };
        let end = match self.strategy {
            Strategy::OneForOne => i + 1,
            _ => self.children.len(),
        };
        for j in (start..end).rev() {
            self.stop_at(j, ctx).await;
        }
        // Temporary children in a restarted group are removed rather than restarted.
        let mut j = start;
        let mut remaining = end - start;
        while remaining > 0 {
            if self.children[j].spec.restart == Restart::Temporary {
                self.children.remove(j);
            } else {
                j += 1;
            }
            remaining -= 1;
        }
        let end = j;
        loop {
            if !self.record_restart() {
                ctx.stop(ExitReason::Error("max restart intensity reached".into()));
                return;
            }
            let mut failed = false;
            for k in start..end {
                if self.start_at(k, ctx).await.is_err() {
                    failed = true;
                    break;
                }
            }
            if !failed {
                break;
            }
            for k in (start..end).rev() {
                self.stop_at(k, ctx).await;
            }
        }
    }
    async fn terminate(&mut self, _: &ExitReason) {
        for child in self.children.iter_mut().rev() {
            if let Some(p) = child.process.take() {
                shutdown(p, child.spec.shutdown).await;
            }
        }
    }
}
/// Entry point for building a supervisor.
pub struct Supervisor;
impl Supervisor {
    /// Creates a supervisor builder.
    pub fn builder() -> SupervisorBuilder {
        SupervisorBuilder {
            strategy: Strategy::default(),
            max_restarts: 3,
            period: Duration::from_secs(5),
            children: Vec::new(),
        }
    }
}
/// Configures a supervisor and its children.
#[must_use]
#[derive(Clone)]
pub struct SupervisorBuilder {
    strategy: Strategy,
    max_restarts: u32,
    period: Duration,
    children: Vec<ChildSpec>,
}
impl SupervisorBuilder {
    /// Sets the restart strategy.
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = strategy;
        self
    }
    /// Sets the maximum restart intensity.
    pub fn intensity(mut self, max_restarts: u32, period: Duration) -> Self {
        self.max_restarts = max_restarts;
        self.period = period;
        self
    }
    /// Adds a child in start order.
    pub fn child(mut self, spec: ChildSpec) -> Self {
        self.children.push(spec);
        self
    }
    /// Starts the supervisor.
    pub async fn start(self) -> Result<SupervisorRef, StartError> {
        let mut ids = HashSet::new();
        for child in &self.children {
            if !ids.insert(child.id()) {
                return Err(StartError::DuplicateId(child.id().to_owned()));
            }
        }
        let (tx, rx) = oneshot::channel();
        let actor = SupervisorActor {
            children: self
                .children
                .into_iter()
                .map(|spec| ChildState {
                    spec,
                    process: None,
                })
                .collect(),
            strategy: self.strategy,
            max_restarts: self.max_restarts,
            period: self.period,
            times: VecDeque::new(),
            dynamic: false,
            max_children: usize::MAX,
            failure: Some(tx),
        };
        match oxbeam_core::start(actor).await {
            Ok(actor) => Ok(SupervisorRef { actor }),
            Err(reason) => Err(rx.await.unwrap_or(StartError::ChildFailed {
                id: String::new(),
                reason,
            })),
        }
    }
    /// Creates a child specification for a nested supervisor.
    pub fn into_child_spec(self, id: impl Into<String>) -> ChildSpec {
        ChildSpec::new(id, move || {
            let builder = self.clone();
            async move {
                builder
                    .start()
                    .await
                    .map(|s| s.process())
                    .map_err(|e| match e {
                        StartError::ChildFailed { reason, .. } => reason,
                        StartError::DuplicateId(id) => {
                            ExitReason::Error(format!("duplicate child id: {id}"))
                        }
                    })
            }
        })
        .shutdown(Shutdown::Infinity)
    }
}
/// A handle to a supervisor.
#[derive(Clone, Debug)]
pub struct SupervisorRef {
    actor: ActorRef<SupervisorActor>,
}
impl SupervisorRef {
    /// Returns the supervisor process identifier.
    pub fn pid(&self) -> Pid {
        self.actor.pid()
    }
    /// Returns the supervisor process.
    pub fn process(&self) -> Process {
        self.actor.process()
    }
    /// Lists supervised children.
    pub async fn which_children(&self) -> Result<Vec<ChildInfo>, SupervisorError> {
        match self
            .actor
            .call(Call::List)
            .await
            .map_err(SupervisorError::Call)?
        {
            Reply::List(v) => Ok(v),
            _ => unreachable!(),
        }
    }
    /// Terminates a child by identifier.
    pub async fn terminate_child(&self, id: &str) -> Result<(), SupervisorError> {
        match self
            .actor
            .call_timeout(Call::TerminateId(id.into()), MANAGEMENT_CALL_TIMEOUT)
            .await
            .map_err(SupervisorError::Call)?
        {
            Reply::Unit(v) => v,
            _ => unreachable!(),
        }
    }
    /// Restarts a child by identifier.
    pub async fn restart_child(&self, id: &str) -> Result<Process, SupervisorError> {
        match self
            .actor
            .call_timeout(Call::RestartId(id.into()), MANAGEMENT_CALL_TIMEOUT)
            .await
            .map_err(SupervisorError::Call)?
        {
            Reply::Process(v) => v,
            _ => unreachable!(),
        }
    }
    /// Stops the supervisor.
    pub async fn stop(&self) -> ExitReason {
        self.actor.stop(ExitReason::Shutdown);
        self.actor.wait().await
    }
}
/// Information about a supervised child.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct ChildInfo {
    /// The child identifier.
    pub id: String,
    /// The running process, if any.
    pub process: Option<Process>,
    /// The restart policy.
    pub restart: Restart,
}
