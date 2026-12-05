//! Regression tests for process signals.
use oxbeam_core::{Actor, ActorRef, Context, ExitReason, MonitorRef, Pid, Process, start};
use std::{
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::oneshot, time::timeout};

const LIMIT: Duration = Duration::from_secs(2);

enum Call {
    Link(Process),
    LinkUnlink(Process),
    MonitorDemonitor(Process),
    Block(oneshot::Sender<()>, oneshot::Receiver<()>),
    Ping,
}

struct Probe {
    trap: bool,
    exits: Arc<Mutex<Vec<Pid>>>,
    downs: Arc<Mutex<Vec<MonitorRef>>>,
    terminated: Arc<Mutex<Vec<(ExitReason, bool)>>>,
    dropped: Arc<Mutex<bool>>,
}

struct DropFlag(Arc<Mutex<bool>>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = true;
    }
}

impl Actor for Probe {
    type Call = Call;
    type Reply = ();
    type Cast = oneshot::Sender<()>;

    async fn init(&mut self, ctx: &mut Context<Self>) -> Result<(), ExitReason> {
        ctx.trap_exits(self.trap);
        Ok(())
    }
    async fn handle_call(&mut self, msg: Call, ctx: &mut Context<Self>) {
        match msg {
            Call::Link(p) => ctx.link(&p),
            Call::LinkUnlink(p) => {
                ctx.link(&p);
                ctx.unlink(&p);
            }
            Call::MonitorDemonitor(p) => {
                let r = ctx.monitor(&p);
                ctx.demonitor(r);
            }
            Call::Block(ready, release) => {
                let _flag = DropFlag(self.dropped.clone());
                let _ = ready.send(());
                let _ = timeout(LIMIT, release).await;
            }
            Call::Ping => {}
        }
    }
    async fn handle_cast(&mut self, ready: Self::Cast, _: &mut Context<Self>) {
        let _flag = DropFlag(self.dropped.clone());
        let _ = ready.send(());
        let _ = timeout(LIMIT * 2, pending::<()>()).await;
    }
    async fn handle_exit(&mut self, pid: Pid, _: ExitReason, _: &mut Context<Self>) {
        self.exits.lock().unwrap().push(pid);
    }
    async fn handle_down(&mut self, r: MonitorRef, _: Pid, _: ExitReason, _: &mut Context<Self>) {
        self.downs.lock().unwrap().push(r);
    }
    async fn terminate(&mut self, reason: &ExitReason) {
        self.terminated
            .lock()
            .unwrap()
            .push((reason.clone(), *self.dropped.lock().unwrap()));
    }
}

fn probe(trap: bool) -> Probe {
    Probe {
        trap,
        exits: Arc::default(),
        downs: Arc::default(),
        terminated: Arc::default(),
        dropped: Arc::default(),
    }
}
async fn started(p: Probe) -> ActorRef<Probe> {
    timeout(LIMIT, start(p)).await.unwrap().unwrap()
}
async fn call(a: &ActorRef<Probe>, msg: Call) {
    timeout(LIMIT, a.call(msg)).await.unwrap().unwrap();
}
async fn wait(p: &Process) -> ExitReason {
    timeout(LIMIT, p.wait())
        .await
        .expect("process did not exit")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx01_stop_while_cast_awaits_drops_handler_before_terminate() {
    let p = probe(false);
    let terminated = p.terminated.clone();
    let a = started(p).await;
    let (ready, rx) = oneshot::channel();
    a.cast(ready).unwrap();
    timeout(LIMIT, rx).await.unwrap().unwrap();
    let reason = ExitReason::Error("stop".into());
    a.process().stop(reason.clone());
    assert_eq!(wait(&a.process()).await, reason);
    assert_eq!(*terminated.lock().unwrap(), vec![(reason, true)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx01_linked_exit_stops_while_handler_awaits() {
    let a = started(probe(false)).await;
    let b = started(probe(false)).await;
    call(&a, Call::Link(b.process())).await;
    let (ready, rx) = oneshot::channel();
    a.cast(ready).unwrap();
    timeout(LIMIT, rx).await.unwrap().unwrap();
    let reason = ExitReason::Error("peer".into());
    b.stop(reason.clone());
    assert_eq!(wait(&a.process()).await, reason);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx02_trapped_exit_survives_awaiting_handler() {
    let p = probe(true);
    let exits = p.exits.clone();
    let a = started(p).await;
    let b = started(probe(false)).await;
    call(&a, Call::Link(b.process())).await;
    let (ready, rx) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let actor = a.clone();
    let task = tokio::spawn(async move { call(&actor, Call::Block(ready, gate)).await });
    timeout(LIMIT, rx).await.unwrap().unwrap();
    b.stop(ExitReason::Error("peer".into()));
    wait(&b.process()).await;
    release.send(()).unwrap();
    timeout(LIMIT, task).await.unwrap().unwrap();
    timeout(LIMIT, async {
        loop {
            if exits.lock().unwrap().contains(&b.pid()) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("exit was lost");
    assert!(a.is_alive());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx03_unlink_suppresses_queued_exit_and_concurrent_exit() {
    for trap in [true, false] {
        for _ in 0..200 {
            let p = probe(trap);
            let exits = p.exits.clone();
            let a = started(p).await;
            let b = started(probe(false)).await;
            b.stop(ExitReason::Error("peer".into()));
            wait(&b.process()).await;
            call(&a, Call::LinkUnlink(b.process())).await;
            call(&a, Call::Ping).await;
            assert!(a.is_alive());
            assert!(!exits.lock().unwrap().contains(&b.pid()));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx04_demonitor_suppresses_already_dead_down() {
    let p = probe(false);
    let downs = p.downs.clone();
    let a = started(p).await;
    let b = started(probe(false)).await;
    b.stop(ExitReason::Normal);
    wait(&b.process()).await;
    call(&a, Call::MonitorDemonitor(b.process())).await;
    call(&a, Call::Ping).await;
    assert!(downs.lock().unwrap().is_empty());
}

#[test]
fn fx05_wait_after_runtime_shutdown_resolves_killed() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let a = runtime.block_on(async { started(probe(false)).await });
    let wait = a.wait();
    drop(a);
    runtime.shutdown_timeout(LIMIT);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async { timeout(LIMIT, wait).await })
    }));
    assert!(
        matches!(result, Ok(Ok(ExitReason::Killed))),
        "wait must resolve to Killed"
    );
}
