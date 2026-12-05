//! Acceptance tests for the actor process API.
use oxbeam_core::{
    Actor, ActorRef, CallError, Context, ExitReason, MonitorRef, Pid, Process, SendError, start,
};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, time::timeout};

const LIMIT: Duration = Duration::from_secs(5);
type Events = Arc<Mutex<Vec<Event>>>;

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Init,
    Cast(u32),
    Exit(Pid, ExitReason),
    Down(MonitorRef, Pid, ExitReason),
    Terminate(ExitReason),
}
enum Request {
    Value,
    Panic,
    Slow,
    Link(Process),
    Monitor(Process),
    Demonitor(MonitorRef),
}
enum Reply {
    Value(u32),
    Monitor(MonitorRef),
    Done,
}
struct TestActor {
    events: Events,
    trap: bool,
    init_error: Option<ExitReason>,
    init_stop: Option<ExitReason>,
    count: u32,
}
impl TestActor {
    fn new(events: Events) -> Self {
        Self {
            events,
            trap: false,
            init_error: None,
            init_stop: None,
            count: 0,
        }
    }
}
impl Actor for TestActor {
    type Call = Request;
    type Reply = Reply;
    type Cast = u32;
    async fn init(&mut self, ctx: &mut Context<Self>) -> Result<(), ExitReason> {
        self.events.lock().unwrap().push(Event::Init);
        ctx.trap_exits(self.trap);
        if let Some(reason) = self.init_stop.take() {
            ctx.stop(reason);
        }
        if let Some(reason) = self.init_error.take() {
            return Err(reason);
        }
        Ok(())
    }
    async fn handle_call(&mut self, msg: Request, ctx: &mut Context<Self>) -> Reply {
        match msg {
            Request::Value => Reply::Value(self.count),
            Request::Panic => panic!("handler exploded"),
            Request::Slow => {
                tokio::time::sleep(Duration::from_millis(150)).await;
                Reply::Done
            }
            Request::Link(p) => {
                ctx.link(&p);
                Reply::Done
            }
            Request::Monitor(p) => Reply::Monitor(ctx.monitor(&p)),
            Request::Demonitor(r) => {
                ctx.demonitor(r);
                Reply::Done
            }
        }
    }
    async fn handle_cast(&mut self, msg: u32, _: &mut Context<Self>) {
        if msg == u32::MAX {
            panic!("handler exploded");
        }
        self.count += 1;
        self.events.lock().unwrap().push(Event::Cast(msg));
    }
    async fn handle_exit(&mut self, from: Pid, reason: ExitReason, _: &mut Context<Self>) {
        self.events.lock().unwrap().push(Event::Exit(from, reason));
    }
    async fn handle_down(
        &mut self,
        r: MonitorRef,
        pid: Pid,
        reason: ExitReason,
        _: &mut Context<Self>,
    ) {
        self.events
            .lock()
            .unwrap()
            .push(Event::Down(r, pid, reason));
    }
    async fn terminate(&mut self, reason: &ExitReason) {
        self.events
            .lock()
            .unwrap()
            .push(Event::Terminate(reason.clone()));
    }
}
fn events() -> Events {
    Arc::new(Mutex::new(Vec::new()))
}
async fn started(actor: TestActor) -> ActorRef<TestActor> {
    let result = timeout(LIMIT, start(actor)).await;
    assert!(
        matches!(result, Ok(Ok(_))),
        "start failed or timed out: {result:?}"
    );
    result.unwrap().unwrap()
}
async fn request(actor: &ActorRef<TestActor>, msg: Request) -> Reply {
    let result = timeout(LIMIT, actor.call(msg)).await;
    assert!(matches!(result, Ok(Ok(_))), "call failed or timed out");
    result.unwrap().ok().unwrap()
}
async fn exited(p: &Process) -> ExitReason {
    let result = timeout(LIMIT, p.wait()).await;
    assert!(result.is_ok(), "process did not exit");
    result.unwrap()
}
async fn wait_events(events: &Events, n: usize) {
    let result = timeout(LIMIT, async {
        loop {
            if events.lock().unwrap().len() >= n {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(result.is_ok(), "events did not arrive");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac01_start_runs_init_then_call_returns_reply() {
    let e = events();
    let a = started(TestActor::new(e.clone())).await;
    assert_eq!(*e.lock().unwrap(), vec![Event::Init]);
    assert!(matches!(request(&a, Request::Value).await, Reply::Value(0)));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac02_cast_order_and_dead_send_error() {
    let e = events();
    let a = started(TestActor::new(e.clone())).await;
    for n in 0..3 {
        assert_eq!(a.cast(n), Ok(()));
    }
    assert!(matches!(request(&a, Request::Value).await, Reply::Value(3)));
    assert_eq!(
        *e.lock().unwrap(),
        vec![Event::Init, Event::Cast(0), Event::Cast(1), Event::Cast(2)]
    );
    a.stop(ExitReason::Normal);
    assert_eq!(exited(&a.process()).await, ExitReason::Normal);
    assert_eq!(a.cast(4), Err(SendError));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac03_handler_panic_isolated_to_one_process() {
    let a = started(TestActor::new(events())).await;
    let b = started(TestActor::new(events())).await;
    assert_eq!(a.cast(u32::MAX), Ok(()));
    assert!(
        matches!(exited(&a.process()).await, ExitReason::Panic(s) if s.contains("handler exploded"))
    );
    assert!(matches!(request(&b, Request::Value).await, Reply::Value(0)));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac04_panicking_call_returns_exited_panic() {
    let a = started(TestActor::new(events())).await;
    let result = timeout(LIMIT, a.call(Request::Panic)).await;
    assert!(
        matches!(result, Ok(Err(CallError::Exited(ExitReason::Panic(s)))) if s.contains("handler exploded"))
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac05_call_timeout_and_dead_process() {
    let a = started(TestActor::new(events())).await;
    assert!(matches!(
        timeout(
            LIMIT,
            a.call_timeout(Request::Slow, Duration::from_millis(10))
        )
        .await,
        Ok(Err(CallError::Timeout))
    ));
    a.kill();
    assert_eq!(exited(&a.process()).await, ExitReason::Killed);
    assert!(matches!(
        timeout(LIMIT, a.call(Request::Value)).await,
        Ok(Err(CallError::NoProc))
    ));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac06_stop_terminates_and_kill_does_not() {
    let e = events();
    let a = started(TestActor::new(e.clone())).await;
    let reason = ExitReason::Error("stop".into());
    a.process().stop(reason.clone());
    assert_eq!(exited(&a.process()).await, reason);
    assert!(e.lock().unwrap().contains(&Event::Terminate(reason)));
    let e = events();
    let a = started(TestActor::new(e.clone())).await;
    a.process().kill();
    assert_eq!(exited(&a.process()).await, ExitReason::Killed);
    assert_eq!(*e.lock().unwrap(), vec![Event::Init]);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac07_link_propagates_abnormal_but_not_normal() {
    let a = started(TestActor::new(events())).await;
    let b = started(TestActor::new(events())).await;
    request(&a, Request::Link(b.process())).await;
    let reason = ExitReason::Error("linked".into());
    b.stop(reason.clone());
    assert_eq!(exited(&a.process()).await, reason);
    let a = started(TestActor::new(events())).await;
    let b = started(TestActor::new(events())).await;
    request(&a, Request::Link(b.process())).await;
    b.stop(ExitReason::Normal);
    assert_eq!(exited(&b.process()).await, ExitReason::Normal);
    assert!(matches!(request(&a, Request::Value).await, Reply::Value(0)));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac08_trapping_process_receives_exit_and_survives() {
    let e = events();
    let mut actor = TestActor::new(e.clone());
    actor.trap = true;
    let a = started(actor).await;
    let b = started(TestActor::new(events())).await;
    request(&a, Request::Link(b.process())).await;
    let reason = ExitReason::Error("exit".into());
    b.stop(reason.clone());
    assert_eq!(exited(&b.process()).await, reason);
    wait_events(&e, 2).await;
    assert!(e.lock().unwrap().contains(&Event::Exit(b.pid(), reason)));
    assert!(matches!(request(&a, Request::Value).await, Reply::Value(0)));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac09_monitor_once_dead_immediately_and_demonitor() {
    let e = events();
    let a = started(TestActor::new(e.clone())).await;
    let b = started(TestActor::new(events())).await;
    let r = match request(&a, Request::Monitor(b.process())).await {
        Reply::Monitor(r) => r,
        _ => panic!("expected monitor"),
    };
    b.stop(ExitReason::Normal);
    assert_eq!(exited(&b.process()).await, ExitReason::Normal);
    wait_events(&e, 2).await;
    let r2 = match request(&a, Request::Monitor(b.process())).await {
        Reply::Monitor(r) => r,
        _ => panic!("expected monitor"),
    };
    wait_events(&e, 3).await;
    let c = started(TestActor::new(events())).await;
    let r3 = match request(&a, Request::Monitor(c.process())).await {
        Reply::Monitor(r) => r,
        _ => panic!("expected monitor"),
    };
    request(&a, Request::Demonitor(r3)).await;
    c.stop(ExitReason::Normal);
    assert_eq!(exited(&c.process()).await, ExitReason::Normal);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let locked = e.lock().unwrap();
    assert_eq!(
        locked
            .iter()
            .filter(|v| **v == Event::Down(r, b.pid(), ExitReason::Normal))
            .count(),
        1
    );
    assert_eq!(
        locked
            .iter()
            .filter(|v| **v == Event::Down(r2, b.pid(), ExitReason::Normal))
            .count(),
        1
    );
    assert!(
        !locked
            .iter()
            .any(|v| matches!(v, Event::Down(id, _, _) if *id == r3))
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac10_init_error_and_context_stop_fail_start() {
    let reason = ExitReason::Error("init".into());
    let mut a = TestActor::new(events());
    a.init_error = Some(reason.clone());
    assert!(matches!(timeout(LIMIT, start(a)).await, Ok(Err(r)) if r == reason));
    let mut a = TestActor::new(events());
    a.init_stop = Some(reason.clone());
    assert!(matches!(timeout(LIMIT, start(a)).await, Ok(Err(r)) if r == reason));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac11_pid_unique_and_display() {
    let a = started(TestActor::new(events())).await;
    let b = started(TestActor::new(events())).await;
    let ids = [a.pid(), b.pid()];
    assert_eq!(ids.into_iter().collect::<HashSet<_>>().len(), 2);
    for id in ids {
        assert_eq!(id.to_string(), format!("<0.{}>", id.as_u64()));
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac12_thousand_processes_handle_one_hundred_casts() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    for _ in 0..1000 {
        let tx = tx.clone();
        tokio::spawn(async move {
            let a = started(TestActor::new(events())).await;
            for n in 0..100 {
                assert_eq!(a.cast(n), Ok(()));
            }
            let value = request(&a, Request::Value).await;
            tx.send(matches!(value, Reply::Value(100))).unwrap();
        });
    }
    drop(tx);
    let result = timeout(Duration::from_secs(20), async {
        let mut n = 0;
        while let Some(ok) = rx.recv().await {
            assert!(ok);
            n += 1;
        }
        n
    })
    .await;
    assert_eq!(result.ok(), Some(1000));
}
