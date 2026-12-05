//! Acceptance tests for supervision behavior.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oxbeam_core::{Actor, ActorRef, Context, ExitReason, Process};
use oxbeam_supervisor::{
    ChildSpec, DynamicSupervisor, Restart, Shutdown, StartError, Strategy, Supervisor,
    SupervisorError, SupervisorRef,
};

const LIMIT: Duration = Duration::from_secs(2);
type Workers = Arc<Mutex<Vec<ActorRef<Worker>>>>;
type Order = Arc<Mutex<Vec<&'static str>>>;

struct Worker {
    id: &'static str,
    order: Order,
    slow: bool,
}
impl Actor for Worker {
    type Call = ();
    type Reply = ();
    type Cast = ();
    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {
        panic!("worker crash");
    }
    async fn terminate(&mut self, _: &ExitReason) {
        if self.slow {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        self.order.lock().unwrap().push(self.id);
    }
}

fn spec(id: &'static str, workers: &Workers, order: &Order) -> ChildSpec {
    let workers = workers.clone();
    let order = order.clone();
    ChildSpec::new(id, move || {
        let workers = workers.clone();
        let order = order.clone();
        async move {
            let actor = oxbeam_core::start(Worker {
                id,
                order,
                slow: false,
            })
            .await?;
            workers.lock().unwrap().push(actor.clone());
            Ok(actor.process())
        }
    })
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("operation timed out")
}
fn started<T, E: std::fmt::Debug>(result: Result<T, E>) -> T {
    assert!(
        result.is_ok(),
        "supervisor starts: {:?}",
        result.as_ref().err()
    );
    result.ok().unwrap()
}
async fn children(s: &SupervisorRef) -> Vec<oxbeam_supervisor::ChildInfo> {
    bounded(s.which_children()).await.expect("which_children")
}
async fn process(s: &SupervisorRef, id: &str) -> Process {
    children(s)
        .await
        .into_iter()
        .find(|c| c.id == id)
        .and_then(|c| c.process)
        .expect("running child")
}
async fn changed(s: &SupervisorRef, id: &str, old: &Process) -> Process {
    bounded(async {
        loop {
            if let Some(p) = children(s)
                .await
                .into_iter()
                .find(|c| c.id == id)
                .and_then(|c| c.process)
                && p.pid() != old.pid()
            {
                return p;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}
fn crash(workers: &Workers, p: &Process) {
    workers
        .lock()
        .unwrap()
        .iter()
        .find(|a| a.pid() == p.pid())
        .unwrap()
        .cast(())
        .unwrap();
}
async fn start_three(strategy: Strategy, workers: &Workers, order: &Order) -> SupervisorRef {
    started(
        bounded(
            Supervisor::builder()
                .strategy(strategy)
                .child(spec("a", workers, order))
                .child(spec("b", workers, order))
                .child(spec("c", workers, order))
                .start(),
        )
        .await,
    )
}
async fn strategy_case(strategy: Strategy, expected: [bool; 3]) {
    let workers = Workers::default();
    let order = Order::default();
    let s = start_three(strategy, &workers, &order).await;
    let before = [
        process(&s, "a").await,
        process(&s, "b").await,
        process(&s, "c").await,
    ];
    crash(&workers, &before[1]);
    for (i, id) in ["a", "b", "c"].iter().enumerate() {
        if expected[i] {
            let _ = changed(&s, id, &before[i]).await;
        }
    }
    for (i, id) in ["a", "b", "c"].iter().enumerate() {
        assert_eq!(process(&s, id).await.pid() != before[i].pid(), expected[i]);
    }
    bounded(s.stop()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac01_one_for_one_restarts_only_crashed_child() {
    strategy_case(Strategy::OneForOne, [false, true, false]).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac02_one_for_all_restarts_all_children() {
    strategy_case(Strategy::OneForAll, [true, true, true]).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac03_rest_for_one_restarts_crashed_and_later_children() {
    strategy_case(Strategy::RestForOne, [false, true, true]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac04_restart_policies_follow_exit_reason() {
    let w = Workers::default();
    let o = Order::default();
    let s = started(
        bounded(
            Supervisor::builder()
                .child(spec("permanent", &w, &o))
                .child(spec("normal", &w, &o).restart(Restart::Transient))
                .child(spec("shutdown", &w, &o).restart(Restart::Transient))
                .child(spec("panic", &w, &o).restart(Restart::Transient))
                .child(spec("temporary", &w, &o).restart(Restart::Temporary))
                .start(),
        )
        .await,
    );
    let permanent = process(&s, "permanent").await;
    let normal = process(&s, "normal").await;
    let shutdown = process(&s, "shutdown").await;
    let panic = process(&s, "panic").await;
    let temporary = process(&s, "temporary").await;
    permanent.stop(ExitReason::Normal);
    normal.stop(ExitReason::Normal);
    shutdown.stop(ExitReason::Shutdown);
    crash(&w, &panic);
    crash(&w, &temporary);
    let _ = changed(&s, "permanent", &permanent).await;
    let _ = changed(&s, "panic", &panic).await;
    bounded(async {
        loop {
            let list = children(&s).await;
            if !list.iter().any(|c| c.id == "temporary")
                && ["normal", "shutdown"]
                    .iter()
                    .all(|id| list.iter().any(|c| c.id == *id && c.process.is_none()))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!normal.is_alive() && !shutdown.is_alive() && !temporary.is_alive());
    bounded(s.stop()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac05_restart_intensity_stops_supervisor_and_children() {
    let w = Workers::default();
    let o = Order::default();
    let s = started(
        bounded(
            Supervisor::builder()
                .intensity(1, Duration::from_secs(5))
                .child(spec("a", &w, &o))
                .child(spec("b", &w, &o))
                .start(),
        )
        .await,
    );
    let a = process(&s, "a").await;
    let b = process(&s, "b").await;
    crash(&w, &a);
    let next = changed(&s, "a", &a).await;
    crash(&w, &next);
    assert!(
        matches!(bounded(s.process().wait()).await, ExitReason::Error(message) if message.contains("max restart intensity"))
    );
    assert!(!a.is_alive() && !next.is_alive() && !b.is_alive());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac06_inner_supervisor_intensity_escalates_to_outer_restart() {
    let w = Workers::default();
    let o = Order::default();
    let inner = Supervisor::builder()
        .intensity(0, Duration::from_secs(5))
        .child(spec("leaf", &w, &o));
    let outer = started(
        bounded(
            Supervisor::builder()
                .child(inner.into_child_spec("inner"))
                .start(),
        )
        .await,
    );
    let first = process(&outer, "inner").await;
    let leaf = w.lock().unwrap().last().unwrap().process();
    crash(&w, &leaf);
    let second = changed(&outer, "inner", &first).await;
    assert_ne!(first.pid(), second.pid());
    assert!(
        matches!(bounded(first.wait()).await, ExitReason::Error(message) if message.contains("max restart intensity"))
    );
    bounded(outer.stop()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac07_failed_start_reports_id_and_stops_earlier_children() {
    let w = Workers::default();
    let o = Order::default();
    let result = bounded(
        Supervisor::builder()
            .child(spec("first", &w, &o))
            .child(ChildSpec::new("bad", || async {
                Err(ExitReason::Error("failure".into()))
            }))
            .start(),
    )
    .await;
    assert!(
        matches!(result, Err(StartError::ChildFailed { id, reason: ExitReason::Error(reason) }) if id == "bad" && reason == "failure")
    );
    let first = w.lock().unwrap()[0].process();
    assert!(!first.is_alive());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac08_stop_uses_reverse_order_and_timeout_kills() {
    let w = Workers::default();
    let o = Order::default();
    let s = start_three(Strategy::OneForOne, &w, &o).await;
    assert_eq!(bounded(s.stop()).await, ExitReason::Shutdown);
    assert_eq!(*o.lock().unwrap(), vec!["c", "b", "a"]);
    let slow = ChildSpec::new("slow", || async {
        Ok(oxbeam_core::start(Worker {
            id: "slow",
            order: Order::default(),
            slow: true,
        })
        .await?
        .process())
    })
    .shutdown(Shutdown::Timeout(Duration::from_millis(100)));
    let s = started(bounded(Supervisor::builder().child(slow).start()).await);
    let child = process(&s, "slow").await;
    assert_eq!(bounded(s.stop()).await, ExitReason::Shutdown);
    assert_eq!(bounded(child.wait()).await, ExitReason::Killed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac09_terminate_and_restart_child_by_id_and_unknown_id() {
    let w = Workers::default();
    let o = Order::default();
    let s = started(bounded(Supervisor::builder().child(spec("a", &w, &o)).start()).await);
    let first = process(&s, "a").await;
    assert_eq!(
        bounded(s.terminate_child("missing")).await,
        Err(SupervisorError::NotFound)
    );
    assert!(matches!(
        bounded(s.restart_child("missing")).await,
        Err(SupervisorError::NotFound)
    ));
    assert_eq!(bounded(s.terminate_child("a")).await, Ok(()));
    assert!(!first.is_alive());
    let next = bounded(s.restart_child("a")).await.expect("restart child");
    assert_ne!(first.pid(), next.pid());
    assert_eq!(process(&s, "a").await.pid(), next.pid());
    bounded(s.stop()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac10_dynamic_children_limit_termination_and_restart() {
    let w = Workers::default();
    let o = Order::default();
    let s = started(bounded(DynamicSupervisor::builder().max_children(1).start()).await);
    let first = bounded(s.start_child(spec("a", &w, &o)))
        .await
        .expect("start child");
    assert_eq!(bounded(s.count_children()).await, Ok(1));
    assert!(matches!(
        bounded(s.start_child(spec("b", &w, &o))).await,
        Err(SupervisorError::MaxChildren)
    ));
    crash(&w, &first);
    let next = bounded(async {
        loop {
            let list = bounded(s.which_children()).await.expect("which children");
            if let Some(p) = list.into_iter().find(|p| p.pid() != first.pid()) {
                break p;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(bounded(s.count_children()).await, Ok(1));
    assert_eq!(bounded(s.terminate_child(next.pid())).await, Ok(()));
    assert_eq!(bounded(s.count_children()).await, Ok(0));
    assert!(!next.is_alive());
    bounded(s.stop()).await;
}
