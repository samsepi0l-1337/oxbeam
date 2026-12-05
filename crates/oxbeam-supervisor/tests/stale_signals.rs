//! Regression tests for exit signals from former children.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oxbeam_core::{Actor, ActorRef, Context, Process};
use oxbeam_supervisor::{ChildSpec, Strategy, Supervisor, SupervisorRef};

const LIMIT: Duration = Duration::from_secs(2);
type Workers = Arc<Mutex<Vec<ActorRef<Worker>>>>;

struct Worker;
impl Actor for Worker {
    type Call = ();
    type Reply = ();
    type Cast = ();
    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {
        panic!("worker crash");
    }
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("operation timed out")
}

fn spec(id: &'static str, workers: &Workers) -> ChildSpec {
    let workers = workers.clone();
    ChildSpec::new(id, move || {
        let workers = workers.clone();
        async move {
            let actor = bounded(oxbeam_core::start(Worker)).await?;
            workers.lock().unwrap().push(actor.clone());
            Ok(actor.process())
        }
    })
}

async fn start(strategy: Strategy, ids: &[&'static str], workers: &Workers) -> SupervisorRef {
    let mut builder = Supervisor::builder()
        .strategy(strategy)
        .intensity(10, Duration::from_secs(5));
    for id in ids {
        builder = builder.child(spec(id, workers));
    }
    bounded(builder.start()).await.expect("start supervisor")
}

async fn processes(s: &SupervisorRef, ids: &[&str]) -> Vec<Process> {
    let list = bounded(s.which_children()).await.expect("which children");
    assert_eq!(list.len(), ids.len());
    ids.iter()
        .map(|id| {
            list.iter()
                .find(|child| child.id == *id)
                .and_then(|child| child.process.clone())
                .expect("running child")
        })
        .collect()
}

fn crash(workers: &Workers, process: &Process) {
    let worker = workers
        .lock()
        .unwrap()
        .iter()
        .find(|worker| worker.pid() == process.pid())
        .unwrap()
        .clone();
    let _ = worker.cast(());
}

async fn group_case(strategy: Strategy, ids: &[&'static str], crash_indices: [usize; 2]) {
    for iteration in 0..50 {
        let workers = Workers::default();
        let s = bounded(start(strategy, ids, &workers)).await;
        let before = bounded(processes(&s, ids)).await;
        crash(&workers, &before[crash_indices[0]]);
        crash(&workers, &before[crash_indices[1]]);
        bounded(async {
            loop {
                let after = bounded(processes(&s, ids)).await;
                if crash_indices
                    .iter()
                    .all(|&i| after[i].pid() != before[i].pid())
                {
                    if strategy == Strategy::RestForOne {
                        assert_eq!(after[0].pid(), before[0].pid(), "iteration {iteration}");
                    }
                    assert!(s.process().is_alive(), "iteration {iteration}");
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        bounded(s.stop()).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sx01_one_for_all_simultaneous_crashes() {
    tokio::time::timeout(
        Duration::from_secs(120),
        group_case(Strategy::OneForAll, &["a", "b"], [0, 1]),
    )
    .await
    .expect("iterations timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sx02_rest_for_one_simultaneous_crashes() {
    tokio::time::timeout(
        Duration::from_secs(120),
        group_case(Strategy::RestForOne, &["a", "b", "c"], [1, 2]),
    )
    .await
    .expect("iterations timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sx03_terminate_after_crash_then_restart() {
    for iteration in 0..50 {
        let workers = Workers::default();
        let s = bounded(start(Strategy::OneForOne, &["a"], &workers)).await;
        let before = bounded(processes(&s, &["a"])).await;
        crash(&workers, &before[0]);
        bounded(s.terminate_child("a"))
            .await
            .expect("terminate child");
        bounded(s.restart_child("a")).await.expect("restart child");
        assert!(s.process().is_alive(), "iteration {iteration}");
        bounded(processes(&s, &["a"])).await;
        bounded(s.stop()).await;
    }
}
