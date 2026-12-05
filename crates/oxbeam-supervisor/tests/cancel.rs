//! Regression tests for cancellation during child shutdown.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oxbeam_core::{Actor, ActorRef, Context, ExitReason, Process};
use oxbeam_supervisor::{ChildSpec, DynamicSupervisor, Shutdown, Strategy, Supervisor};

type Workers = Arc<Mutex<Vec<ActorRef<Worker>>>>;
const LIMIT: Duration = Duration::from_secs(3);

struct Worker {
    hangs: bool,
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
        if self.hangs {
            std::future::pending::<()>().await;
        }
    }
}

fn spec(id: &'static str, hangs: bool, workers: &Workers) -> ChildSpec {
    let workers = workers.clone();
    ChildSpec::new(id, move || {
        let workers = workers.clone();
        async move {
            let actor = oxbeam_core::start(Worker { hangs }).await?;
            workers.lock().unwrap().push(actor.clone());
            Ok(actor.process())
        }
    })
    .shutdown(Shutdown::Timeout(Duration::from_millis(500)))
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("operation timed out")
}

async fn assert_all_dead(workers: &Workers) {
    let processes: Vec<Process> = workers
        .lock()
        .unwrap()
        .iter()
        .map(ActorRef::process)
        .collect();
    let waited = tokio::time::timeout(LIMIT, async {
        for process in &processes {
            process.wait().await;
        }
    })
    .await;
    let alive: Vec<_> = processes.iter().filter(|p| p.is_alive()).collect();
    for process in &alive {
        process.kill();
    }
    assert!(waited.is_ok(), "a child did not exit within 3 seconds");
    assert!(alive.is_empty(), "a child remains alive");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kx01_stop_during_static_child_shutdown() {
    let workers = Workers::default();
    let supervisor = bounded(
        Supervisor::builder()
            .child(spec("a", true, &workers))
            .start(),
    )
    .await
    .expect("start supervisor");
    let child = supervisor.clone();
    let task = tokio::spawn(async move { bounded(child.terminate_child("a")).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    bounded(supervisor.stop()).await;
    assert_all_dead(&workers).await;
    let _ = bounded(task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kx02_stop_during_dynamic_child_shutdown() {
    let workers = Workers::default();
    let supervisor = bounded(DynamicSupervisor::builder().start())
        .await
        .expect("start supervisor");
    let process = bounded(supervisor.start_child(spec("a", true, &workers)))
        .await
        .expect("start child");
    let child = supervisor.clone();
    let task = tokio::spawn(async move { bounded(child.terminate_child(process.pid())).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    bounded(supervisor.stop()).await;
    assert_all_dead(&workers).await;
    let _ = bounded(task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kx03_stop_during_one_for_all_restart() {
    let workers = Workers::default();
    let supervisor = bounded(
        Supervisor::builder()
            .strategy(Strategy::OneForAll)
            .child(spec("a", false, &workers))
            .child(spec("b", true, &workers))
            .start(),
    )
    .await
    .expect("start supervisor");
    workers.lock().unwrap()[0].cast(()).expect("crash a");
    tokio::time::sleep(Duration::from_millis(100)).await;
    bounded(supervisor.stop()).await;
    assert_all_dead(&workers).await;
}
