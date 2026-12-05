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

type Processes = Arc<Mutex<Vec<Process>>>;

struct StartingWorker {
    processes: Processes,
    sleep_on_first: bool,
}

impl Actor for StartingWorker {
    type Call = ();
    type Reply = ();
    type Cast = ();

    async fn init(&mut self, ctx: &mut Context<Self>) -> Result<(), ExitReason> {
        let count = {
            let mut processes = self.processes.lock().unwrap();
            processes.push(ctx.process());
            processes.len()
        };
        if self.sleep_on_first || count > 1 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }

    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}

    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {
        panic!("worker crash");
    }
}

fn starting_spec(processes: &Processes, sleep_on_first: bool) -> ChildSpec {
    let processes = processes.clone();
    ChildSpec::new("a", move || {
        let processes = processes.clone();
        async move {
            oxbeam_core::start(StartingWorker {
                processes,
                sleep_on_first,
            })
            .await
            .map(|actor| actor.process())
        }
    })
}

async fn wait_for_starts(processes: &Processes, count: usize) {
    bounded(async {
        while processes.lock().unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

async fn assert_processes_dead(processes: &Processes) {
    let processes = processes.lock().unwrap().clone();
    let waited = tokio::time::timeout(LIMIT, async {
        for process in &processes {
            process.wait().await;
        }
    })
    .await;
    let alive: Vec<_> = processes
        .iter()
        .filter(|process| process.is_alive())
        .collect();
    for process in &alive {
        process.kill();
    }
    assert!(
        waited.is_ok(),
        "a starting child did not exit within 3 seconds"
    );
    assert!(alive.is_empty(), "a starting child remains alive");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kx04_stop_during_dynamic_child_start() {
    let processes = Processes::default();
    let supervisor = bounded(DynamicSupervisor::builder().start())
        .await
        .expect("start supervisor");
    let child = supervisor.clone();
    let spec = starting_spec(&processes, true);
    let task = tokio::spawn(async move { bounded(child.start_child(spec)).await });
    wait_for_starts(&processes, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    bounded(supervisor.stop()).await;
    assert_processes_dead(&processes).await;
    let _ = bounded(task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kx05_stop_during_static_child_restart() {
    let processes = Processes::default();
    let supervisor = bounded(
        Supervisor::builder()
            .child(starting_spec(&processes, false))
            .start(),
    )
    .await
    .expect("start supervisor");
    processes.lock().unwrap()[0].kill();
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_for_starts(&processes, 2).await;
    bounded(supervisor.stop()).await;
    assert_processes_dead(&processes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kx06_stop_during_nested_supervisor_restart() {
    let processes = Processes::default();
    let inner = Supervisor::builder().child(starting_spec(&processes, false));
    let outer = bounded(
        Supervisor::builder()
            .child(inner.into_child_spec("inner"))
            .start(),
    )
    .await
    .expect("start outer supervisor");
    let children = bounded(outer.which_children())
        .await
        .expect("list children");
    children[0].process.as_ref().unwrap().kill();
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_for_starts(&processes, 2).await;
    bounded(outer.stop()).await;
    assert_processes_dead(&processes).await;
}
