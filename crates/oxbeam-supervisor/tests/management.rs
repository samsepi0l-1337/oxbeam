//! Regression tests for supervisor management calls.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use oxbeam_core::{Actor, ActorRef, Context, ExitReason};
use oxbeam_supervisor::{ChildSpec, DynamicSupervisor, Shutdown, Supervisor};

type Workers = Arc<Mutex<Vec<ActorRef<Worker>>>>;
const LIMIT: Duration = Duration::from_secs(9);

struct Worker {
    terminate_delay: Duration,
}

impl Actor for Worker {
    type Call = ();
    type Reply = ();
    type Cast = ();

    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
    async fn terminate(&mut self, _: &ExitReason) {
        tokio::time::sleep(self.terminate_delay).await;
    }
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("operation timed out")
}

fn spec(
    id: &'static str,
    workers: &Workers,
    start_delay: Duration,
    terminate_delay: Duration,
) -> ChildSpec {
    let workers = workers.clone();
    ChildSpec::new(id, move || {
        let workers = workers.clone();
        async move {
            bounded(tokio::time::sleep(start_delay)).await;
            let actor = bounded(oxbeam_core::start(Worker { terminate_delay })).await?;
            workers.lock().unwrap().push(actor.clone());
            Ok(actor.process())
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mx01_duplicate_static_ids_are_rejected_without_live_children() {
    let workers = Workers::default();
    let result = bounded(
        Supervisor::builder()
            .child(spec("a", &workers, Duration::ZERO, Duration::ZERO))
            .child(spec("a", &workers, Duration::ZERO, Duration::ZERO))
            .start(),
    )
    .await;
    let error = match result {
        Ok(supervisor) => {
            bounded(supervisor.stop()).await;
            None
        }
        Err(error) => Some(format!("{error:?}")),
    };
    assert!(
        matches!(&error, Some(text) if text.contains("Duplicate") && text.contains('a')),
        "expected duplicate id error, got {error:?}"
    );
    assert!(
        workers
            .lock()
            .unwrap()
            .iter()
            .all(|worker| !worker.is_alive())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mx02_static_termination_allows_child_shutdown_timeout() {
    let workers = Workers::default();
    let child = spec("a", &workers, Duration::ZERO, Duration::from_secs(6))
        .shutdown(Shutdown::Timeout(Duration::from_secs(8)));
    let supervisor = bounded(Supervisor::builder().child(child).start())
        .await
        .unwrap();
    let start = Instant::now();
    let result = bounded(supervisor.terminate_child("a")).await;
    let elapsed = start.elapsed();
    bounded(supervisor.stop()).await;
    assert_eq!(result, Ok(()));
    assert!(
        elapsed < Duration::from_millis(7500),
        "termination took {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mx03_dynamic_termination_allows_child_shutdown_timeout() {
    let workers = Workers::default();
    let child = spec("a", &workers, Duration::ZERO, Duration::from_secs(6))
        .shutdown(Shutdown::Timeout(Duration::from_secs(8)));
    let supervisor = bounded(DynamicSupervisor::builder().start()).await.unwrap();
    let process = bounded(supervisor.start_child(child)).await.unwrap();
    let result = bounded(supervisor.terminate_child(process.pid())).await;
    bounded(supervisor.stop()).await;
    assert_eq!(result, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mx04_restart_allows_slow_start() {
    let workers = Workers::default();
    let child = spec("a", &workers, Duration::from_secs(6), Duration::ZERO);
    let supervisor = bounded(Supervisor::builder().child(child).start())
        .await
        .unwrap();
    bounded(supervisor.terminate_child("a")).await.unwrap();
    let result = bounded(supervisor.restart_child("a")).await;
    bounded(supervisor.stop()).await;
    assert!(result.is_ok(), "restart failed: {:?}", result.err());
}
