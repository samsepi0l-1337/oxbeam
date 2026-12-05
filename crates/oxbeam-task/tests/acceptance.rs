//! Acceptance tests for task execution, streams, and supervision.

use futures_util::StreamExt;
use oxbeam_task::{
    StreamOptions, Task, TaskError, TaskSupervisor, TaskSupervisorError, async_stream,
    blocking_stream,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(5);

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac01_spawn_returns_value_and_panic_text() {
    let result = timeout(LIMIT, Task::spawn(async { 42 })).await;
    assert_eq!(result, Ok(Ok(42)));
    let result = timeout(LIMIT, Task::spawn(async { panic!("task panic text") })).await;
    assert!(
        matches!(result, Ok(Err(TaskError::Panicked(message))) if message.contains("task panic text"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac02_join_timeout_aborts_and_yield_timeout_keeps_running() {
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = DropFlag(dropped.clone());
    let task = Task::spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await
    });
    let result = timeout(LIMIT, task.join_timeout(Duration::from_millis(50))).await;
    assert_eq!(result, Ok(Err(TaskError::Timeout)));
    timeout(LIMIT, async {
        while !dropped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("task was not aborted");
    let mut task = Task::spawn(async {
        sleep(Duration::from_millis(150)).await;
        7
    });
    assert_eq!(
        timeout(LIMIT, task.yield_timeout(Duration::from_millis(10))).await,
        Ok(None)
    );
    assert_eq!(timeout(LIMIT, task).await, Ok(Ok(7)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac03_drop_aborts_future() {
    let dropped = Arc::new(AtomicBool::new(false));
    let (started, ready) = tokio::sync::oneshot::channel();
    let guard = DropFlag(dropped.clone());
    let task = Task::spawn(async move {
        let _guard = guard;
        let _ = started.send(());
        std::future::pending::<()>().await
    });
    assert_eq!(timeout(LIMIT, ready).await, Ok(Ok(())));
    drop(task);
    assert!(
        timeout(LIMIT, async {
            while !dropped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac04_stream_order_and_unordered_results() {
    for ordered in [true, false] {
        let stream = async_stream(
            0..8,
            StreamOptions::new().max_concurrency(8).ordered(ordered),
            |i| async move {
                sleep(Duration::from_millis((8 - i) * 10)).await;
                i
            },
        );
        let result = timeout(LIMIT, stream.collect::<Vec<_>>()).await;
        assert!(result.is_ok());
        let mut values = result.unwrap();
        if !ordered {
            values.sort_by_key(|value| value.as_ref().ok().copied());
        }
        assert_eq!(values, (0..8).map(Ok).collect::<Vec<_>>());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac05_stream_limits_peak_concurrency() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let stream = async_stream(0..12, StreamOptions::new().max_concurrency(3), {
        let active = active.clone();
        let peak = peak.clone();
        move |i| {
            let active = active.clone();
            let peak = peak.clone();
            async move {
                let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(count, Ordering::SeqCst);
                sleep(Duration::from_millis(30)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                i
            }
        }
    });
    let values = timeout(LIMIT, stream.collect::<Vec<_>>()).await;
    assert_eq!(values, Ok((0..12).map(Ok).collect()));
    assert!((1..=3).contains(&peak.load(Ordering::SeqCst)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac06_stream_isolates_panic_and_timeout() {
    let stream = async_stream(
        0..4,
        StreamOptions::new()
            .max_concurrency(4)
            .timeout(Some(Duration::from_millis(100))),
        |i| async move {
            if i == 1 {
                panic!("item panic");
            }
            if i == 2 {
                sleep(Duration::from_secs(2)).await;
            }
            i
        },
    );
    let result = timeout(LIMIT, stream.collect::<Vec<_>>()).await;
    assert!(result.is_ok());
    let values = result.unwrap();
    assert_eq!(values.len(), 4);
    assert_eq!(values[0], Ok(0));
    assert!(
        matches!(&values[1], Err(TaskError::Panicked(message)) if message.contains("item panic"))
    );
    assert_eq!(values[2], Err(TaskError::Timeout));
    assert_eq!(values[3], Ok(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac07_stream_runs_eight_items_in_parallel() {
    let start = Instant::now();
    let stream = async_stream(
        0..8,
        StreamOptions::new().max_concurrency(8),
        |i| async move {
            sleep(Duration::from_millis(100)).await;
            i
        },
    );
    let values = timeout(LIMIT, stream.collect::<Vec<_>>()).await;
    assert_eq!(values, Ok((0..8).map(Ok).collect()));
    assert!(start.elapsed() < Duration::from_millis(500));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac08_blocking_stream_uses_blocking_threads_and_keeps_order() {
    let stream = blocking_stream(0..8, StreamOptions::new().max_concurrency(4), |i| {
        std::thread::sleep(Duration::from_millis(300));
        i
    });
    let collecting = tokio::spawn(async move { stream.collect::<Vec<_>>().await });
    let started = Instant::now();
    sleep(Duration::from_millis(50)).await;
    assert!(started.elapsed() < Duration::from_millis(250));
    let values = timeout(LIMIT, collecting).await;
    assert!(matches!(values, Ok(Ok(values)) if values == (0..8).map(Ok).collect::<Vec<_>>()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac09_supervisor_panic_limit_children_and_shutdown() {
    let supervisor = TaskSupervisor::with_max_children(1);
    let panic_task = supervisor.async_nolink(async { panic!("supervised panic") });
    assert!(panic_task.is_ok());
    let result = timeout(LIMIT, panic_task.unwrap()).await;
    assert!(
        matches!(result, Ok(Err(TaskError::Panicked(message))) if message.contains("supervised panic"))
    );
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = DropFlag(dropped.clone());
    let (started, ready) = tokio::sync::oneshot::channel();
    let child = supervisor.async_nolink(async move {
        let _guard = guard;
        let _ = started.send(());
        std::future::pending::<()>().await
    });
    assert!(child.is_ok());
    assert_eq!(timeout(LIMIT, ready).await, Ok(Ok(())));
    assert_eq!(supervisor.children(), 1);
    assert!(matches!(
        supervisor.start_child(async {}),
        Err(TaskSupervisorError::MaxChildren)
    ));
    assert!(
        timeout(LIMIT, supervisor.shutdown(Duration::from_millis(50)))
            .await
            .is_ok()
    );
    assert!(
        timeout(LIMIT, async {
            while !dropped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok()
    );
    assert_eq!(supervisor.children(), 0);
    assert!(matches!(
        supervisor.start_child(async {}),
        Err(TaskSupervisorError::ShuttingDown)
    ));
}
