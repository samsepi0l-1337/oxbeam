//! Tests isolation of panics in stream item closures.

use futures_util::StreamExt;
use oxbeam_task::{StreamOptions, TaskError, async_stream, blocking_stream};
use std::time::Duration;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cx01_ordered_closure_panic_is_isolated() {
    let consumer = tokio::spawn(async {
        async_stream(
            0..4,
            StreamOptions::new().max_concurrency(4).ordered(true),
            |i| {
                assert!(i != 1, "closure panic");
                async move { i }
            },
        )
        .collect::<Vec<_>>()
        .await
    });
    let result = timeout(LIMIT, consumer).await;
    assert!(matches!(&result, Ok(Ok(_))), "consumer failed: {result:?}");
    let values = result.unwrap().unwrap();
    assert_eq!(values.len(), 4);
    assert_eq!(values[0], Ok(0));
    assert!(
        matches!(&values[1], Err(TaskError::Panicked(message)) if message.contains("closure panic"))
    );
    assert_eq!(values[2], Ok(2));
    assert_eq!(values[3], Ok(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cx02_unordered_closure_panic_is_isolated() {
    let consumer = tokio::spawn(async {
        async_stream(
            0..4,
            StreamOptions::new().max_concurrency(4).ordered(false),
            |i| {
                assert!(i != 1, "closure panic");
                async move { i }
            },
        )
        .collect::<Vec<_>>()
        .await
    });
    let result = timeout(LIMIT, consumer).await;
    assert!(matches!(&result, Ok(Ok(_))), "consumer failed: {result:?}");
    let values = result.unwrap().unwrap();
    assert_eq!(values.len(), 4);
    assert_eq!(values.iter().filter(|v| matches!(v, Err(TaskError::Panicked(message)) if message.contains("closure panic"))).count(), 1);
    let mut successes: Vec<_> = values.into_iter().filter_map(Result::ok).collect();
    successes.sort_unstable();
    assert_eq!(successes, vec![0, 2, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cx03_blocking_closure_panic_is_isolated() {
    let consumer = tokio::spawn(async {
        blocking_stream(
            0..4,
            StreamOptions::new().max_concurrency(4).ordered(true),
            |i| {
                assert!(i != 1, "closure panic");
                i
            },
        )
        .collect::<Vec<_>>()
        .await
    });
    let result = timeout(LIMIT, consumer).await;
    assert!(matches!(&result, Ok(Ok(_))), "consumer failed: {result:?}");
    let values = result.unwrap().unwrap();
    assert_eq!(values.len(), 4);
    assert_eq!(values[0], Ok(0));
    assert!(
        matches!(&values[1], Err(TaskError::Panicked(message)) if message.contains("closure panic"))
    );
    assert_eq!(values[2], Ok(2));
    assert_eq!(values[3], Ok(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cx04_many_closure_panics_are_isolated() {
    let consumer = tokio::spawn(async {
        async_stream(0..1000, StreamOptions::new().max_concurrency(4), |i| {
            assert!(i % 10 != 0, "closure panic");
            async move { i }
        })
        .collect::<Vec<_>>()
        .await
    });
    let result = timeout(LIMIT, consumer).await;
    assert!(matches!(&result, Ok(Ok(_))), "consumer failed: {result:?}");
    let values = result.unwrap().unwrap();
    assert_eq!(values.len(), 1000);
    assert_eq!(values.iter().filter(|v| matches!(v, Err(TaskError::Panicked(message)) if message.contains("closure panic"))).count(), 100);
    let successes: Vec<_> = values.into_iter().filter_map(Result::ok).collect();
    assert_eq!(
        successes,
        (0..1000).filter(|i| i % 10 != 0).collect::<Vec<_>>()
    );
}
