//! Parallel streams with isolated failures. Run: cargo run --example parallel_map -p oxbeam

use futures_util::StreamExt;
use oxbeam::task::{StreamOptions, async_stream, blocking_stream};

#[tokio::main]
async fn main() {
    let options = StreamOptions::new().max_concurrency(8);
    let results = async_stream(0..32, options, |n| async move {
        assert_ne!(n, 7, "intentional item panic");
        n * n
    });
    futures_util::pin_mut!(results);
    let mut index = 0;
    while let Some(result) = results.next().await {
        println!("async {index}: {result:?}");
        index += 1;
    }
    let results = blocking_stream(0..8_u64, options, |n| {
        (0..100_000_u64).fold(n, |value, i| value.wrapping_add(i))
    });
    futures_util::pin_mut!(results);
    while let Some(result) = results.next().await {
        println!("blocking: {result:?}");
    }
}
