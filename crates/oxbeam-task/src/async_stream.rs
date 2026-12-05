use crate::{Task, TaskError};
use futures_util::{Stream, StreamExt, stream};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Options for concurrent task streams.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamOptions {
    /// Maximum number of concurrent tasks.
    pub max_concurrency: usize,
    /// Whether results preserve input order.
    pub ordered: bool,
    /// Optional timeout for each task.
    pub timeout: Option<Duration>,
}
impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            max_concurrency: std::thread::available_parallelism().map_or(1, usize::from),
            ordered: true,
            timeout: Some(Duration::from_secs(5)),
        }
    }
}
impl StreamOptions {
    /// Creates the default stream options.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets maximum concurrency. Panics if it is zero.
    #[must_use]
    pub fn max_concurrency(mut self, n: usize) -> Self {
        assert!(n > 0, "max_concurrency must be nonzero");
        self.max_concurrency = n;
        self
    }
    /// Sets whether results preserve input order.
    #[must_use]
    pub fn ordered(mut self, ordered: bool) -> Self {
        self.ordered = ordered;
        self
    }
    /// Sets the timeout for each task.
    #[must_use]
    pub fn timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }
}
/// Runs asynchronous work for each input as a stream.
/// Panics in the closure or its future are isolated to the corresponding item.
pub fn async_stream<I, F, Fut, T>(
    inputs: I,
    options: StreamOptions,
    f: F,
) -> impl Stream<Item = Result<T, TaskError>> + Send + 'static
where
    I: IntoIterator,
    I::IntoIter: Send + 'static,
    I::Item: Send + 'static,
    F: Fn(I::Item) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let f = Arc::new(f);
    let work = stream::iter(inputs).map(move |item| {
        let f = Arc::clone(&f);
        async move {
            let task = Task::spawn(async move { f(item).await });
            match options.timeout {
                Some(timeout) => task.join_timeout(timeout).await,
                None => task.await,
            }
        }
    });
    let limit = options.max_concurrency;
    assert!(limit > 0, "max_concurrency must be nonzero");
    if options.ordered {
        work.buffered(limit).left_stream()
    } else {
        work.buffer_unordered(limit).right_stream()
    }
}
/// Runs blocking work for each input as a stream.
pub fn blocking_stream<I, F, T>(
    inputs: I,
    options: StreamOptions,
    f: F,
) -> impl Stream<Item = Result<T, TaskError>> + Send + 'static
where
    I: IntoIterator,
    I::IntoIter: Send + 'static,
    I::Item: Send + 'static,
    F: Fn(I::Item) -> T + Send + Sync + 'static,
    T: Send + 'static,
{
    let limit = options.max_concurrency;
    assert!(limit > 0, "max_concurrency must be nonzero");
    let semaphore = Arc::new(tokio::sync::Semaphore::new(limit));
    let f = Arc::new(f);
    let work = stream::iter(inputs).map(move |item| {
        let f = Arc::clone(&f);
        let semaphore = Arc::clone(&semaphore);
        async move {
            let work = async move {
                let permit = semaphore
                    .acquire_owned()
                    .await
                    .expect("stream semaphore is never closed");
                Task::spawn_blocking(move || {
                    let _permit = permit;
                    f(item)
                })
                .await
            };
            match options.timeout {
                Some(timeout) => tokio::time::timeout(timeout, work)
                    .await
                    .unwrap_or(Err(TaskError::Timeout)),
                None => work.await,
            }
        }
    });
    if options.ordered {
        work.buffered(limit).left_stream()
    } else {
        work.buffer_unordered(limit).right_stream()
    }
}
