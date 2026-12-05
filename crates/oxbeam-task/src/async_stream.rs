use crate::TaskError;
use futures_util::Stream;
use std::future::Future;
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
pub fn async_stream<I, F, Fut, T>(
    _inputs: I,
    _options: StreamOptions,
    _f: F,
) -> impl Stream<Item = Result<T, TaskError>> + Send + 'static
where
    I: IntoIterator,
    I::IntoIter: Send + 'static,
    I::Item: Send + 'static,
    F: FnMut(I::Item) -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    futures_util::stream::empty()
}
/// Runs blocking work for each input as a stream.
pub fn blocking_stream<I, F, T>(
    _inputs: I,
    _options: StreamOptions,
    _f: F,
) -> impl Stream<Item = Result<T, TaskError>> + Send + 'static
where
    I: IntoIterator,
    I::IntoIter: Send + 'static,
    I::Item: Send + 'static,
    F: Fn(I::Item) -> T + Send + Sync + 'static,
    T: Send + 'static,
{
    futures_util::stream::empty()
}
