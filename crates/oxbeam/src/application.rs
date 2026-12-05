use oxbeam_supervisor::{StartError, SupervisorBuilder, SupervisorRef};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::watch;

/// Delays used when restarting the root supervisor.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
    /// Initial delay between restart attempts.
    pub initial: Duration,
    /// Maximum delay between restart attempts.
    pub max: Duration,
    /// Stable running time after which the delay resets.
    pub reset_after: Duration,
    /// Maximum time allowed for each restart attempt.
    pub start_timeout: Duration,
}
impl Default for Backoff {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(10),
            max: Duration::from_secs(5),
            reset_after: Duration::from_secs(30),
            start_timeout: Duration::from_secs(30),
        }
    }
}
impl Backoff {
    /// Creates the default backoff.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets the initial delay.
    #[must_use]
    pub fn initial(mut self, d: Duration) -> Self {
        self.initial = d;
        self
    }
    /// Sets the maximum delay.
    #[must_use]
    pub fn max(mut self, d: Duration) -> Self {
        self.max = d;
        self
    }
    /// Sets the stable period after which the delay resets.
    #[must_use]
    pub fn reset_after(mut self, d: Duration) -> Self {
        self.reset_after = d;
        self
    }
    /// Sets the maximum time allowed for each restart attempt.
    #[must_use]
    pub fn start_timeout(mut self, d: Duration) -> Self {
        self.start_timeout = d;
        self
    }
}
/// Root of an application supervision tree.
///
/// Dropping every [`ApplicationRef`] does not stop the loop; call
/// [`ApplicationRef::stop`] to stop it.
pub struct Application;
impl Application {
    /// Starts the root supervisor from `factory`.
    ///
    /// The first start must succeed. Thereafter the root is restarted forever
    /// with `backoff` on exit unless [`ApplicationRef::stop`] was called.
    pub async fn start<F>(factory: F, backoff: Backoff) -> Result<ApplicationRef, StartError>
    where
        F: Fn() -> SupervisorBuilder + Send + Sync + 'static,
    {
        let root = factory().start().await?;
        let (stop, stop_rx) = watch::channel(false);
        let (done, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            current: Mutex::new(Some(root.clone())),
            restarts: AtomicU64::new(0),
            stop,
            done,
        });
        let done_guard = DoneGuard(shared.done.clone());
        tokio::spawn(run(
            factory,
            backoff,
            root,
            Arc::clone(&shared),
            stop_rx,
            done_guard,
        ));
        Ok(ApplicationRef { shared })
    }
}
/// Handle to an application and its root supervisor.
///
/// Dropping every handle does not stop the loop; call [`Self::stop`] to stop it.
#[derive(Clone, Debug)]
pub struct ApplicationRef {
    shared: Arc<Shared>,
}
#[derive(Debug)]
struct Shared {
    current: Mutex<Option<SupervisorRef>>,
    restarts: AtomicU64,
    stop: watch::Sender<bool>,
    done: watch::Sender<bool>,
}

struct DoneGuard(watch::Sender<bool>);

impl Drop for DoneGuard {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

async fn run<F>(
    factory: F,
    backoff: Backoff,
    mut root: SupervisorRef,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
    _done_guard: DoneGuard,
) where
    F: Fn() -> SupervisorBuilder + Send + Sync + 'static,
{
    let factory = Arc::new(factory);
    let mut delay = backoff.initial.min(backoff.max);
    let mut started = tokio::time::Instant::now();
    // This loop exits only after a stop request; failed attempts always retry.
    loop {
        let stopping = tokio::select! {
            biased;
            _ = stop.wait_for(|v| *v) => true,
            _ = root.process().wait() => false,
        };
        if stopping {
            root.stop().await;
            break;
        }
        *shared
            .current
            .lock()
            .expect("application root lock poisoned") = None;
        if *stop.borrow() {
            break;
        }
        shared.restarts.fetch_add(1, Ordering::Relaxed);
        if started.elapsed() >= backoff.reset_after {
            delay = backoff.initial.min(backoff.max);
        }
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => {
                    shared.done.send_replace(true);
                    return;
                }
                _ = tokio::time::sleep(delay) => {}
            }
            delay = delay.saturating_mul(2).min(backoff.max);
            let attempt_factory = Arc::clone(&factory);
            let mut attempt = tokio::spawn(async move { attempt_factory().start().await });
            let result = tokio::select! {
                biased;
                _ = async { let _ = stop.wait_for(|v| *v).await; } => {
                    attempt.abort();
                    if let Ok(Ok(next)) = attempt.await {
                        next.stop().await;
                    }
                    shared.done.send_replace(true);
                    return;
                }
                result = &mut attempt => result,
                _ = tokio::time::sleep(backoff.start_timeout) => {
                    attempt.abort();
                    if let Ok(Ok(next)) = attempt.await {
                        next.stop().await;
                    }
                    continue;
                }
            };
            match result {
                Ok(Ok(next)) => {
                    root = next;
                    started = tokio::time::Instant::now();
                    *shared
                        .current
                        .lock()
                        .expect("application root lock poisoned") = Some(root.clone());
                    break;
                }
                Ok(Err(_)) | Err(_) => continue,
            }
        }
    }
    *shared
        .current
        .lock()
        .expect("application root lock poisoned") = None;
    shared.done.send_replace(true);
}
impl ApplicationRef {
    /// Returns the current root, or `None` while it is restarting.
    pub fn supervisor(&self) -> Option<SupervisorRef> {
        self.shared
            .current
            .lock()
            .expect("application root lock poisoned")
            .clone()
    }
    /// Returns the number of root exits that triggered a restart.
    pub fn restarts(&self) -> u64 {
        self.shared.restarts.load(Ordering::Relaxed)
    }
    /// Returns whether the application is running.
    pub fn is_running(&self) -> bool {
        !*self.shared.stop.borrow()
    }
    /// Stops the root and the restart loop.
    pub async fn stop(&self) {
        let mut done = self.shared.done.subscribe();
        self.shared.stop.send_replace(true);
        let _ = done.wait_for(|v| *v).await;
    }
}
