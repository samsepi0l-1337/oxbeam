use oxbeam_core::{Actor, ActorRef, CallError};
use oxbeam_registry::Registry;
use std::{hash::Hash, time::Duration};

/// Deadline and delays for calls to a registered actor.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total time allowed for the call.
    pub deadline: Duration,
    /// Maximum time allowed for each attempt.
    pub attempt_timeout: Duration,
    /// Initial delay between attempts.
    pub initial_backoff: Duration,
    /// Maximum delay between attempts.
    pub max_backoff: Duration,
}
impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            deadline: Duration::from_secs(30),
            attempt_timeout: Duration::from_secs(1),
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(100),
        }
    }
}
impl RetryPolicy {
    /// Creates the default retry policy.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets the total deadline.
    #[must_use]
    pub fn deadline(mut self, d: Duration) -> Self {
        self.deadline = d;
        self
    }
    /// Sets the timeout for each attempt.
    #[must_use]
    pub fn attempt_timeout(mut self, d: Duration) -> Self {
        self.attempt_timeout = d;
        self
    }
    /// Sets the initial retry delay.
    #[must_use]
    pub fn initial_backoff(mut self, d: Duration) -> Self {
        self.initial_backoff = d;
        self
    }
    /// Sets the maximum retry delay.
    #[must_use]
    pub fn max_backoff(mut self, d: Duration) -> Self {
        self.max_backoff = d;
        self
    }
}
/// Failure to complete a named call.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CallNamedError {
    /// The deadline expired before a call succeeded.
    #[error("named call deadline exceeded after {attempts} attempts (last error: {last:?})")]
    DeadlineExceeded {
        /// Number of call attempts made.
        attempts: u32,
        /// Most recent call error, if a call was attempted.
        last: Option<CallError>,
    },
}
/// Calls an actor by name, resolving the name again on each retry.
///
/// Retries can run a handler more than once after a timeout or an exit;
/// side effects before a crash are not rolled back. A failed call may never
/// reach a handler. The message is cloned for each attempt, and a zero
/// deadline makes no attempt.
pub async fn call_named<K, A>(
    registry: &Registry<K, ActorRef<A>>,
    key: &K,
    msg: A::Call,
    policy: RetryPolicy,
) -> Result<A::Reply, CallNamedError>
where
    A: Actor,
    A::Call: Clone,
    K: Eq + Hash + Clone + Send + Sync + 'static,
{
    let start = tokio::time::Instant::now();
    let mut attempts: u32 = 0;
    let mut last = None;
    let minimum = Duration::from_millis(1);
    let max_backoff = policy.max_backoff.max(minimum);
    let mut delay = policy.initial_backoff.max(minimum).min(max_backoff);
    loop {
        let remaining = policy.deadline.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return Err(CallNamedError::DeadlineExceeded { attempts, last });
        }
        if let Some((_, actor)) = registry.whereis(key) {
            let remaining = policy.deadline.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                continue;
            }
            attempts = attempts.saturating_add(1);
            match tokio::time::timeout(
                remaining,
                actor.call_timeout(msg.clone(), policy.attempt_timeout.min(remaining)),
            )
            .await
            {
                Ok(Ok(reply)) => return Ok(reply),
                Ok(Err(error)) => last = Some(error),
                Err(_) => last = Some(CallError::Timeout),
            }
        }
        let remaining = policy.deadline.saturating_sub(start.elapsed());
        tokio::time::sleep(delay.min(remaining)).await;
        delay = delay.saturating_mul(2).min(max_backoff);
    }
}
