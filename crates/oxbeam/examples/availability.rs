//! Retry calls across service crashes. Run: cargo run --example availability -p oxbeam --release

use oxbeam::{
    Actor, ActorRef, Application, Backoff, Context, ExitReason, RetryPolicy, call_named,
    registry::{Keys, Registry},
    start,
    supervisor::{ChildSpec, Strategy, Supervisor},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

type ServiceRegistry = Registry<&'static str, ActorRef<Service>>;
const NAME: &str = "service";

struct Service {
    random: Arc<AtomicU64>,
    crash_percent: u64,
}
impl Actor for Service {
    type Call = ();
    type Reply = ();
    type Cast = ();
    async fn handle_call(&mut self, (): (), _: &mut Context<Self>) {
        let mut x = self.random.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random.store(x, Ordering::Relaxed);
        assert!(x % 100 >= self.crash_percent, "intentional service crash");
    }
    async fn handle_cast(&mut self, (): (), _: &mut Context<Self>) {}
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let requests: u64 = args
        .next()
        .map_or(100_000, |v| v.parse().expect("request count"));
    let crash_percent: u64 = args.next().map_or(1, |v| v.parse().expect("crash percent"));
    assert!(requests > 0, "request count must be positive");
    assert!(crash_percent <= 100, "crash percent must be at most 100");
    let registry = ServiceRegistry::new(Keys::Unique);
    let random = Arc::new(AtomicU64::new(0x1234_5678_9abc_def0));
    let starts = Arc::new(AtomicU64::new(0));
    let app = Application::start(
        {
            let registry = registry.clone();
            let random = Arc::clone(&random);
            let starts = Arc::clone(&starts);
            move || {
                let registry = registry.clone();
                let random = Arc::clone(&random);
                let starts = Arc::clone(&starts);
                Supervisor::builder()
                    .strategy(Strategy::OneForOne)
                    .intensity(100_000, Duration::from_secs(5))
                    .child(ChildSpec::new(NAME, move || {
                        let registry = registry.clone();
                        let random = Arc::clone(&random);
                        let starts = Arc::clone(&starts);
                        async move {
                            let actor = start(Service {
                                random,
                                crash_percent,
                            })
                            .await?;
                            registry
                                .register(NAME, &actor.process(), actor.clone())
                                .map_err(|e| ExitReason::Error(e.to_string()))?;
                            starts.fetch_add(1, Ordering::Relaxed);
                            Ok(actor.process())
                        }
                    }))
            }
        },
        Backoff::default(),
    )
    .await
    .expect("start application");
    let started = Instant::now();
    let mut clients = Vec::new();
    for client in 0..64_u64 {
        let registry = registry.clone();
        clients.push(tokio::spawn(async move {
            let policy = RetryPolicy::new().deadline(Duration::from_secs(30));
            let mut succeeded = 0;
            for _ in (client..requests).step_by(64) {
                if call_named(&registry, &NAME, (), policy).await.is_ok() {
                    succeeded += 1;
                }
            }
            succeeded
        }));
    }
    let mut succeeded = 0;
    for client in clients {
        succeeded += client.await.expect("client task");
    }
    let failed = requests - succeeded;
    println!(
        "Requests: {requests}\nSucceeded: {succeeded}\nFailed: {failed}\nService restarts: {}\nElapsed: {:?}\nAvailability: {:.9}%",
        starts.load(Ordering::Relaxed).saturating_sub(1),
        started.elapsed(),
        succeeded as f64 / requests as f64 * 100.0
    );
    app.stop().await;
    if failed > 0 {
        std::process::exit(1);
    }
}
