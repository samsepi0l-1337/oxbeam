//! Application recovery from factory and root start faults.
use oxbeam::{
    Actor, Application, ApplicationRef, Backoff, Context,
    supervisor::{ChildSpec, Supervisor, SupervisorBuilder},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

struct Service;

impl Actor for Service {
    type Call = ();
    type Reply = ();
    type Cast = ();

    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
}

fn working_root() -> SupervisorBuilder {
    Supervisor::builder().child(ChildSpec::new("service", || async {
        Ok(oxbeam::spawn(Service).process())
    }))
}

async fn assert_restarted(app: &ApplicationRef) {
    let restarted = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if app.restarts() >= 1
                && app
                    .supervisor()
                    .is_some_and(|root| root.process().is_alive())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(restarted.is_ok(), "root did not recover after faults");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx01_factory_panics_during_restart() {
    let calls = Arc::new(AtomicU64::new(0));
    let factory_calls = Arc::clone(&calls);
    let app = tokio::time::timeout(
        Duration::from_secs(5),
        Application::start(
            move || {
                let call = factory_calls.fetch_add(1, Ordering::SeqCst) + 1;
                assert!(call != 2 && call != 3, "injected factory panic");
                working_root()
            },
            Backoff::new(),
        ),
    )
    .await
    .expect("initial start timed out")
    .expect("initial start failed");
    app.supervisor().expect("initial root").process().kill();
    assert_restarted(&app).await;
    assert!(calls.load(Ordering::SeqCst) >= 4);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), app.stop())
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx03_stop_interrupts_pending_root_start() {
    let starts = Arc::new(AtomicU64::new(0));
    let root_starts = Arc::clone(&starts);
    let app = tokio::time::timeout(
        Duration::from_secs(5),
        Application::start(
            move || {
                let start = root_starts.fetch_add(1, Ordering::SeqCst) + 1;
                Supervisor::builder().child(ChildSpec::new("service", move || async move {
                    if start > 1 {
                        std::future::pending::<()>().await;
                    }
                    Ok(oxbeam::spawn(Service).process())
                }))
            },
            Backoff::new(),
        ),
    )
    .await
    .expect("initial start timed out")
    .expect("initial start failed");
    app.supervisor().expect("initial root").process().kill();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(starts.load(Ordering::SeqCst) >= 2, "restart did not begin");
    let stopped = tokio::time::timeout(Duration::from_secs(5), app.stop()).await;
    assert!(stopped.is_ok(), "stop timed out during root start");
    assert!(!app.is_running());
}

// Switch this test to `.start_timeout(Duration::from_millis(500))` in the logic step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx04_recovers_after_a_root_start_hangs() {
    let calls = Arc::new(AtomicU64::new(0));
    let factory_calls = Arc::clone(&calls);
    let app = Application::start(
        move || {
            let call = factory_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == 2 {
                Supervisor::builder().child(ChildSpec::new("service", || async {
                    std::future::pending::<()>().await;
                    Ok(oxbeam::spawn(Service).process())
                }))
            } else {
                working_root()
            }
        },
        Backoff::new(),
    )
    .await
    .expect("initial start failed");
    app.supervisor().expect("initial root").process().kill();
    let recovered = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if app.restarts() >= 1
                && app
                    .supervisor()
                    .is_some_and(|root| root.process().is_alive())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(recovered.is_ok(), "root did not recover after a hung start");
    assert!(calls.load(Ordering::SeqCst) >= 3);
    app.stop().await;
}
