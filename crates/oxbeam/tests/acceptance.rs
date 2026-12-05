//! Facade acceptance and crash recovery tests.
use futures_util::StreamExt;
use oxbeam::{
    Actor, ActorRef, Application, Backoff, Context, RetryPolicy, call_named,
    registry::{Keys, Registry},
    supervisor::{ChildSpec, Supervisor, SupervisorBuilder},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

type ServiceRegistry = Registry<&'static str, ActorRef<Service>>;

struct Service {
    calls: Arc<AtomicU64>,
    storm_until: Option<Instant>,
    faulty: bool,
}
impl Actor for Service {
    type Call = u64;
    type Reply = u64;
    type Cast = ();
    async fn handle_call(&mut self, msg: u64, _: &mut Context<Self>) -> u64 {
        let mut x = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        assert!(
            !(self.storm_until.is_some_and(|end| Instant::now() < end) && !x.is_multiple_of(10)
                || self.faulty && x.is_multiple_of(20)),
            "injected crash"
        );
        msg
    }
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
}

fn registry() -> ServiceRegistry {
    Registry::new(Keys::Unique)
}
fn policy() -> RetryPolicy {
    RetryPolicy::new().deadline(Duration::from_secs(20))
}
fn builder(
    registry: ServiceRegistry,
    calls: Arc<AtomicU64>,
    storm_until: Option<Instant>,
    faulty: bool,
    intensity: u32,
) -> SupervisorBuilder {
    Supervisor::builder()
        .intensity(intensity, Duration::from_secs(1))
        .child(ChildSpec::new("svc", move || {
            let registry = registry.clone();
            let calls = calls.clone();
            async move {
                let actor = oxbeam::start(Service {
                    calls,
                    storm_until,
                    faulty,
                })
                .await?;
                let process = actor.process();
                registry
                    .register("svc", &process, actor)
                    .expect("register service");
                Ok(process)
            }
        }))
}
async fn app(
    registry: ServiceRegistry,
    storm_until: Option<Instant>,
    faulty: bool,
    intensity: u32,
) -> oxbeam::ApplicationRef {
    let calls = Arc::new(AtomicU64::new(0));
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        Application::start(
            move || {
                builder(
                    registry.clone(),
                    calls.clone(),
                    storm_until,
                    faulty,
                    intensity,
                )
            },
            Backoff::new().initial(Duration::from_millis(10)),
        ),
    )
    .await
    .expect("application start timed out");
    assert!(result.is_ok(), "application should start: {result:?}");
    result.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac01_root_reexports_and_modules() {
    use oxbeam::registry::RegisterError;
    use oxbeam::supervisor::{
        ChildInfo, DynamicSupervisor, DynamicSupervisorBuilder, DynamicSupervisorRef, Restart,
        Shutdown, StartError, Strategy, SupervisorError, SupervisorRef,
    };
    use oxbeam::task::{StreamOptions, Task, TaskError, TaskSupervisor, TaskSupervisorError};
    use oxbeam::{ApplicationRef, CallError, ExitReason, MonitorRef, Pid, Process, SendError};
    let _: Option<(
        CallError,
        ExitReason,
        MonitorRef,
        Pid,
        Process,
        SendError,
        ApplicationRef,
    )> = None;
    let _: Option<(
        ChildInfo,
        ChildSpec,
        DynamicSupervisor,
        DynamicSupervisorBuilder,
        DynamicSupervisorRef,
    )> = None;
    let _: Option<(Restart, Shutdown, StartError, Strategy)> = None;
    let _: Option<(
        Supervisor,
        SupervisorBuilder,
        SupervisorError,
        SupervisorRef,
    )> = None;
    let _: Option<(Keys, RegisterError, ServiceRegistry, StreamOptions)> = None;
    let _: Option<(Task<()>, TaskError, TaskSupervisor, TaskSupervisorError)> = None;
    let _ = oxbeam::spawn::<Service>;
    let _ = oxbeam::start::<Service>;
    let _ = oxbeam::task::async_stream::<Vec<u8>, _, _, u8>(
        vec![],
        StreamOptions::new(),
        |x| async move { x },
    );
    let _ = oxbeam::task::blocking_stream::<Vec<u8>, _, u8>(vec![], StreamOptions::new(), |x| x);
    let reg = registry();
    let actor = oxbeam::spawn(Service {
        calls: Arc::new(AtomicU64::new(0)),
        storm_until: None,
        faulty: false,
    });
    reg.register("svc", &actor.process(), actor.clone())
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        call_named(&reg, &"svc", 42, policy()),
    )
    .await
    .unwrap();
    assert_eq!(result, Ok(42));
    actor.process().kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac02_call_named_reply_delayed_registration_and_deadline() {
    let reg = registry();
    let actor = oxbeam::spawn(Service {
        calls: Arc::new(AtomicU64::new(0)),
        storm_until: None,
        faulty: false,
    });
    let delayed = reg.clone();
    let handle = actor.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        delayed
            .register("svc", &handle.process(), handle.clone())
            .unwrap();
    });
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        call_named(&reg, &"svc", 42, policy()),
    )
    .await
    .unwrap();
    assert_eq!(result, Ok(42));
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        call_named(
            &reg,
            &"missing",
            0,
            RetryPolicy::new().deadline(Duration::from_secs(1)),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(oxbeam::CallNamedError::DeadlineExceeded { .. })
    ));
    assert!(started.elapsed() >= Duration::from_secs(1));
    actor.process().kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn av01_random_crashes_every_call_succeeds() {
    let reg = registry();
    let application = app(reg.clone(), None, true, 10000).await;
    let initial = reg.whereis(&"svc").unwrap().0.pid();
    let mut clients = tokio::task::JoinSet::new();
    for client in 0..32 {
        let reg = reg.clone();
        clients.spawn(async move {
            for i in 0..300 {
                let value = client * 300 + i;
                assert_eq!(call_named(&reg, &"svc", value, policy()).await, Ok(value));
            }
        });
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(result) = clients.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("clients timed out");
    assert_ne!(reg.whereis(&"svc").unwrap().0.pid(), initial);
    tokio::time::timeout(Duration::from_secs(10), application.stop())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn av02_crash_storm_restarts_application() {
    let reg = registry();
    let application = app(
        reg.clone(),
        Some(Instant::now() + Duration::from_millis(1500)),
        false,
        2,
    )
    .await;
    let mut clients = tokio::task::JoinSet::new();
    for value in 0..32 {
        let reg = reg.clone();
        clients.spawn(async move {
            assert_eq!(call_named(&reg, &"svc", value, policy()).await, Ok(value));
        });
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(result) = clients.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(application.restarts() >= 1);
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(25),
            call_named(&reg, &"svc", 99, policy())
        )
        .await
        .unwrap(),
        Ok(99)
    );
    tokio::time::timeout(Duration::from_secs(10), application.stop())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn av03_stop_ends_root_and_restart_loop() {
    let application = app(registry(), None, false, 2).await;
    let root = application.supervisor().expect("root exists");
    tokio::time::timeout(Duration::from_secs(10), application.stop())
        .await
        .unwrap();
    assert!(!application.is_running());
    assert!(!root.process().is_alive());
    assert!(
        application
            .supervisor()
            .is_none_or(|root| !root.process().is_alive())
    );
    let restarts = application.restarts();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(application.restarts(), restarts);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn av04_full_tree_async_stream_succeeds() {
    let reg = registry();
    let application = app(reg.clone(), None, true, 10000).await;
    let stream = oxbeam::task::async_stream(
        0..1000,
        oxbeam::task::StreamOptions::new()
            .max_concurrency(64)
            .timeout(Some(Duration::from_secs(20))),
        move |value| {
            let reg = reg.clone();
            async move { call_named(&reg, &"svc", value, policy()).await }
        },
    );
    let results: Vec<_> = tokio::time::timeout(Duration::from_secs(60), stream.collect())
        .await
        .unwrap();
    assert_eq!(results.len(), 1000);
    for (value, result) in results.into_iter().enumerate() {
        assert!(matches!(result, Ok(Ok(reply)) if reply == value as u64));
    }
    tokio::time::timeout(Duration::from_secs(10), application.stop())
        .await
        .unwrap();
}
