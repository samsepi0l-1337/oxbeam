//! Acceptance tests for registry behavior.

use std::time::Duration;

use oxbeam_core::{Actor, ActorRef, Context, ExitReason, Process, start};
use oxbeam_registry::{Keys, RegisterError, Registry};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);

struct TestActor;

impl Actor for TestActor {
    type Call = ();
    type Reply = ();
    type Cast = ();

    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}

    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {
        panic!("requested actor panic");
    }
}

async fn actor() -> ActorRef<TestActor> {
    timeout(LIMIT, start(TestActor))
        .await
        .expect("actor start timed out")
        .expect("actor failed to start")
}

async fn wait_for_exit(process: &Process) -> ExitReason {
    timeout(LIMIT, process.wait())
        .await
        .expect("process exit timed out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac01_unique_register_whereis_and_conflict() {
    let registry = Registry::new(Keys::Unique);
    let first = actor().await.process();
    let second = actor().await.process();
    assert_eq!(registry.register("key", &first, 42), Ok(()));
    let (found, value) = registry.whereis(&"key").expect("registered key missing");
    assert_eq!((found, value), (first.clone(), 42));
    assert_eq!(
        registry.register("key", &second, 7),
        Err(RegisterError::AlreadyRegistered(first.pid()))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac02_entries_disappear_after_normal_panic_and_kill() {
    for exit in 0..3 {
        let registry = Registry::new(Keys::Unique);
        let actor = actor().await;
        let process = actor.process();
        assert_eq!(registry.register("one", &process, 1), Ok(()));
        assert_eq!(registry.register("two", &process, 2), Ok(()));
        match exit {
            0 => process.stop(ExitReason::Normal),
            1 => actor.cast(()).expect("panic message failed"),
            _ => process.kill(),
        }
        let reason = wait_for_exit(&process).await;
        match exit {
            0 => assert_eq!(reason, ExitReason::Normal),
            1 => assert!(matches!(reason, ExitReason::Panic(_))),
            _ => assert_eq!(reason, ExitReason::Killed),
        }
        timeout(LIMIT, async {
            while !registry.keys(process.pid()).is_empty()
                || !registry.lookup(&"one").is_empty()
                || !registry.lookup(&"two").is_empty()
                || !registry.is_empty()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("entries were not removed after exit");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac03_unique_key_reusable_after_exit() {
    let registry = Registry::new(Keys::Unique);
    let first = actor().await.process();
    let replacement = actor().await.process();
    assert_eq!(registry.register("key", &first, 1), Ok(()));
    first.stop(ExitReason::Normal);
    wait_for_exit(&first).await;
    assert_eq!(registry.register("key", &replacement, 2), Ok(()));
    assert_eq!(registry.whereis(&"key"), Some((replacement, 2)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac04_duplicate_lookup_and_dispatch_visit_each_entry() {
    let registry = Registry::new(Keys::Duplicate);
    let first = actor().await.process();
    let second = actor().await.process();
    assert_eq!(registry.register("key", &first, 1), Ok(()));
    assert_eq!(registry.register("key", &second, 2), Ok(()));
    let mut expected = vec![(first, 1), (second, 2)];
    expected.sort_by_key(|(process, _)| process.pid());
    let mut found = registry.lookup(&"key");
    found.sort_by_key(|(process, _)| process.pid());
    assert_eq!(found, expected);
    let mut visited = Vec::new();
    registry.dispatch(&"key", |process, value| {
        visited.push((process.clone(), *value));
    });
    visited.sort_by_key(|(process, _)| process.pid());
    assert_eq!(visited, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac05_unregister_only_pid_and_list_keys() {
    let registry = Registry::new(Keys::Duplicate);
    let first = actor().await.process();
    let second = actor().await.process();
    assert_eq!(registry.register("shared", &first, 1), Ok(()));
    assert_eq!(registry.register("other", &first, 2), Ok(()));
    assert_eq!(registry.register("shared", &second, 3), Ok(()));
    let mut keys = registry.keys(first.pid());
    keys.sort();
    assert_eq!(keys, vec!["other", "shared"]);
    registry.unregister(&"shared", first.pid());
    assert_eq!(registry.lookup(&"shared"), vec![(second.clone(), 3)]);
    assert_eq!(registry.keys(first.pid()), vec!["other"]);
    assert_eq!(registry.keys(second.pid()), vec!["shared"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac06_dead_process_registration_returns_no_proc() {
    let registry = Registry::new(Keys::Unique);
    let live = actor().await.process();
    let dead = actor().await.process();
    assert_eq!(registry.register("live", &live, 1), Ok(()));
    dead.stop(ExitReason::Normal);
    wait_for_exit(&dead).await;
    assert_eq!(
        registry.register("dead", &dead, 2),
        Err(RegisterError::NoProc)
    );
    assert!(registry.whereis(&"dead").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ac07_len_and_is_empty_count_live_entries() {
    let registry = Registry::new(Keys::Duplicate);
    let first = actor().await.process();
    let second = actor().await.process();
    assert!(registry.is_empty());
    assert_eq!(registry.len(), 0);
    assert_eq!(registry.register("key", &first, 1), Ok(()));
    assert_eq!(registry.register("key", &second, 2), Ok(()));
    assert_eq!(registry.len(), 2);
    assert!(!registry.is_empty());
    first.stop(ExitReason::Normal);
    wait_for_exit(&first).await;
    timeout(LIMIT, async {
        while registry.len() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("live entry count did not decrease");
    assert!(!registry.is_empty());
    second.stop(ExitReason::Normal);
    wait_for_exit(&second).await;
    timeout(LIMIT, async {
        while !registry.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("registry did not become empty");
    assert_eq!(registry.len(), 0);
}

#[tokio::test]
async fn whereis_clones_only_the_first_live_value() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct Value(usize, Arc<AtomicUsize>);
    impl Clone for Value {
        fn clone(&self) -> Self {
            self.1.fetch_add(1, Ordering::Relaxed);
            Self(self.0, Arc::clone(&self.1))
        }
    }

    let registry = Registry::new(Keys::Duplicate);
    let first = actor().await.process();
    let rest = actor().await.process();
    let clones = Arc::new(AtomicUsize::new(0));
    registry
        .register("key", &first, Value(0, Arc::clone(&clones)))
        .unwrap();
    for i in 1..4096 {
        registry
            .register("key", &rest, Value(i, Arc::clone(&clones)))
            .unwrap();
    }
    let (owner, value) = registry.whereis(&"key").unwrap();
    assert_eq!((owner, value.0), (first.clone(), 0));
    assert_eq!(clones.swap(0, Ordering::Relaxed), 1);
    assert!(registry.whereis(&"absent").is_none());
    assert_eq!(clones.load(Ordering::Relaxed), 0);

    first.stop(ExitReason::Normal);
    wait_for_exit(&first).await;
    let (owner, value) = registry.whereis(&"key").unwrap();
    assert_eq!((owner, value.0), (rest.clone(), 1));
    assert_eq!(clones.swap(0, Ordering::Relaxed), 1);

    let mut visited = Vec::new();
    registry.dispatch(&"key", |_, value| visited.push(value.0));
    assert_eq!(visited, (1..4096).collect::<Vec<_>>());
    assert_eq!(clones.swap(0, Ordering::Relaxed), 4095);
    assert!(!registry.is_empty());
    registry.unregister(&"key", rest.pid());
    assert!(registry.is_empty());
    assert!(registry.whereis(&"key").is_none());
}
