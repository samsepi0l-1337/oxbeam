//! Regression tests for cancellation of actor startup.
use oxbeam_core::{Actor, Context, ExitReason, Process, spawn, start};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);
type Slot = Arc<Mutex<Option<Process>>>;

struct Probe {
    slot: Slot,
    child: Option<Slot>,
    slow: bool,
}

impl Actor for Probe {
    type Call = ();
    type Reply = ();
    type Cast = ();

    async fn init(&mut self, ctx: &mut Context<Self>) -> Result<(), ExitReason> {
        *self.slot.lock().unwrap() = Some(ctx.process());
        if let Some(slot) = &self.child {
            let child = ctx.spawn_link(Probe {
                slot: Arc::default(),
                child: None,
                slow: false,
            });
            *slot.lock().unwrap() = Some(child.process());
        }
        if self.slow {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        Ok(())
    }

    async fn handle_call(&mut self, _: (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, _: (), _: &mut Context<Self>) {}
}

fn probe(slot: Slot, child: Option<Slot>, slow: bool) -> Probe {
    Probe { slot, child, slow }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sg01_cancelled_start_kills_initializing_process() {
    let slot = Slot::default();
    let result = timeout(
        Duration::from_millis(200),
        start(probe(slot.clone(), None, true)),
    )
    .await;
    assert!(result.is_err(), "start unexpectedly completed");
    let process = slot.lock().unwrap().clone().expect("init did not run");
    let exit = timeout(LIMIT, process.wait()).await;
    if exit.is_err() {
        process.kill();
    }
    assert_eq!(exit, Ok(ExitReason::Killed));
    assert!(!process.is_alive());
    assert_eq!(process.exit_reason(), Some(ExitReason::Killed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sg02_cancelled_start_kills_linked_child() {
    let parent = Slot::default();
    let child = Slot::default();
    let result = timeout(
        Duration::from_millis(200),
        start(probe(parent.clone(), Some(child.clone()), true)),
    )
    .await;
    assert!(result.is_err(), "start unexpectedly completed");
    let parent = parent.lock().unwrap().clone().expect("init did not run");
    let child = child.lock().unwrap().clone().expect("child not spawned");
    let exit = timeout(LIMIT, child.wait()).await;
    if exit.is_err() {
        parent.kill();
        child.kill();
    }
    assert_eq!(exit, Ok(ExitReason::Killed));
    assert!(!child.is_alive());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sg03_completed_start_and_spawn_remain_alive() {
    let result = timeout(LIMIT, start(probe(Slot::default(), None, false))).await;
    assert!(matches!(result, Ok(Ok(_))), "start failed or timed out");
    let started = result.unwrap().unwrap();
    assert!(started.is_alive());
    assert!(matches!(timeout(LIMIT, started.call(())).await, Ok(Ok(()))));

    let spawned = spawn(probe(Slot::default(), None, false));
    assert!(matches!(timeout(LIMIT, spawned.call(())).await, Ok(Ok(()))));
    assert!(spawned.is_alive());
    started.kill();
    spawned.kill();
    assert_eq!(timeout(LIMIT, started.wait()).await, Ok(ExitReason::Killed));
    assert_eq!(timeout(LIMIT, spawned.wait()).await, Ok(ExitReason::Killed));
}
