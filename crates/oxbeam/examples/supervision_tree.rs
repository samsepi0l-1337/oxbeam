//! Restart a crashed worker. Run: cargo run --example supervision_tree -p oxbeam

use oxbeam::{
    Actor, Context, start,
    supervisor::{ChildSpec, Strategy, Supervisor},
};

struct Worker;
impl Actor for Worker {
    type Call = ();
    type Reply = ();
    type Cast = ();
    async fn handle_call(&mut self, (): (), _: &mut Context<Self>) {}
    async fn handle_cast(&mut self, (): (), _: &mut Context<Self>) {
        panic!("intentional worker crash");
    }
}

#[tokio::main]
async fn main() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let supervisor = Supervisor::builder()
        .strategy(Strategy::OneForOne)
        .child(ChildSpec::new("first", move || {
            let tx = tx.clone();
            async move {
                let worker = start(Worker).await?;
                tx.send(worker.clone()).expect("receiver alive");
                Ok(worker.process())
            }
        }))
        .child(ChildSpec::new("second", || async {
            Ok(start(Worker).await?.process())
        }))
        .start()
        .await
        .expect("start supervisor");
    let worker = rx.recv().await.expect("first worker");
    let old = supervisor.which_children().await.expect("children")[0]
        .process
        .as_ref()
        .expect("running")
        .pid();
    worker.cast(()).expect("crash worker");
    let restarted = rx.recv().await.expect("restarted worker");
    // The supervisor completes its restart before it can answer this call.
    let new = supervisor.which_children().await.expect("children")[0]
        .process
        .as_ref()
        .expect("running")
        .pid();
    assert_eq!(new, restarted.pid());
    println!("Worker restarted: {old} -> {new}");
    supervisor.stop().await;
}
