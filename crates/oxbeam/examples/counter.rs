//! A counter actor. Run: cargo run --example counter -p oxbeam

use oxbeam::{Actor, Context, ExitReason, start};

struct Counter(u64);
struct Get;
struct Add(u64);

impl Actor for Counter {
    type Call = Get;
    type Reply = u64;
    type Cast = Add;

    async fn handle_call(&mut self, _: Get, _: &mut Context<Self>) -> u64 {
        self.0
    }
    async fn handle_cast(&mut self, Add(value): Add, _: &mut Context<Self>) {
        self.0 += value;
    }
}

#[tokio::main]
async fn main() {
    let counter = start(Counter(0)).await.expect("start counter");
    counter.cast(Add(5)).expect("add");
    println!("Counter: {}", counter.call(Get).await.expect("get"));
    counter.stop(ExitReason::Shutdown);
    counter.wait().await;
}
