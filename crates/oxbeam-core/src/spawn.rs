use crate::{Actor, ActorRef, ExitReason};
/// Spawns an actor. Panics outside a tokio runtime.
pub fn spawn<A: Actor>(_actor: A) -> ActorRef<A> {
    ActorRef::new()
}
/// Starts an actor and returns after initialization succeeds or fails.
pub async fn start<A: Actor>(_actor: A) -> Result<ActorRef<A>, ExitReason> {
    Err(ExitReason::Error("stub".into()))
}
