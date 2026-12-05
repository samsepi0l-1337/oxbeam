use crate::actor_ref::Envelope;
use crate::process::Signal;
use crate::{Actor, ActorRef, ExitReason};
use crate::{Context, Process};
use tokio::sync::{mpsc, oneshot};

fn launch<A: Actor>(mut actor: A) -> (ActorRef<A>, oneshot::Receiver<Result<(), ExitReason>>) {
    let (signals, mut signal_rx) = mpsc::unbounded_channel();
    let (sender, mut mailbox) = mpsc::unbounded_channel();
    let process = Process::new(signals);
    let handle = ActorRef::new(process.clone(), sender);
    let mut ctx = Context::new(handle.clone());
    let (init_tx, init_rx) = oneshot::channel();
    let inner = tokio::spawn(async move {
        let result = actor
            .init(&mut ctx)
            .await
            .and_then(|()| ctx.reason.take().map_or(Ok(()), Err));
        if let Err(reason) = result {
            let _ = init_tx.send(Err(reason.clone()));
            return reason;
        }
        let _ = init_tx.send(Ok(()));
        let reason = loop {
            tokio::select! { biased;
                Some(signal) = signal_rx.recv() => match signal {
                    Signal::Stop(reason) => break reason,
                    Signal::Exit(pid, reason) => {
                        if ctx.is_trapping_exits() { actor.handle_exit(pid, reason, &mut ctx).await; }
                        else if !reason.is_normal() { break reason; }
                    }
                    Signal::Down(r, pid, reason) => actor.handle_down(r, pid, reason, &mut ctx).await,
                },
                Some(message) = mailbox.recv() => match message {
                    Envelope::Call(msg, reply) => { let value = actor.handle_call(msg, &mut ctx).await; let _ = reply.send(value); }
                    Envelope::Cast(msg) => actor.handle_cast(msg, &mut ctx).await,
                },
            }
            if let Some(reason) = ctx.reason.take() {
                break reason;
            }
        };
        actor.terminate(&reason).await;
        reason
    });
    process.set_abort(inner.abort_handle());
    tokio::spawn(async move {
        let reason = match inner.await {
            Ok(reason) => reason,
            Err(err) if err.is_panic() => {
                let payload = err.into_panic();
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                    .unwrap_or_else(|| "unknown panic".into());
                ExitReason::Panic(message)
            }
            Err(_) => ExitReason::Killed,
        };
        process.finish(reason);
    });
    (handle, init_rx)
}
/// Spawns an actor. Panics outside a tokio runtime.
pub fn spawn<A: Actor>(actor: A) -> ActorRef<A> {
    launch(actor).0
}
/// Starts an actor and returns after initialization succeeds or fails.
pub async fn start<A: Actor>(actor: A) -> Result<ActorRef<A>, ExitReason> {
    let (handle, init) = launch(actor);
    match init.await {
        Ok(Ok(())) => Ok(handle),
        Ok(Err(_)) | Err(_) => Err(handle.wait().await),
    }
}
