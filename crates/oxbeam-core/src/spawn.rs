use crate::actor_ref::Envelope;
use crate::process::Signal;
use crate::{Actor, ActorRef, ExitReason};
use crate::{Context, Process};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{mpsc, oneshot};

async fn run_handler<F: Future>(
    future: F,
    signals: &mut mpsc::UnboundedReceiver<Signal>,
    pending: &mut VecDeque<Signal>,
    process: &Process,
    trapping: &AtomicBool,
) -> Result<F::Output, ExitReason> {
    tokio::pin!(future);
    loop {
        tokio::select! { biased;
            Some(signal) = signals.recv() => match signal {
                Signal::Stop(reason) => return Err(reason),
                Signal::Exit(pid, reason) if !trapping.load(Ordering::Relaxed)
                    && !reason.is_normal() && process.has_link(pid) => {
                    if process.take_link(pid) { return Err(reason); }
                }
                signal => pending.push_back(signal),
            },
            value = &mut future => return Ok(value),
        }
    }
}

fn launch<A: Actor>(mut actor: A) -> (ActorRef<A>, oneshot::Receiver<Result<(), ExitReason>>) {
    let (signals, mut signal_rx) = mpsc::unbounded_channel();
    let (sender, mut mailbox) = mpsc::unbounded_channel();
    let process = Process::new(signals);
    let handle = ActorRef::new(process.clone(), sender);
    let mut ctx = Context::new(handle.clone());
    let handler_process = process.clone();
    let trapping = Arc::clone(&ctx.trapping);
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
        let mut pending = VecDeque::new();
        let reason = loop {
            let event = if let Some(signal) = pending.pop_front() {
                Ok(signal)
            } else {
                tokio::select! { biased;
                    Some(signal) = signal_rx.recv() => Ok(signal),
                    Some(message) = mailbox.recv() => Err(message),
                }
            };
            let result = match event {
                Ok(signal) => match signal {
                    Signal::Stop(reason) => Err(reason),
                    Signal::Exit(pid, reason) => {
                        if !handler_process.take_link(pid) {
                            Ok(())
                        } else if ctx.is_trapping_exits() {
                            run_handler(
                                actor.handle_exit(pid, reason, &mut ctx),
                                &mut signal_rx,
                                &mut pending,
                                &handler_process,
                                &trapping,
                            )
                            .await
                        } else if !reason.is_normal() {
                            Err(reason)
                        } else {
                            Ok(())
                        }
                    }
                    Signal::Down(r, pid, reason) => {
                        if handler_process.take_monitor(r) {
                            run_handler(
                                actor.handle_down(r, pid, reason, &mut ctx),
                                &mut signal_rx,
                                &mut pending,
                                &handler_process,
                                &trapping,
                            )
                            .await
                        } else {
                            Ok(())
                        }
                    }
                },
                Err(message) => match message {
                    Envelope::Call(msg, reply) => run_handler(
                        actor.handle_call(msg, &mut ctx),
                        &mut signal_rx,
                        &mut pending,
                        &handler_process,
                        &trapping,
                    )
                    .await
                    .map(|value| {
                        let _ = reply.send(value);
                    }),
                    Envelope::Cast(msg) => {
                        run_handler(
                            actor.handle_cast(msg, &mut ctx),
                            &mut signal_rx,
                            &mut pending,
                            &handler_process,
                            &trapping,
                        )
                        .await
                    }
                },
            };
            if let Err(reason) = result {
                break reason;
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
///
/// Dropping all actor references does not stop the process. Stop it with
/// [`Process::stop`], [`Process::kill`], or a supervisor.
pub fn spawn<A: Actor>(actor: A) -> ActorRef<A> {
    launch(actor).0
}

struct StartGuard(Option<Process>);

impl Drop for StartGuard {
    fn drop(&mut self) {
        if let Some(process) = &self.0 {
            process.kill();
        }
    }
}

/// Starts an actor and returns after initialization succeeds or fails.
///
/// This function is cancel-safe: dropping its future before it resolves kills
/// the process.
///
/// Dropping all actor references does not stop the process. Stop it with
/// [`Process::stop`], [`Process::kill`], or a supervisor.
pub async fn start<A: Actor>(actor: A) -> Result<ActorRef<A>, ExitReason> {
    let (handle, init) = launch(actor);
    let mut guard = StartGuard(Some(handle.process()));
    let result = match init.await {
        Ok(Ok(())) => Ok(handle),
        Ok(Err(_)) | Err(_) => Err(handle.wait().await),
    };
    guard.0 = None;
    result
}
