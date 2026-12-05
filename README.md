# oxbeam

Elixir/OTP-style processes, supervision trees, registries and parallel tasks for Rust, built on tokio.

[![crates.io](https://img.shields.io/crates/v/oxbeam.svg)](https://crates.io/crates/oxbeam)
[![docs.rs](https://docs.rs/oxbeam/badge.svg)](https://docs.rs/oxbeam)
[![license](https://img.shields.io/crates/l/oxbeam.svg)](#license)

## Why

Erlang and Elixir build reliable systems from a few simple ideas:

- **Isolated processes.** Each unit of work owns its state and talks to others only through messages. A failure in one process does not corrupt another.
- **Let it crash.** Code handles the cases it expects. Anything unexpected crashes the process, and a known-good copy replaces it.
- **Supervision trees.** Supervisors start, watch and restart their children. If a supervisor fails too often, the failure moves up to its parent.
- **Names that survive restarts.** Clients find a service by name, not by a handle that goes stale when the process restarts.
- **Cheap parallelism.** Fan-out work runs on every core, and each item fails on its own.

oxbeam maps these ideas onto tokio. A process is a tokio task with its own mailbox. Crash isolation uses tokio's panic capture on `JoinHandle`: a panic in an actor becomes `ExitReason::Panic(message)` for that process only, and links, monitors and supervisors react to it as they would in OTP.

| Elixir/OTP | oxbeam |
| --- | --- |
| `GenServer`, `GenServer.call/cast` | `Actor` trait, `ActorRef::call` / `call_timeout` / `cast` |
| `GenServer.start` | `oxbeam::start` (waits for `init`), `oxbeam::spawn` |
| `spawn_link`, `Process.link`, `Process.monitor` | `Context::spawn_link`, `Context::link`, `Context::monitor` |
| `Process.flag(:trap_exit, true)` | `Context::trap_exits(true)` + `Actor::handle_exit` |
| `Supervisor` | `supervisor::Supervisor`, `ChildSpec`, `Strategy`, `Restart`, `Shutdown` |
| `DynamicSupervisor` | `supervisor::DynamicSupervisor` |
| `Registry` | `registry::Registry` with `Keys::Unique` or `Keys::Duplicate` |
| `GenServer.call` via a `{:via, Registry, ...}` name | `call_named` with a `RetryPolicy` |
| `Task.async` / `Task.await` | `task::Task::spawn`, `.await`, `join_timeout`, `yield_timeout` |
| `Task.async_stream` | `task::async_stream`, `task::blocking_stream` |
| `Task.Supervisor` | `task::TaskSupervisor` |
| `Application` | `Application` (a root that restarts the top supervisor without limit) |

## Install

```sh
cargo add oxbeam
cargo add tokio --features rt-multi-thread,macros,time
# only if you consume async_stream / blocking_stream results:
cargo add futures-util
```

oxbeam uses Rust edition 2024.

**`panic = "unwind"` is required.** This is Cargo's default. Crash isolation depends on unwinding: with `panic = "abort"` in any profile, a panic in one actor ends the whole OS process, and no supervisor gets a chance to restart anything.

## Quick start

A counter actor with a synchronous query and a one-way command:

```rust
use oxbeam::{Actor, Context, ExitReason};

struct Counter {
    count: u64,
}

#[derive(Clone)]
enum Query {
    Get,
}

enum Command {
    Add(u64),
}

impl Actor for Counter {
    type Call = Query;
    type Reply = u64;
    type Cast = Command;

    async fn handle_call(&mut self, msg: Query, _ctx: &mut Context<Self>) -> u64 {
        match msg {
            Query::Get => self.count,
        }
    }

    async fn handle_cast(&mut self, msg: Command, _ctx: &mut Context<Self>) {
        match msg {
            Command::Add(n) => self.count += n,
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `start` returns after `init` has run; its error type is `ExitReason`.
    let counter = oxbeam::start(Counter { count: 0 })
        .await
        .expect("Counter::init cannot fail");

    counter.cast(Command::Add(2))?;            // Err(SendError) if the process is dead
    let n = counter.call(Query::Get).await?;   // default timeout: 5 s
    assert_eq!(n, 2);                          // messages from one sender arrive in order

    counter.stop(ExitReason::Shutdown);
    counter.wait().await;
    Ok(())
}
```

`init`, `handle_exit`, `handle_down` and `terminate` have default bodies. `call` returns `CallError::NoProc` for a dead process, `CallError::Exited(reason)` if the process dies before it replies, and `CallError::Timeout` when the timeout expires. Dropping every `ActorRef` does not stop a process. Stop it with `stop`, `kill` or a supervisor.

## Supervision

A supervisor starts its children in order, links to them and restarts them according to its strategy and each child's restart policy.

```rust
use std::time::Duration;
use oxbeam::supervisor::{ChildSpec, Restart, Shutdown, Strategy, Supervisor};

fn counter_spec(id: &str) -> ChildSpec {
    ChildSpec::new(id, || async {
        let counter = oxbeam::start(Counter { count: 0 }).await?;
        Ok(counter.process())
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sup = Supervisor::builder()
        .strategy(Strategy::OneForOne)
        .intensity(3, Duration::from_secs(5)) // the default
        .child(counter_spec("a"))
        .child(
            counter_spec("b")
                .restart(Restart::Transient)
                .shutdown(Shutdown::Timeout(Duration::from_secs(1))),
        )
        .start()
        .await?;

    for child in sup.which_children().await? {
        println!("{} -> {:?}", child.id, child.process.map(|p| p.pid()));
    }
    sup.stop().await; // children stop in reverse start order
    Ok(())
}
```

**Strategies.** `OneForOne` restarts only the child that exited. `OneForAll` stops the other children (in reverse order) and restarts all of them in order. `RestForOne` restarts the child that exited and every child started after it.

**Restart policies.** `Permanent` (the default) always restarts. `Transient` restarts only after an abnormal exit, meaning any reason other than `Normal` or `Shutdown`. `Temporary` never restarts and is removed from the child list.

**Shutdown.** `Timeout(d)` (default 5 s) sends a graceful stop, waits `d`, then kills. `BrutalKill` kills at once. `Infinity` waits for the child however long it takes, which suits nested supervisors.

**Start closures.** The closure in `ChildSpec::new` returns `Result<Process, ExitReason>`. The supervisor runs it again on every restart, so it can do per-start setup such as registering a name. A panic inside the closure counts as a failed start with `ExitReason::Panic`. If any child fails during `start()`, the children that already started are stopped and `start()` returns `StartError::ChildFailed { id, reason }`. Duplicate ids give `StartError::DuplicateId`.

**Intensity and escalation.** If restarts inside `period` exceed `max_restarts`, the supervisor stops all its children and exits with `ExitReason::Error("max restart intensity reached")`. A failed restart also counts toward the limit. The parent supervisor sees this exit through its link and applies its own policy. This is how a local failure moves up the tree.

**Nested trees.** `SupervisorBuilder::into_child_spec` turns a builder into a child of another supervisor, with `Shutdown::Infinity`:

```rust
let workers = Supervisor::builder()
    .strategy(Strategy::OneForAll)
    .child(counter_spec("w1"))
    .child(counter_spec("w2"));

let root = Supervisor::builder()
    .child(workers.into_child_spec("workers"))
    .child(counter_spec("cache"))
    .start()
    .await?;
```

When `workers` exceeds its intensity, it exits, and `root` restarts it with fresh children.

`SupervisorRef` also offers `terminate_child(id)` and `restart_child(id)`. For children added at run time, use `DynamicSupervisor::builder().max_children(n).start()` and then `start_child(spec)`, `terminate_child(pid)`, `count_children()` and `which_children()`.

## Names that survive restarts

A restarted process has a new `Pid` and a new `ActorRef`, so handles held by clients go stale. Register the process from the start closure, and every restart publishes the new handle under the same name. Registry entries are removed automatically when their process exits, for any reason.

```rust
use std::time::Duration;
use oxbeam::{ActorRef, ExitReason, RetryPolicy, call_named};
use oxbeam::registry::{Keys, Registry};
use oxbeam::supervisor::{ChildSpec, Supervisor};

type Names = Registry<&'static str, ActorRef<Counter>>;

fn named_counter(names: Names) -> ChildSpec {
    ChildSpec::new("counter", move || {
        let names = names.clone();
        async move {
            let counter = oxbeam::start(Counter { count: 0 }).await?;
            let process = counter.process();
            if let Err(e) = names.register("counter", &process, counter) {
                process.kill(); // do not leave an unsupervised process behind
                return Err(ExitReason::Error(e.to_string()));
            }
            Ok(process)
        }
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let names: Names = Registry::new(Keys::Unique);
    let _sup = Supervisor::builder()
        .child(named_counter(names.clone()))
        .start()
        .await?;

    let policy = RetryPolicy::new()
        .deadline(Duration::from_secs(10))
        .attempt_timeout(Duration::from_millis(500));
    let n = call_named(&names, &"counter", Query::Get, policy).await?;
    println!("count = {n}");
    Ok(())
}
```

`call_named` looks up the name again for every attempt. It retries after any `CallError` (`NoProc`, `Exited` or `Timeout`) and when no process is registered, with exponential backoff from `initial_backoff` up to `max_backoff`, until `deadline` expires. It then returns `CallNamedError::DeadlineExceeded { attempts, last }`. Defaults: deadline 30 s, attempt timeout 1 s, backoff 1 ms to 100 ms. `A::Call` must be `Clone`.

**Delivery is at least once.** After a `Timeout`, the first attempt may still be running when the retry starts, so the handler can run twice for one logical request. After `Exited`, the handler may have caused external side effects before the crash. Make retried requests idempotent, or include a request id that the actor deduplicates. In-memory actor state does not survive a restart. A restarted actor starts from what its start closure builds.

Use `Keys::Duplicate` for pub/sub-style groups: `lookup` returns every live entry, and `dispatch(key, f)` calls `f` once for each.

## Application: the root that does not give up

A supervisor that exceeds its intensity exits. At the top of the tree, nothing else would restart it. `Application` is that last level. It builds the root supervisor from a factory and restarts it every time it exits, with no limit:

```rust
use std::time::Duration;
use oxbeam::{Application, Backoff};
use oxbeam::registry::{Keys, Registry};
use oxbeam::supervisor::Supervisor;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let names: Names = Registry::new(Keys::Unique);
    let factory_names = names.clone();

    let app = Application::start(
        move || {
            Supervisor::builder()
                .intensity(3, Duration::from_secs(5))
                .child(named_counter(factory_names.clone()))
        },
        Backoff::new()
            .initial(Duration::from_millis(10))
            .max(Duration::from_secs(5))
            .reset_after(Duration::from_secs(30)),
    )
    .await?;

    // ... serve traffic through call_named(&names, ...) ...

    println!("root restarts so far: {}", app.restarts());
    app.stop().await; // stops the root and ends the restart loop
    Ok(())
}
```

- The first start must succeed. Its `StartError` is returned to you and is not retried.
- After that, the root is restarted whenever it exits for any reason other than `ApplicationRef::stop`. This includes intensity escalation, a failed restart attempt and a panic in the factory during a restart.
- The delay starts at `initial` and doubles up to `max`. It resets to `initial` once a root has stayed up for `reset_after`. Defaults: 10 ms, 5 s, 30 s.
- `supervisor()` returns the current root, or `None` while a restart is in progress. `is_running()` turns false after `stop()`.

## Parallel work

`async_stream` runs one tokio task per input item. Work spreads across all worker threads, and each item fails on its own:

```rust
use std::time::Duration;
use futures_util::StreamExt;
use oxbeam::task::{StreamOptions, TaskError, async_stream};

#[tokio::main]
async fn main() {
    let options = StreamOptions::new()
        .max_concurrency(64)
        .ordered(true)
        .timeout(Some(Duration::from_secs(2)));

    let results: Vec<Result<u64, TaskError>> =
        async_stream(1..=1_000u64, options, |n| async move { n * n })
            .collect()
            .await;

    assert_eq!(results[9], Ok(100));
}
```

- **Per-item isolation.** If an item panics, either inside its future or while the closure builds that future, the item yields `Err(TaskError::Panicked(msg))`. An item that exceeds the timeout is aborted and yields `Err(TaskError::Timeout)`. Other items are not affected.
- **Concurrency.** At most `max_concurrency` items run at once. The default is the number of available CPUs, and `max_concurrency(0)` panics.
- **Ordering.** With `ordered(true)` (the default), results come back in input order. With `ordered(false)`, they come back in completion order.
- **Timeout.** The default is `Some(5 s)` per item. `None` disables it.
- **Closure bounds.** The closure is `Fn + Send + Sync + 'static`, because each item's task calls it through a shared `Arc`. Clone any captured state you need inside the `async move` block.
- The stream is lazy. Items start only as it is polled.

`blocking_stream(inputs, options, f)` takes a synchronous `Fn(Item) -> T + Send + Sync` and runs each item on tokio's blocking thread pool. Use it for CPU-bound or blocking work. A blocking thread cannot be interrupted, so a timed-out item yields `Err(Timeout)` but keeps running in the background and holds its concurrency slot until `f` returns.

`TaskSupervisor` owns tasks that are not tied to one caller:

```rust
use std::time::Duration;
use oxbeam::task::TaskSupervisor;

let tasks = TaskSupervisor::with_max_children(100);
tasks.start_child(async { /* fire and forget; a panic is not propagated */ })?;
let answer = tasks.async_nolink(async { 21 * 2 })?; // a Task<i32>
assert_eq!(answer.await?, 42);                       // a panic would be Err(Panicked)
tasks.shutdown(Duration::from_secs(5)).await;        // wait, then abort the rest
```

When the limit is reached, spawning returns `TaskSupervisorError::MaxChildren`. After `shutdown`, it returns `ShuttingDown`. A `Task` aborts its future when dropped, including one returned by `async_nolink`.

## Availability: what oxbeam does and does not guarantee

**What the design covers.** oxbeam removes every path we know of, and the test suite exercises, by which a process crash or a cancellation leaves a service permanently down:

- A panic in a handler stops only that process, and its supervisor restarts it.
- A panic in a `ChildSpec` start closure is a failed start with `ExitReason::Panic`, which is retried under the intensity rules.
- A crash storm beyond restart intensity escalates up the tree. At the top, `Application` restarts the root with backoff and never gives up, including when the factory panics during a restart.
- Stopping a supervisor while a child is starting, restarting or shutting down leaves no orphaned process. Dropping a pending `start()` future kills the half-started process.
- Clients that use `call_named` keep finding the current process across restarts until their deadline.

Fault-injection tests pin these behaviours: `crates/oxbeam/tests/acceptance.rs` (random panics under concurrent load, crash storms that take down the root, a full tree under `async_stream` fan-out), `crates/oxbeam/tests/application_faults.rs`, `crates/oxbeam-supervisor/tests/{cancel,stale_signals,management}.rs`, `crates/oxbeam-core/tests/start_guard.rs` and `crates/oxbeam-task/tests/closure_panic.rs`.

**What it cannot cover.**

- oxbeam is a single-node library. It cannot protect against hardware failure, kernel or OS faults, power loss, network partitions, memory exhaustion, or a process killed from outside. It also cannot fix bugs that return wrong answers without crashing, or a deadlock in your own code.
- `panic = "abort"` disables all crash isolation.
- Restart restores service, not state. In-flight requests to a crashing process fail or are retried, and `call_named` is at-least-once.
- An availability figure such as 99.999999999% (eleven nines) cannot be guaranteed or measured by a library. Observing one failure in 10^11 requests needs on the order of 10^11 requests, under conditions that match production.

**Measure your own setup.** The `availability` example runs a supervised, registered service that panics at random, drives clients through `call_named`, and prints the request count, the failures and the measured availability (9 decimal places). It takes two arguments, the number of requests (default 100000) and the crash percentage per call (default 1), and exits with status 1 if any request failed:

```sh
cargo run --release --example availability -p oxbeam -- 1000000 1
```

Two measured runs, each on one laptop, are given for reference. They are observations, not guarantees:

| command arguments | requests succeeded | service restarts | wall time |
| --- | --- | --- | --- |
| `-- 20000 5` | 20,000 of 20,000 | 1,039 | about 2 s |
| `-- 1000000 1` | 1,000,000 of 1,000,000 | 9,940 | about 21.6 s |

Zero failures in 10^6 requests shows only that the failure rate under these conditions is probably below about 3 in 10^6. It says nothing about eleven nines, and nothing about faults outside the process.

For availability targets beyond what one machine can deliver, run several nodes behind a load balancer or a replicated front end, and keep state in a replicated store. oxbeam makes each node recover from its own crashes; redundancy across nodes has to come from your deployment.

## Semantics notes

- **Exit reasons.** `Normal`, `Shutdown`, `Killed`, `Panic(String)` and `Error(String)`. `is_normal()` is true only for `Normal`. `is_graceful()` is true for `Normal` and `Shutdown`, and `Transient` restarts use it.
- **Links.** Links are bidirectional. When a linked process exits with a non-`Normal` reason, a peer that does not trap exits stops with the same reason. A `Normal` exit is ignored. Linking to a process that is already dead delivers its exit signal immediately. Links are created with `Context::link` or `Context::spawn_link`.
- **Trapping exits.** After `ctx.trap_exits(true)`, exit signals from links arrive as `handle_exit(from, reason)`, including `Normal` ones. The default `handle_exit` stops the process for any non-`Normal` reason. `stop` and `kill` cannot be trapped.
- **Monitors.** Monitors are one-way and never stop the monitoring process. `Context::monitor` delivers `handle_down(ref, pid, reason)` exactly once, immediately if the target is already dead. `demonitor` cancels delivery. From outside an actor, `Process::wait()` resolves with the exit reason.
- **Signal priority.** System signals (stop, exit and down signals) are handled before mailbox messages. Messages from a single sender arrive in send order.
- **`terminate`** runs on a graceful stop: `ctx.stop`, `ActorRef::stop` / `Process::stop`, or a fatal exit signal from a link. It does not run after a panic, after `kill`, or when `init` fails.
- **Cancellation at an await point.** A stop request or a fatal linked exit does not wait for the current handler to finish. The handler's future is dropped at its next `.await`, and then `terminate` runs with that reason. Keep the state that `terminate` relies on consistent at every await point. `ctx.stop(reason)` from inside a handler takes effect after that handler returns.
- **`init`.** If `init` returns `Err(reason)` or calls `ctx.stop(reason)`, `start` returns `Err(reason)` and the process is dead. `spawn` does not wait for `init`.
- **Call timeouts.** A timed-out `call` does not withdraw the message. The handler still runs, and its late reply is discarded.
- **Mailboxes are unbounded**, as in Erlang. A process that receives faster than it handles grows without limit. Apply backpressure with `call` (which waits for the reply) or a bound in your own protocol.
- **Logging.** Abnormal exits are reported with `tracing::error!` and other exits with `tracing::debug!`. Install a `tracing` subscriber to see crash reports.

## Workspace

| crate | contents |
| --- | --- |
| `oxbeam-core` | `Actor`, `Context`, `ActorRef`, `Process`, `Pid`, `ExitReason`, `spawn`, `start`, links and monitors |
| `oxbeam-supervisor` | `Supervisor`, `DynamicSupervisor`, `ChildSpec`, `Strategy`, `Restart`, `Shutdown` |
| `oxbeam-registry` | `Registry`, `Keys` |
| `oxbeam-task` | `Task`, `async_stream`, `blocking_stream`, `StreamOptions`, `TaskSupervisor` (does not depend on oxbeam-core) |
| `oxbeam` | the facade: core items at the root, the `supervisor`, `registry` and `task` modules, plus `Application` and `call_named` |

Depend on `oxbeam` unless you only need one part.

Examples live in `crates/oxbeam/examples/`. Run one with `cargo run --example <name> -p oxbeam` (add `--release` for `availability`):

| example | shows |
| --- | --- |
| `counter` | a counter actor with `call` and `cast` |
| `supervision_tree` | a crashed worker being restarted |
| `parallel_map` | parallel streams with isolated failures |
| `availability` | retried calls across service crashes, and the measured availability ratio |

## License

Licensed under either of Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
or MIT license ([LICENSE-MIT](LICENSE-MIT)) at your option.
