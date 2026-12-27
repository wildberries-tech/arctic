//! # io_uring NOP microbenchmark
//!
//! ```sh
//! cargo bench -p arctic-rt --bench nop
//! RUNTIME_BENCH_RUNTIMES=arctic,compio cargo bench -p arctic-rt --bench nop
//! ```
//!
//! `arctic`, `tokio-uring`, `compio` and `glommio` each run in a separate process.
//!
//! Each batch distributes 1,000,000 real `IORING_OP_NOP` completions evenly across 1, 10, 100
//! or 1,000 local tasks. Each task awaits one completion before submitting its next NOP.
//! No network or file I/O is involved. Monoio 0.2.4 exposes no public NOP or custom submission API.
//!
//! After warmup, `ns/op` and `ops/sec` use median wall time over five batches, from releasing
//! the workers through joining them. At concurrency above one, `ns/op` measures amortized cost,
//! not individual request latency. A separate batch measures Rust allocations and requested bytes
//! per operation, plus peak net live-byte increase on the executor thread. Kernel memory
//! and runtime and task setup are excluded.

#[path = "support/metrics.rs"]
mod metrics;
#[path = "support/profile.rs"]
mod profile;

use std::process::Command;
use std::rc::Rc;
use std::time::Duration;

use arctic_rt::op::Op;
use compio::driver::{OpCode, OpEntry};
use futures::channel::oneshot;
use metrics::{Measurement, Sample};
use profile::Profile;
use tokio::sync::Notify;

const RUNTIMES: &str = "arctic,tokio-uring,compio,glommio";
const TASK_COUNTS: [usize; 4] = [1, 10, 100, 1000];
const TOTAL_NOPS: usize = 1_000_000;
const RUNS: usize = 5;

fn main() {
    if let Ok(name) = std::env::var("ARCTIC_NOP_BENCH_CHILD") {
        dispatch(&name);
        return metrics::save(&name);
    }

    Profile::from_env().describe();

    println!(
        "{:<12} {:<15} {:>10} {:>14} {:>12} {:>12} {:>12}",
        "runtime", "scenario/tasks", "ns/op", "ops/sec", "allocs/op", "bytes/op", "peak Δ B"
    );

    let names = std::env::var("RUNTIME_BENCH_RUNTIMES").unwrap_or_else(|_| RUNTIMES.into());
    let mut failed = false;

    for name in names.split(',').map(str::trim) {
        let status = Command::new(std::env::current_exe().unwrap())
            .env("ARCTIC_NOP_BENCH_CHILD", name)
            .status()
            .expect("run NOP benchmark");
        if !status.success() {
            eprintln!("{name} failed: {status}");
            failed = true;
        }
    }
    if failed {
        std::process::exit(1);
    }
}

struct CompioNop;

// SAFETY: IORING_OP_NOP has no buffer, descriptor or other borrowed state.
unsafe impl OpCode for CompioNop {
    type Control = ();

    fn create_entry(&mut self, _: &mut ()) -> OpEntry {
        OpEntry::Submission(io_uring::opcode::Nop::new().build())
    }
}

fn dispatch(name: &str) {
    let profile = Profile::from_env();
    match name {
        "arctic" => profile
            .arctic()
            .build()
            .expect("build Arctic")
            .block_on(run(name, |gate, count| {
                let handle = arctic_rt::spawn(worker(gate, count, async || {
                    Op::nop().await.flatten().expect("Arctic NOP");
                }))
                .expect("Arctic spawn");
                async move { handle.await.expect("Arctic worker") }
            }))
            .expect("run Arctic"),
        "tokio-uring" => profile.tokio_uring().start(run(name, |gate, count| {
            let handle = tokio_uring::spawn(worker(gate, count, async || {
                tokio_uring::no_op().await.expect("Tokio-uring NOP");
            }));
            async move { handle.await.expect("Tokio-uring worker") }
        })),
        "compio" => {
            let rt = profile.compio();
            rt.block_on(run(name, |gate, count| {
                let handle = compio::runtime::spawn(worker(gate, count, async || {
                    compio::runtime::submit(CompioNop)
                        .await
                        .0
                        .expect("Compio NOP");
                }));
                async move { handle.await.expect("Compio worker") }
            }));
        }
        "glommio" => {
            profile
                .glommio()
                .make()
                .expect("build Glommio")
                .run(run(name, |gate, count| {
                    let submitter = glommio::nop::NopSubmitter::new();
                    glommio::spawn_local(worker(gate, count, async move || {
                        submitter.run_nop().await.expect("Glommio NOP");
                    }))
                }))
        }
        _ => panic!("unknown runtime {name:?}; expected {RUNTIMES}"),
    }
}

struct Gate {
    ready: oneshot::Sender<()>,
    start: Rc<Notify>,
}

async fn worker(gate: Gate, count: usize, nop: impl AsyncFn()) {
    // All workers are local: the controller cannot resume before we park.
    gate.ready.send(()).expect("controller disappeared");
    gate.start.notified().await;
    for _ in 0..count {
        nop().await;
    }
}

async fn run<H: Future<Output = ()>>(name: &str, spawn: impl Fn(Gate, usize) -> H) {
    for tasks in TASK_COUNTS {
        batch(&spawn, tasks, 10_000, false).await;
        let mut times = [Duration::ZERO; RUNS];
        for time in &mut times {
            *time = batch(&spawn, tasks, TOTAL_NOPS, false).await.elapsed;
        }
        times.sort_unstable();
        let memory = batch(&spawn, tasks, TOTAL_NOPS, true).await;
        metrics::print(
            name,
            &format!("nop/{tasks}"),
            TOTAL_NOPS,
            times[RUNS / 2],
            memory,
        );
    }
}

async fn batch<H: Future<Output = ()>>(
    spawn: &impl Fn(Gate, usize) -> H,
    tasks: usize,
    total: usize,
    memory: bool,
) -> Sample {
    assert_eq!(total % tasks, 0);
    // Drop readiness channels before sampling. Notify keeps its waiter list
    // inside the worker futures, so opening the gate doesn't free heap buffers.
    let start = Rc::new(Notify::new());
    let mut ready = Vec::with_capacity(tasks);
    let mut handles = Vec::with_capacity(tasks);
    for _ in 0..tasks {
        let (tx, rx) = oneshot::channel();
        ready.push(rx);
        let gate = Gate {
            ready: tx,
            start: start.clone(),
        };
        handles.push(spawn(gate, total / tasks));
    }
    for rx in ready {
        rx.await.expect("worker failed before measurement");
    }
    // Use wall time for the whole batch: individual workers' waits overlap.
    let measurement = Measurement::start(memory);
    start.notify_waiters();
    for handle in handles.drain(..) {
        handle.await;
    }
    measurement.finish()
}
