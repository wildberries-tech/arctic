#![allow(dead_code)]

mod profile;
mod runtimes;
pub mod tcp;
pub mod workloads;

pub use profile::Profile;
#[allow(unused_imports)]
pub use runtimes::{Arctic, BenchRuntime, Compio, Tokio};

use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use criterion::Criterion;
use futures::channel::oneshot;

pub fn criterion() -> Criterion {
    Profile::from_env().describe();
    eprintln!(
        "runtime comparison: profile={}, runtimes={}, arch={}; no tracing subscriber",
        Profile::from_env().name(),
        std::env::var("RUNTIME_BENCH_RUNTIMES").unwrap_or_else(|_| "arctic,compio,tokio".into()),
        std::env::consts::ARCH,
    );
    Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3))
        .sample_size(30)
        .configure_from_args()
}

// Exactly one self-wake and Pending, then Ready, identical on all executors.
pub async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

pub struct Gate {
    ready: oneshot::Sender<()>,
    start: oneshot::Receiver<()>,
}

impl Gate {
    pub async fn wait(self) {
        self.ready.send(()).expect("controller disappeared");
        self.start.await.expect("start signal lost");
    }
}

#[derive(Default)]
pub struct StartGate {
    ready: Vec<oneshot::Receiver<()>>,
    start: Vec<oneshot::Sender<()>>,
}

impl StartGate {
    pub fn participant(&mut self) -> Gate {
        let (ready_tx, ready_rx) = oneshot::channel();
        let (start_tx, start_rx) = oneshot::channel();
        self.ready.push(ready_rx);
        self.start.push(start_tx);
        Gate {
            ready: ready_tx,
            start: start_rx,
        }
    }

    pub async fn ready(&mut self) {
        for ready in self.ready.drain(..) {
            ready.await.expect("worker failed before measurement");
        }
    }

    pub fn start(self) {
        for start in self.start {
            start.send(()).expect("worker disappeared");
        }
    }
}

// Spawn eagerly, rather than lazily when the join handle is first polled.
pub fn spawn_gated<R: BenchRuntime, F: Future + 'static>(
    gate: &mut StartGate,
    work: F,
) -> impl Future<Output = F::Output> + use<R, F>
where
    F::Output: 'static,
{
    let participant = gate.participant();
    R::spawn(async move {
        participant.wait().await;
        work.await
    })
}

// Construct one runtime at a time. Rotate order between runs, or select just
// one runtime for separate-process measurements and perf/strace.
#[allow(unused_macros)]
macro_rules! for_each_runtime {
    ($run:ident, $criterion:expr) => {{
        let profile = $crate::support::Profile::from_env();
        let names = std::env::var("RUNTIME_BENCH_RUNTIMES")
            .unwrap_or_else(|_| "arctic,compio,tokio".into());
        let mut seen = std::collections::HashSet::new();
        for name in names.split(',').map(str::trim) {
            assert!(seen.insert(name), "duplicate runtime: {name}");
            match name {
                "arctic" => $run(
                    $criterion,
                    &$crate::support::Arctic::new(profile),
                    profile.name(),
                ),
                "compio" => $run(
                    $criterion,
                    &$crate::support::Compio::new(profile),
                    profile.name(),
                ),
                "tokio" => $run(
                    $criterion,
                    &$crate::support::Tokio::new(profile),
                    profile.name(),
                ),
                _ => panic!("unknown runtime {name:?}; expected arctic,compio,tokio"),
            }
        }
    }};
}
#[allow(unused_imports)]
pub(crate) use for_each_runtime;
