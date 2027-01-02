mod artifacts;
pub mod metrics;
pub mod profile;
pub mod report;
mod results;
pub mod runtimes;
#[cfg(feature = "criterion")]
pub mod tcp;

#[cfg(feature = "criterion")]
use std::time::Duration;

#[cfg(feature = "criterion")]
use criterion::Criterion;
use futures::channel::oneshot;

pub use self::profile::Profile;
#[cfg(all(feature = "criterion", feature = "compio"))]
pub use self::runtimes::Compio;
#[cfg(all(feature = "criterion", feature = "tokio"))]
pub use self::runtimes::Tokio;
#[cfg(feature = "criterion")]
pub use self::runtimes::{Arctic, BenchRuntime};

#[cfg(feature = "criterion")]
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
