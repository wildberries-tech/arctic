use std::cell::Cell;
use std::future::{pending, poll_fn, ready};
use std::rc::Rc;
use std::task::{Poll, Waker};

use futures::channel::oneshot;
use futures::future::{AbortHandle, Abortable};

use super::Spawn;
use super::metrics::{Measurement, Sample, report};

const TASKS: usize = 1024;
const STEPS: usize = 4096;

pub async fn run(name: &str, ex: &impl Spawn) {
    report(name, "spawn", TASKS, |mem| spawn(ex, mem, false)).await;
    report(name, "spawn_join", TASKS, |mem| spawn(ex, mem, true)).await;
    report(name, "yield", STEPS, |mem| yields(ex, mem)).await;
    report(name, "wakeup", TASKS, |mem| parked(ex, mem, false)).await;
    report(name, "ping_pong", STEPS, |mem| ping_pong(ex, mem)).await;
    report(name, "cancellation", TASKS, |mem| parked(ex, mem, true)).await;

    if name == "arctic" {
        report(name, "cancel_scoped", TASKS, cancel_scoped).await;
    }
}

async fn cancel_scoped(memory: bool) -> Sample {
    let live = Rc::new(());
    let mut handles = Vec::with_capacity(TASKS);
    let mut parked = Vec::with_capacity(TASKS);

    for _ in 0..TASKS {
        let (tx, rx) = oneshot::channel();
        parked.push(rx);
        let guard = live.clone();

        let task = async move {
            tx.send(()).unwrap();
            pending::<()>().await;
            drop(guard);
        };

        // SAFETY: the future owns all its data and its output is (), both 'static.
        handles.push(unsafe { arctic_rt::spawn_scoped(task) }.unwrap());
    }

    for rx in parked {
        rx.await.unwrap();
    }

    assert_eq!(Rc::strong_count(&live), TASKS + 1);
    let measurement = Measurement::start(memory);
    handles.clear();
    let sample = measurement.finish();

    assert_eq!(
        Rc::strong_count(&live),
        1,
        "scoped futures survived handle drop"
    );

    sample
}

async fn spawn(ex: &impl Spawn, memory: bool, join: bool) -> Sample {
    let mut handles = Vec::with_capacity(TASKS);
    let measurement = Measurement::start(memory);

    for _ in 0..TASKS {
        handles.push(ex.spawn(ready(())));
    }

    if !join {
        let sample = measurement.finish();

        for handle in handles {
            handle.await;
        }

        return sample;
    }

    for handle in handles.drain(..) {
        handle.await;
    }

    measurement.finish()
}

async fn yields(ex: &impl Spawn, memory: bool) -> Sample {
    let (tx, rx) = oneshot::channel();

    ex.spawn(async move {
        let measurement = Measurement::start(memory);

        for _ in 0..STEPS {
            futures_lite::future::yield_now().await;
        }

        assert!(tx.send(measurement.finish()).is_ok());
    })
    .await;

    rx.await.expect("task result")
}

// Single-threaded, single waiter. A signal sent before wait() is retained.
#[derive(Default)]
struct Signal {
    set: Cell<bool>,
    waiter: Cell<Option<Waker>>,
}

impl Signal {
    fn notify(&self) {
        self.set.set(true);

        if let Some(waker) = self.waiter.take() {
            waker.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.replace(false) {
                return Poll::Ready(());
            }

            self.waiter.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }
}

async fn ping_pong(ex: &impl Spawn, memory: bool) -> Sample {
    let pair = Rc::new((Signal::default(), Signal::default()));
    let peer = pair.clone();

    let server = ex.spawn(async move {
        for _ in 0..=STEPS {
            peer.0.wait().await;
            peer.1.notify();
        }
    });

    let (tx, rx) = oneshot::channel();

    let client = ex.spawn(async move {
        // First round parks the peer before starting the clock.
        pair.0.notify();
        pair.1.wait().await;
        let measurement = Measurement::start(memory);

        for _ in 0..STEPS {
            pair.0.notify();
            pair.1.wait().await;
        }

        assert!(tx.send(measurement.finish()).is_ok());
    });

    client.await;
    server.await;
    rx.await.expect("task result")
}

async fn parked(ex: &impl Spawn, memory: bool, cancel: bool) -> Sample {
    let mut handles = Vec::with_capacity(TASKS);
    let mut signals = Vec::with_capacity(TASKS);
    let mut aborts = Vec::with_capacity(TASKS);
    let mut parked = Vec::with_capacity(TASKS);

    for _ in 0..TASKS {
        let (tx, rx) = oneshot::channel();
        parked.push(rx);

        let work = if cancel {
            let (abort, registration) = AbortHandle::new_pair();
            aborts.push(abort);
            let task = Abortable::new(pending::<()>(), registration);
            futures::future::Either::Left(async move { assert!(task.await.is_err()) })
        } else {
            let signal = Rc::new(Signal::default());
            signals.push(signal.clone());
            futures::future::Either::Right(async move { signal.wait().await })
        };

        handles.push(ex.spawn(async move {
            // On a local executor the controller cannot resume until work returns `Pending`.
            tx.send(()).unwrap();
            work.await;
        }));
    }

    for rx in parked {
        rx.await.expect("task result");
    }

    let measurement = Measurement::start(memory);

    for signal in &signals {
        signal.notify();
    }

    for abort in &aborts {
        abort.abort();
    }

    for handle in handles.drain(..) {
        handle.await;
    }

    measurement.finish()
}
