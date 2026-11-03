use std::{
    task::Waker,
    time::{Duration, Instant},
};

use arctic_rt::time::{BtreeMapTimers, TimerBackend, TimerId, time_wheel::TimeWheel};

const WINDOW: u64 = 10000;
const N: u64 = WINDOW * 100;

fn main() {
    benchmarking::warm_up();

    let bench_result = benchmarking::measure_function(|measurer| {
        let mut timers = BtreeMapTimers::default();

        let dummy_waker = Waker::noop();
        let now = Instant::now();

        measure(measurer, &mut timers, dummy_waker, now);

        timers
    })
    .expect("bench");

    println!("Shedule BtreeMapTimers takes {:?}!", bench_result.elapsed());

    let bench_result = benchmarking::measure_function(|measurer| {
        let now = Instant::now();

        let mut timers = TimeWheel::new(
            now,
            Duration::from_millis(WINDOW),
            Duration::from_millis(1),
            10,
            3,
            Some(Duration::from_millis(100)),
        )
        .expect("time wheel");

        let dummy_waker = Waker::noop();
        measure(measurer, &mut timers, dummy_waker, now);
        timers
    })
    .expect("bench");

    println!("Shedule TimeStore takes {:?}!", bench_result.elapsed());
}

fn measure(
    measurer: &mut benchmarking::Measurer,
    timers: &mut impl TimerBackend,
    dummy_waker: &Waker,
    now: Instant,
) {
    let offset = 100;
    for i in offset..N + offset {
        let process = i % (WINDOW / 10) == 0;
        measurer.measure(|| {
            timers
                .update_timer(TimerId::next(), now + Duration::from_millis(i), dummy_waker)
                .expect("update timer");

            if process {
                timers
                    .wake_ready(now + Duration::from_millis(i) - Duration::from_millis(1))
                    .expect("wake ready");
            }
        });
    }
}
