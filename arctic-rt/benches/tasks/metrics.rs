#[path = "../support/metrics.rs"]
mod shared;

use std::time::Duration;

pub use shared::{Measurement, Sample, header, save};

pub async fn report<F: Future<Output = Sample>>(
    name: &str,
    scenario: &str,
    ops: usize,
    mut batch: impl FnMut(bool) -> F,
) {
    for _ in 0..5 {
        batch(false).await;
    }

    let mut times = [Duration::ZERO; 31];

    for time in &mut times {
        *time = batch(false).await.elapsed;
    }

    times.sort_unstable();

    shared::print(
        name,
        scenario,
        ops,
        times[times.len() / 2],
        batch(true).await,
    );
}
