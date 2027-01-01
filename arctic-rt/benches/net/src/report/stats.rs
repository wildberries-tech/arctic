use serde::Serialize;
use serde_json::{Value, json};

use super::metrics::MetricExt;
use super::{Measurement, Metrics, format_metric};

#[derive(Debug, Clone, Copy, Serialize)]
pub(super) struct Quartiles {
    pub median: f64,
    pub q1: f64,
    pub q3: f64,
}

impl Quartiles {
    fn calculate(mut values: Vec<f64>) -> Option<Self> {
        let last = values.len().checked_sub(1)?;
        values.sort_unstable_by(f64::total_cmp);

        // Linear interpolation between adjacent order statistics (R type 7).
        let quantile = |p: f64| {
            let position = last as f64 * p;
            let lower = values[position.floor() as usize];
            let upper = values[position.ceil() as usize];
            lower + (upper - lower) * position.fract()
        };

        Some(Self {
            median: quantile(0.5),
            q1: quantile(0.25),
            q3: quantile(0.75),
        })
    }
}

fn summarize(rows: &[Vec<f64>]) -> Vec<Quartiles> {
    let width = rows.first().map_or(0, Vec::len);

    (0..width)
        .filter_map(|column| {
            let values = rows.iter().map(|row| row[column]).collect();
            Quartiles::calculate(values)
        })
        .collect()
}

#[derive(Debug)]
pub(super) struct Aggregate<'a> {
    pub attempts: &'a [Measurement],
    pub successes: usize,
    repetitions: usize,
    pub stats: Vec<Quartiles>,
}

impl<'a> Aggregate<'a> {
    pub fn new(attempts: &'a [Measurement], repetitions: usize) -> Self {
        let rows: Vec<_> = attempts
            .iter()
            .filter_map(|attempt| attempt.result.as_ref().ok())
            .map(Metrics::observations)
            .collect();

        Self {
            attempts,
            repetitions,
            successes: rows.len(),
            stats: summarize(&rows),
        }
    }

    pub fn is_complete(&self) -> bool {
        self.successes > 0 && self.successes == self.repetitions
    }

    pub fn scores(&self) -> Vec<f64> {
        if !self.is_complete() {
            return Vec::new();
        }

        let rows: Vec<_> = self
            .attempts
            .iter()
            .filter_map(|attempt| attempt.result.as_ref().ok())
            .map(Metrics::score_inputs)
            .collect();

        summarize(&rows)
            .into_iter()
            .map(|stats| stats.median)
            .collect()
    }

    pub fn cells(&self) -> Vec<Value> {
        self.stats
            .iter()
            .map(|stats| {
                let interval = (self.successes > 1).then(|| {
                    format!(
                        "[{} – {}]",
                        format_metric(stats.q1),
                        format_metric(stats.q3)
                    )
                });

                json!({"median": format_metric(stats.median), "interval": interval})
            })
            .collect()
    }

    pub fn counters(&self) -> Option<Value> {
        let samples: Vec<_> = self
            .attempts
            .iter()
            .filter(|attempt| attempt.result.is_ok())
            .filter_map(|attempt| Some(&attempt.reports.as_ref()?.server.0))
            .filter(|server| server.get("submissions").is_some())
            .collect();

        if samples.is_empty() {
            return None;
        }

        let median = |key: &str| {
            let values = samples
                .iter()
                .filter_map(|sample| sample[key].as_f64())
                .collect();
            Quartiles::calculate(values).map(|stats| stats.median)
        };

        Some(json!({
            "submissions": median("submissions"),
            "results": median("results"),
            "buffer_exhaustions": median("buffer_exhaustions"),
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::{Aggregate, Measurement, Metrics, Quartiles};

    #[test]
    fn partial_series_keeps_successful_observations_without_ranking() {
        let attempts = [
            Measurement {
                repetition: 1,
                execution_order: 1,
                result: Err("SSH failure".into()),
                started_unix_ms: 0,
                ssh_retries: 0,
                udp_tag: None,
                reports: None,
            },
            Measurement {
                repetition: 2,
                execution_order: 2,
                result: Ok(Metrics::Stream {
                    upload_bytes_per_s: 1048576.,
                    download_bytes_per_s: 0.,
                    elapsed_s: 1.,
                }),
                started_unix_ms: 0,
                ssh_retries: 0,
                udp_tag: None,
                reports: None,
            },
        ];

        let series = Aggregate::new(&attempts, 2);
        assert_eq!(series.successes, 1);
        assert_eq!(series.stats[0].median, 1.);
        assert!(series.scores().is_empty());
    }

    #[test_case(&[3.], [3., 3., 3.]; "single repetition")]
    #[test_case(&[4., 2.], [2.5, 3., 3.5]; "two repetitions")]
    #[test_case(&[1., 2., 1000., 4., 3.], [2., 3., 4.]; "outlier")]
    fn quartiles(values: &[f64], expected: [f64; 3]) {
        let result = Quartiles::calculate(values.to_vec()).expect("nonempty sample");
        assert_eq!([result.q1, result.median, result.q3], expected);
    }
}
