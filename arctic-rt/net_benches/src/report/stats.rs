use serde::Serialize;
use serde_json::{Value, json};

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
pub(super) struct Series<'a> {
    pub attempts: &'a [Measurement],
    pub successes: usize,
    pub stats: Vec<Quartiles>,
}

impl<'a> Series<'a> {
    pub fn new(attempts: &'a [Measurement]) -> Self {
        let rows: Vec<_> = attempts
            .iter()
            .filter_map(|attempt| attempt.result.as_ref().ok())
            .map(Metrics::observations)
            .collect();

        Self {
            attempts,
            successes: rows.len(),
            stats: summarize(&rows),
        }
    }

    pub fn is_complete(&self) -> bool {
        self.successes > 0 && self.successes == self.attempts.len()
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
            .filter_map(|attempt| attempt.counters.as_ref())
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

    use super::{Measurement, Metrics, Quartiles, Series};

    #[test]
    fn partial_series_keeps_successful_observations_without_ranking() {
        let attempts = [
            Measurement {
                file: "001.json".into(),
                result: Err("SSH failure".into()),
                samples: Vec::new(),
                counters: None,
            },
            Measurement {
                file: "001-r02.json".into(),
                result: Ok(Metrics::Stream {
                    upload_bytes_per_s: 1048576.,
                    download_bytes_per_s: 0.,
                    elapsed_s: 1.,
                }),
                samples: Vec::new(),
                counters: None,
            },
        ];

        let series = Series::new(&attempts);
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
