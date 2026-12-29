//! Shared by the microbenchmark and network reports.

use std::collections::{BTreeMap, BTreeSet};
use std::iter;

use serde_json::{Value, json};

pub const TEMPLATE: &str = include_str!("summary.html.tt");
pub const CSS: &str = include_str!("summary.css");

#[derive(Debug, Default)]
pub struct Summary {
    pub use_ratios: bool,
    runtimes: BTreeSet<String>,
    rows: Vec<(String, BTreeMap<String, f64>)>,
}

impl Summary {
    // Each column represents one metric at one parameter value. Larger is better.
    pub fn add(
        &mut self,
        title: String,
        values: BTreeMap<String, Vec<f64>>,
        width: usize,
    ) -> String {
        self.add_inner(title, values, iter::repeat_n(1., width))
    }

    /// One weight per column. Weights affect only ratio scores.
    pub fn add_weighted(
        &mut self,
        title: String,
        values: BTreeMap<String, Vec<f64>>,
        weights: &[f64],
    ) -> String {
        self.add_inner(title, values, weights.iter().copied())
    }

    fn add_inner(
        &mut self,
        title: String,
        mut values: BTreeMap<String, Vec<f64>>,
        weights: impl ExactSizeIterator<Item = f64>,
    ) -> String {
        let width = weights.len();
        self.runtimes.extend(values.keys().cloned());
        values.retain(|_, row| row.len() == width && row.iter().all(|x| x.is_finite()));

        let scores = if self.use_ratios {
            relative_scores(&values, weights)
        } else {
            scores(&values)
        };

        self.rows.push((title, scores));
        format!("scenario-{}", self.rows.len())
    }

    pub fn context(&self, metrics: &str) -> Value {
        let mut rows = Vec::new();

        for (index, (title, scores)) in self.rows.iter().enumerate() {
            let cells: Vec<_> = self
                .runtimes
                .iter()
                .map(|runtime| {
                    let score = scores.get(runtime)?;
                    let hue = (score * 1.25).round() as u32;
                    Some(json!({"label": format!("{score:.1}"), "hue": hue}))
                })
                .collect();

            rows.push(
                json!({"id": format!("scenario-{}", index + 1), "title": title, "cells": cells}),
            );
        }

        json!({"runtimes": self.runtimes, "rows": rows, "metrics": metrics, "ratios": self.use_ratios})
    }
}

// Negative values encode costs. A zero cost has no meaningful ratio to a positive cost.
fn relative_scores(
    values: &BTreeMap<String, Vec<f64>>,
    weights: impl IntoIterator<Item = f64>,
) -> BTreeMap<String, f64> {
    let mut totals = BTreeMap::new();

    if values.len() < 2 {
        return totals;
    }

    let mut total_weight = 0.;

    for (column, weight) in weights.into_iter().enumerate() {
        if !weight.is_finite() || weight <= 0. {
            continue;
        }
        let best = values
            .values()
            .map(|row| row[column])
            .fold(f64::NEG_INFINITY, f64::max);

        if best == 0. {
            continue;
        }

        total_weight += weight;

        for (name, row) in values {
            let value = row[column];

            let ratio = if best > 0. {
                value / best
            } else {
                best / value
            };

            *totals.entry(name.clone()).or_insert(0.) += weight * ratio.ln();
        }
    }

    if total_weight == 0. {
        return values.keys().map(|name| (name.clone(), 100.)).collect();
    }

    for total in totals.values_mut() {
        *total = 100. * (*total / total_weight).exp();
    }

    totals
}

fn scores(values: &BTreeMap<String, Vec<f64>>) -> BTreeMap<String, f64> {
    let mut totals = BTreeMap::new();

    if values.len() < 2 {
        return totals;
    }

    let width = values.values().map(Vec::len).min().unwrap_or_default();

    for column in 0..width {
        let (min, max) = bounds(values.values().map(|row| row[column]));

        if min == max {
            continue;
        }

        for (name, row) in values {
            *totals.entry(name.clone()).or_default() += (row[column] - min) / (max - min);
        }
    }

    let (min, max) = bounds(totals.values().copied());

    if max - min <= f64::EPSILON * width as f64 {
        return values.keys().map(|name| (name.clone(), 50.)).collect();
    }

    for total in totals.values_mut() {
        *total = 100. * (*total - min) / (max - min);
    }

    totals
}

fn bounds(values: impl Iterator<Item = f64>) -> (f64, f64) {
    values.fold((f64::INFINITY, f64::NEG_INFINITY), |(min, max), x| {
        (min.min(x), max.max(x))
    })
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ratios_preserve_small_gaps_without_stretching_the_row() {
        let values = BTreeMap::from([
            ("a".into(), vec![100., -97.]),
            ("b".into(), vec![97., -100.]),
        ]);

        let result = relative_scores(&values, [1., 1.]);
        assert_eq!(result["a"], 100.);
        assert!((result["b"] - 97.).abs() < 1e-9);
    }

    #[test]
    fn ratios_use_the_geometric_mean_and_skip_zero_costs() {
        let values = BTreeMap::from([
            ("a".into(), vec![100., -4., 0.]),
            ("b".into(), vec![25., -1., -5.]),
        ]);

        let result = relative_scores(&values, [1., 1., 1.]);
        assert_eq!(result["a"], 50.);
        assert_eq!(result["b"], 50.);
    }

    #[test]
    fn weighted_ratios_renormalize_after_skipping_zero_best() {
        let mut summary = Summary {
            use_ratios: true,
            ..Summary::default()
        };

        let weights = [0.5, 0.2, 0.3];
        let values = BTreeMap::from([
            ("a".into(), vec![100., -1., -1.]),
            ("b".into(), vec![50., -4., -8.]),
        ]);

        summary.add_weighted("all".into(), values, &weights);
        let expected = 100. * 0.5_f64.powf(0.5 + 2. * 0.2 + 3. * 0.3);
        assert!((summary.rows[0].1["b"] - expected).abs() < 1e-9);

        let values = BTreeMap::from([
            ("a".into(), vec![100., 0., -1.]),
            ("b".into(), vec![50., -4., -8.]),
        ]);

        summary.add_weighted("zero".into(), values, &weights);
        let expected = 100. * 0.5_f64.powf((0.5 + 3. * 0.3) / 0.8);
        assert!((summary.rows[1].1["b"] - expected).abs() < 1e-9);
    }

    #[test]
    fn relative_ties_match_the_best_and_failures_remain_unranked() {
        let mut summary = Summary {
            use_ratios: true,
            ..Summary::default()
        };

        let values = BTreeMap::from([
            ("a".into(), vec![1.]),
            ("b".into(), vec![1.]),
            ("c".into(), Vec::new()),
        ]);

        summary.add("ties".into(), values, 1);
        let cells = &summary.context("")["rows"][0]["cells"];
        assert_eq!(cells[0]["label"], "100.0");
        assert_eq!(cells[1]["label"], "100.0");
        assert!(cells[2].is_null());
    }

    #[test]
    fn scores_normalize_each_metric_before_summing() {
        let values = BTreeMap::from([
            ("a".into(), vec![1000., -2., 0.]),
            ("b".into(), vec![1500., -2., 0.]),
            ("c".into(), vec![2000., -1., 0.]),
        ]);

        let result = scores(&values);
        assert_eq!(result["a"], 0.);
        assert_eq!(result["b"], 25.);
        assert_eq!(result["c"], 100.);
    }

    #[test]
    fn ties_are_neutral_and_missing_results_are_not_ranked() {
        let mut summary = Summary::default();

        let values = BTreeMap::from([
            ("a".into(), vec![1., 2.]),
            ("b".into(), vec![2., 1.]),
            ("c".into(), Vec::new()),
        ]);

        summary.add("ties".into(), values, 2);
        summary.add("solo".into(), BTreeMap::from([("b".into(), vec![1.])]), 1);

        let rows = &summary.context("")["rows"];
        assert_eq!(rows[0]["cells"][0]["label"], "50.0");
        assert_eq!(rows[0]["cells"][1]["label"], "50.0");
        assert!(rows[0]["cells"][2].is_null());
        assert!(rows[1]["cells"][1].is_null());
    }
}
