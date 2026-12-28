//! Shared by the microbenchmark and network reports.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

pub const TEMPLATE: &str = include_str!("summary.html.tt");
pub const CSS: &str = include_str!("summary.css");

#[derive(Debug, Default)]
pub struct Summary {
    runtimes: BTreeSet<String>,
    rows: Vec<(String, BTreeMap<String, f64>)>,
}

impl Summary {
    // Each column represents one metric at one parameter value. Larger is better.
    pub fn add(
        &mut self,
        title: String,
        mut values: BTreeMap<String, Vec<f64>>,
        width: usize,
    ) -> String {
        self.runtimes.extend(values.keys().cloned());
        values.retain(|_, row| row.len() == width && row.iter().all(|x| x.is_finite()));

        let scores = scores(&values);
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

        json!({"runtimes": self.runtimes, "rows": rows, "metrics": metrics})
    }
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
