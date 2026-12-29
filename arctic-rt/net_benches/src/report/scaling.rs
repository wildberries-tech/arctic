use std::collections::BTreeMap;
use std::ops::Range;

use anyhow::Result;
use net_benches::Runtime;
use plotters::prelude::*;
use serde_json::{Value, json};

use crate::scenario::{Config, Plan, Scenario};

use super::{Series, color, size_label};

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Sweep {
    Streams { rate: usize },
    Rate { streams: usize },
}

#[derive(Debug)]
struct Line {
    name: String,
    runtime: Runtime,
    points: Vec<Option<(usize, f64)>>,
}

pub(super) fn charts(
    config: &Config,
    plans: &[Plan<'_>],
    series: &[Series<'_>],
) -> Result<Vec<Value>> {
    let mut groups = BTreeMap::new();

    for (index, plan) in plans.iter().enumerate() {
        let Some(scenario) = config.runs.get(plan.run) else {
            continue;
        };

        if scenario.udp_flow().is_none() {
            continue;
        }

        let streams = plan.concurrency;
        let rate = plan.rate_pps;

        // Keep failed levels so adjacent points never bridge a missing measurement.
        let mut add = |sweep, x| {
            let key = (plan.run, plan.payload_bytes, sweep);
            let levels = groups.entry(key).or_insert_with(BTreeMap::new);
            let rows = levels.entry(x).or_insert_with(Vec::new);

            if let Some(row) = series.get(index).filter(|row| row.is_complete()) {
                rows.push((plan, row));
            }
        };

        add(Sweep::Streams { rate }, streams);

        if rate > 0 {
            add(Sweep::Rate { streams }, rate);
        }
    }

    let mut charts = Vec::new();

    for ((run, payload, sweep), levels) in groups {
        if levels.len() < 2 {
            continue;
        }

        let name = match config.runs.get(run) {
            Some(Scenario::UdpSend(_)) => "UDP send",
            Some(Scenario::UdpReceive(_)) => "UDP receive",
            Some(Scenario::UdpBurst(_)) => "UDP burst",
            _ => continue,
        };

        let (axis, fixed) = match sweep {
            Sweep::Streams { rate: 0 } => ("Streams", "unlimited".to_owned()),
            Sweep::Streams { rate } => ("Streams", format!("target {rate} packets/s")),
            Sweep::Rate { streams } => ("Target rate (packets/s)", format!("streams: {streams}")),
        };

        let size = size_label(payload);

        for (column, metric) in [(0, "Sent/s"), (1, "Delivered/s"), (3, "Loss (%)")] {
            let mut lines = Vec::new();

            for runtime in Runtime::ALL {
                let mut points = Vec::with_capacity(levels.len());
                let mut source = None;

                for (&x, rows) in &levels {
                    let row = rows.iter().find(|(plan, _)| plan.runtime == runtime);
                    let point = row.and_then(|&(plan, row)| {
                        let y = row.stats.get(column)?.median;

                        if !y.is_finite() {
                            return None;
                        }

                        source = Some(plan);
                        Some((x, y))
                    });

                    points.push(point);
                }

                if let Some(plan) = source {
                    lines.push(Line {
                        name: super::series(plan)?,
                        runtime,
                        points,
                    });
                }
            }

            let points = lines.iter().flat_map(|line| line.points.iter().flatten());
            let mut min = usize::MAX;
            let mut max = 0;
            let mut peak = 0_f64;

            for &(x, y) in points {
                min = min.min(x);
                max = max.max(x);
                peak = peak.max(y);
            }

            if min >= max {
                continue;
            }

            let title = format!("{name} · {size} · {fixed} · median {metric} vs {axis}");
            let svg = render(&lines, axis, metric, min..max, peak)?;
            charts.push(json!({"title": title, "svg": svg}));
        }
    }

    Ok(charts)
}

fn render(
    lines: &[Line],
    axis: &str,
    metric: &str,
    range: Range<usize>,
    peak: f64,
) -> Result<String> {
    let mut svg = String::new();

    {
        let area = SVGBackend::with_string(&mut svg, (760, 320)).into_drawing_area();
        let (legend, plot) = area.split_vertically(26);
        let text = TextStyle::from(("sans-serif", 13).into_font()).color(&RGBColor(38, 56, 76));
        let top = if peak > 0. { peak * 1.08 } else { 1. };

        let mut chart = ChartBuilder::on(&plot)
            .margin(12)
            .margin_right(40)
            .x_label_area_size(44)
            .y_label_area_size(96)
            .build_cartesian_2d(range, 0_f64..top)?;

        chart
            .configure_mesh()
            .x_desc(axis)
            .y_desc(metric)
            .x_labels(7)
            .y_labels(6)
            .light_line_style(TRANSPARENT)
            .draw()?;

        for (index, line) in lines.iter().enumerate() {
            let fill = color(line.runtime);
            let x = 12 + index as i32 * 106;
            legend.draw(&Circle::new((x, 13), 4, fill.filled()))?;
            legend.draw_text(&line.name, &text, (x + 9, 6))?;

            let segments = line.points.windows(2).filter_map(|pair| match pair {
                [Some(a), Some(b)] => Some(PathElement::new([*a, *b], fill.stroke_width(2))),
                _ => None,
            });

            chart.draw_series(segments)?;

            let dots = line
                .points
                .iter()
                .flatten()
                .map(|&point| Circle::new(point, 4, fill.filled()));

            chart.draw_series(dots)?;
        }

        area.present()?;
    }

    Ok(svg)
}
