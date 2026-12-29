use std::collections::{BTreeMap, BTreeSet};

use plotters::prelude::*;
use plotters::style::text_anchor::{HPos, Pos, VPos};

use super::{Result, Row};

pub fn color(runtime: &str) -> RGBColor {
    match runtime {
        "arctic" | "arctic-uring" => RGBColor(0, 124, 133),
        "arctic-scoped" => RGBColor(61, 147, 55),
        "arctic-btree" => RGBColor(61, 147, 55),
        "arctic-wheel" => RGBColor(26, 69, 120),
        "tokio" => RGBColor(101, 83, 181),
        "tokio-uring" => RGBColor(191, 138, 15),
        "compio" => RGBColor(210, 83, 24),
        "glommio" => RGBColor(186, 53, 117),
        "monoio" => RGBColor(49, 148, 215),
        _ => RGBColor(95, 112, 130),
    }
}

pub fn lines(
    rows: &[Row],
    xs: &BTreeSet<u64>,
    axis: &str,
    value: fn(&Row) -> f64,
) -> Result<String> {
    let mut svg = String::new();
    let mut series = BTreeMap::new();

    for row in rows {
        series
            .entry(&row.runtime)
            .or_insert_with(BTreeMap::new)
            .insert(row.parameter.unwrap(), value(row));
    }

    let log = |n: u64| (n as f64).log10();
    let start = log(*xs.first().unwrap());
    let span = log(*xs.last().unwrap()) - start;
    let x = |n| 64 + ((log(n) - start) * 440. / span).round() as i32;

    // Round the linear Y range outwards to readable grid intervals, including zero.
    let min = rows.iter().map(value).fold(0., f64::min);
    let max = rows.iter().map(value).fold(0., f64::max);
    let raw = if max > min { (max - min) / 5. } else { 1. };
    let magnitude = 10f64.powf(raw.log10().floor());
    let step = (raw / magnitude).ceil() * magnitude;
    let low = (min / step).floor() as i32;
    let high = ((max / step).ceil() as i32).max(low + 1);
    let y = |v: f64| 222 - ((v / step - low as f64) * 202. / (high - low) as f64).round() as i32;

    {
        let area = SVGBackend::with_string(&mut svg, (540, 282)).into_drawing_area();
        let text = TextStyle::from(("sans-serif", 15).into_font()).color(&RGBColor(55, 75, 95));
        let right = text.clone().pos(Pos::new(HPos::Right, VPos::Center));
        let center = text.pos(Pos::new(HPos::Center, VPos::Center));
        let grid = RGBColor(220, 230, 238);

        for &n in xs {
            area.draw(&PathElement::new([(x(n), 20), (x(n), 222)], grid))?;
            area.draw_text(&n.to_string(), &center, (x(n), 239))?;
        }

        area.draw_text(&format!("{axis} · log scale"), &center, (284, 265))?;
        let precision = (-step.log10().floor()).max(0.) as usize;

        for i in low..=high {
            let v = i as f64 * step;

            let line = if i == 0 {
                RGBColor(135, 155, 175)
            } else {
                grid
            };

            area.draw(&PathElement::new([(64, y(v)), (504, y(v))], line))?;
            area.draw_text(&format!("{v:.precision$}"), &right, (55, y(v)))?;
        }

        for (name, points) in series {
            let color = color(name);
            let mut previous = None;

            for &n in xs {
                let Some(&v) = points.get(&n) else {
                    // Don't imply an observation across a missing parameter in a partial run.
                    previous = None;
                    continue;
                };

                let point = (x(n), y(v));

                if let Some(from) = previous {
                    area.draw(&PathElement::new([from, point], color.stroke_width(2)))?;
                }

                area.draw(&Circle::new(point, 4, color.filled()))?;
                previous = Some(point);
            }
        }

        area.present()?;
    }

    Ok(svg)
}

pub fn bars(rows: &[Row], value: fn(&Row) -> f64) -> Result<String> {
    let mut svg = String::new();
    let height = 34 * rows.len() as u32 + 12;
    let min = rows.iter().map(value).fold(0., f64::min);
    let max = rows.iter().map(value).fold(0., f64::max);
    let x = |v: f64| 126 + ((v - min) / (max - min).max(f64::EPSILON) * 292.).round() as i32;

    {
        let area = SVGBackend::with_string(&mut svg, (540, height)).into_drawing_area();
        let label = TextStyle::from(("sans-serif", 15).into_font()).color(&RGBColor(33, 51, 71));
        let right = label.clone().pos(Pos::new(HPos::Right, VPos::Center));
        let left = label.pos(Pos::new(HPos::Left, VPos::Center));

        for (i, row) in rows.iter().enumerate() {
            let y = i as i32 * 34 + 23;
            let v = value(row);

            let color = color(&row.runtime);

            area.draw_text(&row.runtime, &left, (0, y))?;

            area.draw(&Rectangle::new(
                [(126, y - 9), (418, y + 9)],
                RGBColor(237, 242, 247).filled(),
            ))?;

            area.draw(&Rectangle::new(
                [(x(0.), y - 9), (x(v), y + 9)],
                color.filled(),
            ))?;

            let label = if v != 0. && v.abs() < 0.001 {
                format!("{v:.2e}")
            } else if v.abs() < 1. {
                format!("{v:.4}")
            } else {
                format!("{v:.2}")
            };

            area.draw_text(&label, &right, (536, y))?;
        }

        area.draw(&PathElement::new(
            [(x(0.), 3), (x(0.), height as i32 - 3)],
            RGBColor(164, 180, 195),
        ))?;

        area.present()?;
    }

    Ok(svg)
}
