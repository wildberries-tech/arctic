//! Periodic timer waits followed by a timeout of a pending future.

use std::time::{Duration, Instant};

use arctic_rt::Result;
use arctic_rt::time::{TimeoutExt, Timer};

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let period_ms: u64 = args.next().unwrap_or_else(|| "200".into()).parse()?;
    let count: u32 = args.next().unwrap_or_else(|| "3".into()).parse()?;
    if period_ms == 0 || args.next().is_some() {
        return Err("usage: tick [positive-period-ms] [count]".into());
    }

    arctic_rt::block_on(tick(Duration::from_millis(period_ms), count))
        .map_err(|error| error.into_error())?
        .map_err(|error| error.into_error())?;
    Ok(())
}

async fn tick(period: Duration, count: u32) -> Result<()> {
    let started = Instant::now();
    for tick in 1..=count {
        Timer::after(period)?.await?;
        println!("tick {tick}: {} ms elapsed", started.elapsed().as_millis());
    }

    let result = std::future::pending::<()>().timeout(period)?.await;
    if result.is_none() {
        println!("The pending future timed out");
    }
    Ok(())
}
