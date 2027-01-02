use std::fs;
use std::io;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use common::proto::{Command, Event};
use common::sockets;
use futures_channel::oneshot;
use nix::time::{ClockId, clock_gettime};
use serde_json::{Value, json};

use crate::emit;

pub fn bound(protocol: i32) -> Value {
    // Runtime wrappers do not all expose their listener fd. Before READY there is at least one
    // benchmark socket. Sample one representative descriptor. Ignore unrelated executor descriptors.
    let Ok(entries) = fs::read_dir("/proc/self/fd") else {
        return Value::Null;
    };

    let descriptors = entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse().ok());

    for fd in descriptors {
        if let Some(sample) = sockets::sample_bound(fd, protocol) {
            return sample;
        }
    }

    Value::Null
}

pub fn process_cpu() -> Result<Duration> {
    Ok(clock_gettime(ClockId::CLOCK_PROCESS_CPUTIME_ID)?.into())
}

fn command() -> Result<Command> {
    let mut line = String::new();

    if io::stdin().read_line(&mut line)? == 0 {
        return Ok(Command::Stop);
    }

    Ok(serde_json::from_str(&line)?)
}

fn idle_metrics() -> Result<Value> {
    let start = Instant::now();
    let cpu = process_cpu()?;
    emit(Event::Ready)?;

    ensure!(
        matches!(command()?, Command::StopIdle),
        "expected stop_idle"
    );

    let consumed = process_cpu()?.saturating_sub(cpu);
    let elapsed = start.elapsed().as_secs_f64();

    // Sample memory while all sockets are still idle, outside the CPU interval.
    let rollup = fs::read_to_string("/proc/self/smaps_rollup")?;

    let rss_kib: u64 = rollup
        .lines()
        .find_map(|line| line.strip_prefix("Rss:"))
        .and_then(|rss| rss.split_whitespace().next())
        .context("missing process RSS")?
        .parse()?;

    Ok(json!({
        "idle_s": elapsed,
        "idle_cpu_percent": consumed.as_secs_f64() * 100. / elapsed,
        "rss_kib": rss_kib,
    }))
}

fn listen<T: Send + 'static>(
    read: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<impl Future<Output = Result<T>>> {
    let (tx, rx) = oneshot::channel();

    thread::Builder::new().spawn(move || {
        let _ = tx.send(read());
    })?;

    emit(Event::Ready)?;
    Ok(async { rx.await? })
}

pub fn ready() -> Result<impl Future<Output = Result<()>>> {
    listen(|| {
        ensure!(matches!(command()?, Command::Stop), "expected stop");
        Ok(())
    })
}

pub fn tcp_ready() -> Result<impl Future<Output = Result<Value>>> {
    listen(|| {
        let mut next = command()?;
        let mut report = json!({});

        if matches!(next, Command::StartIdle) {
            report = idle_metrics()?;
            emit(Event::Ready)?;
            next = command()?;
        }

        ensure!(matches!(next, Command::Stop), "expected stop");
        Ok(report)
    })
}
