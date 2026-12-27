use std::fs;
use std::process::Command;
use std::time::SystemTime;

use serde_json::{Value, json};

fn command(program: &str, args: &[&str]) -> String {
    Command::new(program)
        .args(args)
        .env("LC_ALL", "C")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

pub fn date(time: SystemTime) -> String {
    let secs = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    command("date", &["-u", "-d", &format!("@{secs}"), "+%F %R"])
}

pub fn info() -> Vec<Value> {
    let cpu = command("lscpu", &[]);

    let models: Vec<_> = cpu
        .lines()
        .filter_map(|l| l.strip_prefix("Model name:"))
        .map(str::trim)
        .collect();

    let mem = fs::read_to_string("/proc/meminfo").unwrap_or_default();

    let ram = mem
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))
        .and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok())
        .map(|kib| format!("{:.1} GiB", kib / 1048576.))
        .unwrap_or_default();

    let os = fs::read_to_string("/etc/os-release").unwrap_or_default();

    let distro = os
        .lines()
        .find_map(|l| l.strip_prefix("PRETTY_NAME="))
        .unwrap_or_default()
        .trim_matches('"');

    let cores = std::thread::available_parallelism()
        .map(|n| n.to_string())
        .unwrap_or_default();

    [
        ("CPU", models.join(" / ")),
        ("Available CPUs", cores),
        ("Memory", ram),
        ("System", distro.into()),
        ("Kernel", command("uname", &["-srm"])),
        ("Compiler", command("rustc", &["-V"])),
        ("Generated UTC", date(SystemTime::now())),
    ]
    .into_iter()
    .filter(|(_, v)| !v.is_empty())
    .map(|(name, value)| json!({"name":name,"value":value}))
    .collect()
}
