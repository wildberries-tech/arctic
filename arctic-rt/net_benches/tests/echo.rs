//! Substitute native binaries and local pipes for Cargo and SSH. All TCP and UDP traffic is real.

#![cfg(feature = "workers")]

use std::collections::BTreeSet;
use std::fs::{self, Permissions};
use std::net::{TcpListener, UdpSocket};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result};
use serde_json::Value;

fn check_cleanup(uploads: &str) -> Result<usize> {
    let mut directories = BTreeSet::new();

    for file in uploads.lines() {
        let directory = Path::new(file)
            .parent()
            .context("missing deployment path")?;

        assert!(!directory.exists(), "leaked {}", directory.display());
        directories.insert(directory);
    }

    Ok(directories.len())
}

#[test]
fn loopback_run() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("net-benches-test-{}", std::process::id()));
    fs::create_dir(&dir)?;

    let scripts = [
        (
            "cargo",
            r#"#!/bin/sh
printf '{"target":{"name":"tcp-echo-server"},"executable":"%s"}\n' "$SERVER"
printf '{"target":{"name":"tcp-echo-loadgen"},"executable":"%s"}\n' "$LOADGEN"
printf '{"target":{"name":"tcp-upstream"},"executable":"%s"}\n' "$UPSTREAM"
printf '{"target":{"name":"tcp-churn-loadgen"},"executable":"%s"}\n' "$CHURN"
printf '{"target":{"name":"tcp-idle-loadgen"},"executable":"%s"}\n' "$IDLE"
printf '{"target":{"name":"udp-echo-loadgen"},"executable":"%s"}\n' "$UDP_LOADGEN"
printf '{"target":{"name":"udp-echo-server"},"executable":"%s"}\n' "$UDP_SERVER"
printf '{"target":{"name":"udp-flow-loadgen"},"executable":"%s"}\n' "$FLOW_LOADGEN"
printf '{"target":{"name":"udp-flow-server"},"executable":"%s"}\n' "$FLOW_SERVER"
printf '{"target":{"name":"bench-info"},"executable":"%s"}\n' "$INFO"
printf '{"target":{"name":"tcp-send-server"},"executable":"%s"}\n' "$SEND_SERVER"
printf '{"target":{"name":"tcp-send-loadgen"},"executable":"%s"}\n' "$SEND_LOADGEN"
printf '{"target":{"name":"multishot-server"},"executable":"%s"}\n' "$MULTI"
printf '{"target":{"name":"tcp-buffer-server"},"executable":"%s"}\n' "$BUFFERS"
"#,
        ),
        (
            "chmod",
            r#"#!/bin/sh
printf '%s/%s\n' "$PWD" "$2" >> "$UPLOADS"
if [ "$2" = "$FAIL_UPLOAD" ]; then exit 1; fi
exec /bin/chmod "$@"
"#,
        ),
        (
            "ssh",
            r#"#!/bin/sh
test "$1" = -S || exit 1
socket=$2
mode=$3
while [ "$#" -gt 2 ]; do shift; done
case "$mode" in
    -oControlMaster=yes) echo "$1" > "$socket" || exit 1 ;;
    -oControlMaster=no) grep -Fxq -- "$1" "$socket" || exit 1 ;;
    *) exit 1 ;;
esac
shift
# Drop one channel while the server is already running.
case "$1" in
    */tcp-echo-loadgen\ *)
        if [ -n "$OUTAGE" ]; then
            for attempt in 1 2 3 4; do
                if mkdir "$PWD/down-$attempt" 2>/dev/null; then exit 255; fi
            done
            if mkdir "$PWD/worker-error" 2>/dev/null; then exit 1; fi
        elif mkdir "$PWD/disconnected" 2>/dev/null; then
            exit 255
        fi ;;
esac
# Do not let the test shell mask a dependency on a POSIX login shell.
case "$1" in
    'sh -c '*) exec sh -c "$1" ;;
    *) exit 1 ;;
esac
"#,
        ),
    ];

    for (name, script) in scripts {
        let file = dir.join(name);
        fs::write(&file, script)?;
        fs::set_permissions(file, Permissions::from_mode(0o700))?;
    }

    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();

    let backend = TcpListener::bind("127.0.0.2:0")?.local_addr()?.port();

    let mut config: toml::Table = toml::from_str(include_str!("../example.toml"))?;
    config["measurement"]["repetitions"] = 2.into();
    config["measurement"]["warmup_ms"] = 5.into();
    config["measurement"]["loadgen_threads"] = 2.into();
    config["machines"]["server"]["ip"] = "127.0.0.1".into();
    config["machines"]["loadgen"]["ip"] = "127.0.0.3".into();
    config["machines"]["upstream"]["ip"] = "127.0.0.2".into();

    for name in ["tcp_echo", "tcp_streaming", "tcp_proxy"] {
        let scenario = &mut config["scenarios"][name];
        scenario["port"] = i64::from(port).into();
        scenario["connections"] = 8.into();
        scenario["requests_per_connection"] = 10.into();
    }

    for name in ["tcp_connection_churn", "tcp_abrupt"] {
        let churn = &mut config["scenarios"][name];
        churn["port"] = i64::from(port).into();
        churn["connections"] = 8.into();
        churn["cycles_per_client"] = 10.into();
    }

    let half_close = &mut config["scenarios"]["tcp_half_close"];
    half_close["port"] = i64::from(port).into();
    half_close["connections"] = 2.into();
    half_close["cycles_per_client"] = 3.into();
    config["scenarios"]["tcp_proxy"]["half_close_cycles_per_client"] = 3.into();
    config["scenarios"]["tcp_proxy"]["connections"] = 2.into();

    config["scenarios"]["tcp_proxy"]
        .as_table_mut()
        .context("missing proxy settings")?
        .insert("upstream_threads".into(), 1.into());

    config["scenarios"]["tcp_proxy"]["upstream_port"] = i64::from(backend).into();

    let idle = &mut config["scenarios"]["tcp_idle"];
    idle["port"] = i64::from(port).into();
    idle["connections"] = 32.into();
    idle["idle_ms"] = 50.into();

    let udp_port = UdpSocket::bind("127.0.0.1:0")?.local_addr()?.port();
    let udp = &mut config["scenarios"]["udp_echo"];
    udp["port"] = i64::from(udp_port).into();
    udp["clients"] = 8.into();
    udp["requests_per_client"] = 10.into();
    udp["timeout_ms"] = 1000.into();

    config["scenarios"]["udp_burst"]["burst_size"] = 8.into();
    config["scenarios"]["udp_burst"]["gap_us"] = 2000.into();

    for name in ["udp_send", "udp_receive", "udp_burst"] {
        let flow = &mut config["scenarios"][name];
        flow["port"] = i64::from(udp_port).into();
        flow["datagrams"] = 32.into();
        flow["streams"] = 3.into();
        flow["rates_pps"] = 1000.into();
        flow["drain_ms"] = 25.into();
    }

    let send = &mut config["scenarios"]["send_zc"];
    send["enabled"] = true.into();
    send["port"] = i64::from(port).into();
    send["connections"] = 2.into();
    send["bytes_per_connection"] = 262144.into();
    send["payload_bytes"] = vec![4096, 131072].into();

    let tcp = &mut config["scenarios"]["tcp_recv_multi"];
    tcp["enabled"] = true.into();
    tcp["port"] = i64::from(port).into();
    tcp["connections"] = 2.into();
    tcp["requests_per_connection"] = 256.into();
    tcp["payload_bytes"] = 4096.into();

    let udp = &mut config["scenarios"]["udp_recv_multi"];
    udp["enabled"] = true.into();
    udp["port"] = i64::from(udp_port).into();
    udp["clients"] = 1.into();
    udp["requests_per_client"] = 64.into();
    udp["payload_bytes"] = 1200.into();
    udp["timeout_ms"] = 1000.into();

    let buffers = &mut config["scenarios"]["tcp_provided_buffers"];
    buffers["enabled"] = true.into();
    buffers["port"] = i64::from(port).into();
    buffers["connections"] = 2.into();
    buffers["requests_per_connection"] = 32.into();
    buffers["buffer_bytes"] = 4096.into();
    buffers["payload_bytes"] = vec![64, 1200].into();

    let mut fixed = buffers.clone();
    fixed["connections"] = vec![2, 1].into();
    fixed["payload_bytes"] = vec![1200, 4096].into();
    config["scenarios"]["tcp_fixed_buffers"] = fixed;

    let mut shared = config.clone();
    shared["machines"]["upstream"]["ssh"] = config["machines"]["loadgen"]["ssh"].clone();
    fs::write(dir.join("test.toml"), toml::to_string(&shared)?)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_net-benches"));

    command
        .current_dir(&dir)
        .env("PATH", format!("{}:/usr/bin:/bin", dir.display()))
        .env("SERVER", env!("CARGO_BIN_EXE_tcp-echo-server"))
        .env("LOADGEN", env!("CARGO_BIN_EXE_tcp-echo-loadgen"))
        .env("UPSTREAM", env!("CARGO_BIN_EXE_tcp-upstream"))
        .env("CHURN", env!("CARGO_BIN_EXE_tcp-churn-loadgen"))
        .env("IDLE", env!("CARGO_BIN_EXE_tcp-idle-loadgen"))
        .env("UDP_LOADGEN", env!("CARGO_BIN_EXE_udp-echo-loadgen"))
        .env("UDP_SERVER", env!("CARGO_BIN_EXE_udp-echo-server"))
        .env("FLOW_LOADGEN", env!("CARGO_BIN_EXE_udp-flow-loadgen"))
        .env("FLOW_SERVER", env!("CARGO_BIN_EXE_udp-flow-server"))
        .env("INFO", env!("CARGO_BIN_EXE_bench-info"))
        .env("SEND_SERVER", env!("CARGO_BIN_EXE_tcp-send-server"))
        .env("SEND_LOADGEN", env!("CARGO_BIN_EXE_tcp-send-loadgen"))
        .env("MULTI", env!("CARGO_BIN_EXE_multishot-server"))
        .env("BUFFERS", env!("CARGO_BIN_EXE_tcp-buffer-server"))
        .args(["test.toml", "reports"]);

    let failed = command
        .env("UPLOADS", dir.join("failed-uploads"))
        .env("FAIL_UPLOAD", "tcp-echo-server")
        .output()?;

    assert!(!failed.status.success());
    assert!(!dir.join("reports").exists());
    let failed_uploads = fs::read_to_string(dir.join("failed-uploads"))?;
    assert!(failed_uploads.contains("/tcp-echo-server"));
    assert!(failed_uploads.contains("/tcp-upstream"));
    assert_eq!(failed_uploads.matches("/bench-info\n").count(), 2);
    let directories = check_cleanup(&failed_uploads)?;
    assert_eq!(directories, 2);

    fs::write(dir.join("test.toml"), toml::to_string(&config)?)?;

    let output = command
        .env("UPLOADS", dir.join("uploads"))
        .env_remove("FAIL_UPLOAD")
        .output()?;

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");

    let uploads = fs::read_to_string(dir.join("uploads"))?;
    let directories = check_cleanup(&uploads)?;
    assert_eq!(directories, 4);
    assert_eq!(uploads.matches("/bench-info\n").count(), 4);
    assert_eq!(uploads.matches("/tcp-echo-loadgen\n").count(), 2);
    assert_eq!(uploads.matches("/tcp-upstream\n").count(), 1);
    assert_eq!(uploads.matches("/tcp-echo-server\n").count(), 1);

    let reports = fs::read_dir(dir.join("reports"))?
        .next()
        .context("missing run directory")??
        .path();

    let html = fs::read_to_string(reports.join("index.html"))?;

    for label in [
        "Test environment",
        "rustc ",
        "Kernel release",
        "CPU model",
        "RAM",
        "Interface",
        "net.ipv4.tcp_congestion_control",
        "net.ipv4.udp_rmem_min",
        "SO_RCVBUF=",
        "SO_LINGER",
        "TCP listener",
        "UDP socket",
        "upstream",
    ] {
        assert!(html.contains(label), "missing environment field {label}");
    }

    assert!(!html.contains("bench@"));
    assert_eq!(html.matches("<svg").count(), 143);
    assert!(html.contains("P99.9 RTT"));
    assert!(html.contains("001-r02.json"));
    assert!(html.contains("2/2 successful"));
    let stats: Value = serde_json::from_slice(&fs::read(reports.join("index.stats.json"))?)?;
    assert_eq!(stats[0]["successful"], 2);
    assert_eq!(stats[0]["warmup_ms"], 5);
    assert!(html.contains("Warm-up per run: 5 ms"));
    assert!(html.contains("Tokio load generator (2 worker threads)"));
    let second: Value = serde_json::from_slice(&fs::read(reports.join("001-r02.json"))?)?;
    assert_eq!(second["repetition"], 2);
    assert_eq!(second["warmup_ms"], 5);
    assert_eq!(second["reports"][0]["metrics"]["loadgen_threads"], 2);
    let blocks = second["reports"][0]["metrics"]["warmup_blocks"].as_u64();
    assert!(blocks.is_some_and(|n| n > 0));
    assert_eq!(second["execution_order"], 14);
    let first: Value = serde_json::from_slice(&fs::read(reports.join("001.json"))?)?;
    assert_eq!(first["ssh_retries"], 1);
    assert_eq!(second["ssh_retries"], 0);

    let rate = |v: &Value| {
        v["reports"][0]["metrics"]["requests_per_s"]
            .as_f64()
            .context("missing rate")
    };

    let expected = (rate(&first)? + rate(&second)?) / 2.;

    let median = stats[0]["metrics"]["Requests/s ↑"]["median"]
        .as_f64()
        .context("missing median")?;

    assert!((median - expected).abs() < 1e-6);
    assert_eq!(html.matches("<section id=\"scenario-").count(), 30);
    assert_eq!(html.matches("background:hsl(").count(), 210);

    for index in 1..=30 {
        let link = format!("href=\"#scenario-{index}\"");
        let target = format!("id=\"scenario-{index}\"");
        assert_eq!(html.matches(&link).count(), 1);
        assert_eq!(html.matches(&target).count(), 1);
    }

    let (_, details) = html
        .split_once("id=\"environment\"")
        .context("missing environment")?;

    assert_eq!(details.matches("UDP burst").count(), 3);
    assert!(html.contains("Complete bursts (%)"));
    assert!(html.contains("4 bursts × 8 datagrams"));
    assert_eq!(details.matches("UDP send").count(), 3);
    assert_eq!(details.matches("UDP receive").count(), 3);
    assert!(html.contains("Delivered MiB/s"));
    assert_eq!(details.matches("UDP echo").count(), 3);
    assert!(html.contains("Loss (%)"));
    assert!(html.contains("TCP abrupt connections"));
    assert!(html.contains("Resets/s"));
    assert!(html.contains("TCP idle"));
    assert!(html.contains("Idle CPU"));
    assert!(html.contains("Server RSS"));
    assert!(html.contains("P99 wake RTT"));
    assert_eq!(details.matches("TCP half-close").count(), 3);
    assert!(html.contains("TCP proxy / half_close"));
    assert!(html.contains("Tokio upstream (worker threads: 1)"));
    assert!(html.contains("Mean TTFB"));
    assert!(html.contains("TCP connection churn"));
    assert!(html.contains("Connections/s"));
    assert_eq!(details.matches("TCP streaming").count(), 3);
    assert!(html.contains("Upload MiB/s"));
    assert!(html.contains("Receiver delay per chunk"));

    for i in 0..21 {
        let file = format!("{:03}.json", i + 1);
        let saved = fs::read(reports.join(&file))?;
        let report: Value = serde_json::from_slice(&saved)?;
        let expected_size = [4096, 8192, 16384][i / 7];
        assert!(html.contains(&file));
        assert_eq!(report["driver_parameters"]["payload_bytes"], expected_size);
        let context = &report["context"];
        let machines = &context["machines"];
        let server = &machines["server"];

        let version = report["runtime_version"]
            .as_str()
            .context("missing runtime version")?;

        let name = report["runtime"].as_str().context("missing runtime")?;
        let label = format!(">{name}</a></th><td>{version}</td>");
        assert!(html.contains(&label));

        let rustc = context["build"]["rustc"]
            .as_str()
            .context("missing rustc")?;

        assert!(rustc.starts_with("rustc "));
        assert_eq!(server["network"]["Interface"], "lo");
        assert!(server["network"]["lo GRO"].is_string());
        assert!(server["system"]["Kernel release"].is_string());
        assert!(server["sysctls"]["net.ipv4.tcp_rmem"].is_string());
        assert!(server["sysctls"].get("net.ipv4.udp_mem").is_none());
        assert!(machines.get("upstream").is_none());
        assert!(!context.to_string().contains("bench@"));

        let client = &report["reports"][0]["metrics"]["socket"];
        let listener = &report["reports"][1]["metrics"]["socket"];
        assert_eq!(client["TCP_NODELAY"], 1);
        assert_eq!(listener["sample"], "TCP listener");
        assert!(listener["SO_RCVBUF"].is_number());
        assert_eq!(report["reports"][0]["metrics"]["requests"], 80);
        assert_eq!(report["reports"][1]["metrics"]["accepted"], 8);
    }

    for i in 0..21 {
        let file = format!("{:03}.json", i + 22);
        let saved = fs::read(reports.join(&file))?;
        let report: Value = serde_json::from_slice(&saved)?;
        let bytes = 8 * 10 * [4096, 8192, 16384][i / 7];
        let roles = report["reports"].as_array().context("missing roles")?;
        let metrics = &roles[0]["metrics"];
        assert_eq!(report["run"]["scenario"], "tcp_streaming");
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[1]["metrics"]["accepted"], 8);
        assert_eq!(metrics["uploaded_bytes"], bytes);
        assert_eq!(metrics["downloaded_bytes"], bytes);
        assert!(metrics.get("mean_rtt_us").is_none());
        assert!(html.contains(&file));
    }

    let bytes = 2 * 10 * 16384;

    let cases = [
        ("small_packets", 64, None),
        ("large_packets", 65536, None),
        ("full_duplex", 16384, Some((bytes, bytes))),
        ("slow_client", 16384, Some((0, bytes))),
        ("slow_upstream", 16384, Some((bytes, 0))),
    ];

    for i in 0..35 {
        let file = format!("{:03}.json", i + 43);
        let saved = fs::read(reports.join(&file))?;
        let report: Value = serde_json::from_slice(&saved)?;
        let (profile, size, transfer) = cases[i / 7];
        let rows = &report["reports"];
        let metrics = &rows[0]["metrics"];
        let upstream = &report["context"]["machines"]["upstream"];
        assert_eq!(upstream["network"]["Interface"], "lo");
        assert_eq!(upstream["worker"], "tcp-upstream");
        assert_eq!(upstream["parameters"]["upstream_threads"], 1);
        assert_eq!(rows[2]["metrics"]["upstream_threads"], 1);
        assert_eq!(report["proxy_profile"], profile);
        assert_eq!(report["driver_parameters"]["payload_bytes"], size);
        assert_eq!(rows[1]["metrics"]["accepted"], 2);
        assert_eq!(rows[2]["role"], "upstream");
        assert_eq!(rows[2]["metrics"]["accepted"], 2);
        assert!(html.contains(&file));
        assert!(html.contains(profile));

        if let Some((upload, download)) = transfer {
            assert_eq!(metrics["uploaded_bytes"], upload);
            assert_eq!(metrics["downloaded_bytes"], download);
        } else {
            assert_eq!(metrics["requests"], 20);
        }
    }

    for i in 85..=91 {
        let file = format!("{i:03}.json");
        let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;

        let roles = report["reports"]
            .as_array()
            .context("missing churn roles")?;

        let metrics = &roles[0]["metrics"];
        assert_eq!(report["run"]["scenario"], "tcp_connection_churn");
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[1]["metrics"]["accepted"], 80);
        assert_eq!(metrics["completed_connections"], 80);

        let rate = metrics["connections_per_s"]
            .as_f64()
            .context("missing connection rate")?;

        assert!(rate > 0.0);
        assert!(html.contains(&file));
    }

    let cases = [
        (78, 65536, 3),
        (92, 4096, 2),
        (99, 65536, 2),
        (106, 1048576, 2),
    ];

    for (first, size, role_count) in cases {
        for i in first..first + 7 {
            let file = format!("{i:03}.json");
            let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;

            let roles = report["reports"]
                .as_array()
                .context("missing half-close roles")?;

            let metrics = &roles[0]["metrics"];
            assert_eq!(roles.len(), role_count);
            assert_eq!(report["driver_parameters"]["response_bytes"], size);
            assert_eq!(metrics["completed_connections"], 6);
            assert_eq!(metrics["errors"], 0);
            assert_eq!(metrics["incomplete_responses"], 0);
            assert!(metrics["mean_ttfb_us"].as_f64().is_some_and(|v| v > 0.));
            assert!(html.contains(&file));

            for service in &roles[1..] {
                assert_eq!(service["metrics"]["accepted"], 6);
            }
        }
    }

    for i in 113..=119 {
        let file = format!("{i:03}.json");
        let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;
        let roles = report["reports"].as_array().context("missing idle roles")?;
        let driver = &roles[0]["metrics"];
        let server = &roles[1]["metrics"];
        assert_eq!(report["run"]["scenario"], "tcp_idle");
        assert_eq!(roles.len(), 2);
        assert_eq!(driver["verified_connections"], 32);
        assert_eq!(server["accepted"], 32);
        assert!(driver["mean_wake_us"].as_f64().is_some_and(|v| v > 0.));
        assert!(driver["p99_wake_us"].as_f64().is_some_and(|v| v > 0.));
        assert!(server["idle_s"].as_f64().is_some_and(|v| v >= 0.05));
        assert!(server["idle_cpu_percent"].as_f64().is_some_and(|v| v >= 0.));
        assert!(server["rss_kib"].as_u64().is_some_and(|v| v > 0));
        assert!(html.contains(&file));
    }

    for i in 120..=126 {
        let file = format!("{i:03}.json");
        let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;

        let roles = report["reports"]
            .as_array()
            .context("missing abrupt roles")?;

        assert_eq!(report["run"]["scenario"], "tcp_abrupt");
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[0]["metrics"]["completed_connections"], 80);
        assert_eq!(roles[1]["metrics"]["accepted"], 80);
        assert_eq!(roles[1]["metrics"]["resets"], 80);

        let warmup = roles[0]["metrics"]["warmup_connections"]
            .as_u64()
            .context("missing warmup")?;

        assert!(warmup > 0);
        assert_eq!(roles[1]["metrics"]["total_resets"], 80 + warmup);
        assert!(html.contains(&file));
    }

    for i in 0..21 {
        let file = format!("{:03}.json", 127 + i);
        let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;
        let roles = report["reports"].as_array().context("missing UDP roles")?;
        let driver = &roles[0]["metrics"];
        let size = [64, 512, 1200][i / 7];
        let sysctls = &report["context"]["machines"]["server"]["sysctls"];
        assert!(sysctls["net.ipv4.udp_rmem_min"].is_string());
        assert!(sysctls.get("net.ipv4.tcp_rmem").is_none());
        assert_eq!(roles[1]["metrics"]["socket"]["sample"], "UDP socket");
        assert_eq!(report["run"]["scenario"], "udp_echo");
        assert_eq!(report["driver_parameters"]["payload_bytes"], size);
        assert_eq!(roles.len(), 2);
        assert_eq!(driver["sent"], 80);
        assert!(driver["warmup_sent"].as_u64().is_some_and(|n| n > 0));
        assert_eq!(driver["replies"], 80);
        assert_eq!(driver["lost"], 0);
        assert_eq!(roles[1]["metrics"]["echoed"], 80);
        assert!(html.contains(&file));
    }

    let flows = [
        (148, "udp_send", "server", "loadgen"),
        (169, "udp_receive", "loadgen", "server"),
        (190, "udp_burst", "loadgen", "server"),
    ];

    for (first, scenario, source, destination) in flows {
        let first_path = reports.join(format!("{first:03}.json"));
        let second_path = reports.join(format!("{first:03}-r02.json"));
        let a: Value = serde_json::from_slice(&fs::read(first_path)?)?;
        let b: Value = serde_json::from_slice(&fs::read(second_path)?)?;
        assert_ne!(a["driver_parameters"]["tag"], b["driver_parameters"]["tag"]);

        for i in 0..21 {
            let file = format!("{:03}.json", first + i);
            let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;

            let roles = report["reports"]
                .as_array()
                .context("missing UDP flow roles")?;

            let size = [64, 512, 1200][i / 7];
            assert_eq!(report["run"]["scenario"], scenario);
            assert_eq!(report["driver_parameters"]["payload_bytes"], size);
            assert_eq!(roles.len(), 2);
            assert_eq!(roles[0]["role"], source);
            assert!(roles[0]["metrics"]["socket"]["SO_SNDBUF"].is_number());
            assert!(roles[1]["metrics"]["socket"]["SO_RCVBUF"].is_number());
            assert_eq!(roles[1]["role"], destination);
            assert_eq!(roles[0]["metrics"]["sent"], 32);
            assert_eq!(report["run"]["streams"], 3);
            let machines = &report["context"]["machines"];
            assert_eq!(machines["loadgen"]["parameters"]["loadgen_threads"], 2);

            assert!(
                machines["server"]["parameters"]
                    .get("loadgen_threads")
                    .is_none()
            );

            assert_eq!(report["run"]["rate_pps"], 1000);

            let duration = roles[0]["metrics"]["send_s"]
                .as_f64()
                .context("missing UDP duration")?;
            assert!(duration >= 0.032);
            let warmup = roles[0]["metrics"]["warmup_sent"].as_u64();
            assert!(warmup.is_some_and(|n| n > 0));
            assert_eq!(roles[1]["metrics"]["received"], 32);
            let allocation = &roles[0]["metrics"]["sent_per_stream"];
            assert_eq!(roles[1]["metrics"]["received_per_stream"], *allocation);
            assert_eq!(roles[1]["metrics"]["duplicates"], 0);
            assert_eq!(report["summary"]["loss_percent"], 0.);
            assert!(html.contains(&file));
        }
    }

    for i in 190..=210 {
        let file = format!("{i:03}.json");
        let report: Value = serde_json::from_slice(&fs::read(reports.join(file))?)?;
        let roles = &report["reports"];

        let duration = roles[0]["metrics"]["send_s"]
            .as_f64()
            .context("missing send duration")?;

        assert!(duration >= 0.006);
        assert_eq!(roles[1]["metrics"]["complete_bursts"], 4);
        assert_eq!(report["summary"]["complete_bursts_percent"], 100.);
    }

    let features = fs::read_to_string(reports.join("io-uring.html"))?;
    assert!(!html.contains("send_zc"));
    assert!(!features.contains("UDP burst"));
    assert!(!features.contains("id=\"summary\""));
    assert!(!features.contains("href=\"#summary\""));
    assert!(html.contains("id=\"summary\""));
    assert!(features.contains("Kernel · UDP"));
    assert!(!html.contains("recv_multi"));
    assert_eq!(features.matches("recv_multi relative to recv").count(), 2);
    assert!(!features.contains("Runtime · tokio"));
    assert!(features.contains("Runtime · arctic-rt"));
    assert_eq!(features.matches("send_zc relative to send").count(), 2);
    assert_eq!(features.matches("<svg").count(), 60);
    assert!(features.contains("230-r02.json"));
    assert!(features.contains("TCP fixed buffers · 4 KiB · concurrency 1"));
    assert!(features.contains("TCP fixed buffers · 4 KiB · concurrency 2"));
    assert_eq!(features.matches("fixed relative to plain").count(), 4);

    let stats: Vec<Value> =
        serde_json::from_slice(&fs::read(reports.join("io-uring.stats.json"))?)?;

    assert_eq!(stats.len(), 20);
    assert_eq!(stats[12]["concurrency"], 2);
    assert_eq!(stats[16]["concurrency"], 1);
    assert!(!html.contains("TCP fixed buffers"));
    assert!(!features.contains("incremental relative to"));
    assert_eq!(features.matches("provided relative to plain").count(), 2);
    assert!(!html.contains("TCP receive buffers"));

    for (index, mode) in ["send", "send_zc", "send", "send_zc"].iter().enumerate() {
        let file = format!("{}.json", 211 + index);
        let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;
        assert!(features.contains(&file));
        assert!(!html.contains(&file));
        assert_eq!(report["runtime"], "arctic");
        assert_eq!(report["send_mode"], *mode);
        let warmup = &report["reports"][0]["metrics"]["warmup_bytes"];
        assert!(warmup.as_u64().is_some_and(|n| n > 0));
        assert_eq!(report["reports"][1]["metrics"]["warmup_bytes"], *warmup);
        assert_eq!(report["reports"][0]["metrics"]["received_bytes"], 524288);
        assert_eq!(report["reports"][1]["metrics"]["sent_bytes"], 524288);
        assert!(report["summary"]["delivered_mib_per_s"].is_number());
        assert!(report["summary"]["cpu_ms_per_gib"].is_number());
    }

    let pairs = [
        (215, "tcp_recv_multi", "recv", "recv_multi"),
        (217, "udp_recv_multi", "recv", "recv_multi"),
    ];

    for (first, scenario, single, multi) in pairs {
        for (index, operation) in [(first, single), (first + 1, multi)] {
            let file = format!("{index}.json");
            let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;
            let server = &report["reports"][1]["metrics"];
            assert!(features.contains(&file));
            assert!(!html.contains(&file));
            assert_eq!(report["runtime"], "arctic");
            assert_eq!(report["operation"], operation);
            assert_eq!(report["run"]["scenario"], scenario);
            assert!(server["submissions"].as_u64().is_some_and(|n| n > 0));

            if scenario == "udp_recv_multi" {
                assert_eq!(server["results"], 64);
            } else {
                assert!(server["results"].as_u64().is_some_and(|n| n >= 512));
            }
        }
    }

    let comparisons = [
        (219, 64, "provided", 2u64),
        (221, 1200, "provided", 2),
        (223, 1200, "fixed", 2),
        (225, 4096, "fixed", 2),
        (227, 1200, "fixed", 1),
        (229, 4096, "fixed", 1),
    ];

    for (first, size, candidate, level) in comparisons {
        for (i, mode) in ["plain", candidate].iter().enumerate() {
            let file = format!("{}.json", first + i);
            let report: Value = serde_json::from_slice(&fs::read(reports.join(&file))?)?;
            let server = &report["reports"][1]["metrics"];
            assert!(features.contains(&file));
            assert_eq!(report["operation"], *mode);

            assert_eq!(
                report["run"]["scenario"],
                format!("tcp_{candidate}_buffers")
            );

            assert_eq!(report["concurrency"], level);
            assert_eq!(report["run"]["connections"], level);
            assert_eq!(server["received_bytes"], level * 32 * size);
            let reads = server["results"].as_u64().context("missing read count")?;

            let retries = server["buffer_exhaustions"]
                .as_u64()
                .context("missing retry count")?;

            assert!(reads >= level * 32);
            assert_eq!(server["submissions"], reads + retries + level);
        }
    }

    // Exhaust the transport retries, then fail a worker normally, then recover.
    fs::rename(dir.join("reports"), dir.join("complete"))?;
    let mut short = config.clone();
    short["measurement"]["repetitions"] = 3.into();
    let mut echo = config["scenarios"]["tcp_echo"].clone();
    echo["runtimes"] = vec!["tokio"].into();
    echo["payload_bytes"] = 4096.into();
    short["scenarios"] = toml::Table::from_iter([("tcp_echo".to_owned(), echo)]).into();
    fs::write(dir.join("test.toml"), toml::to_string(&short)?)?;

    let output = command.env("OUTAGE", "1").output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(stderr.contains("2 measurements failed"), "{stderr}");

    let reports = fs::read_dir(dir.join("reports"))?
        .next()
        .context("missing outage report")??
        .path();

    let read = |name: &str| -> Result<Value> {
        Ok(serde_json::from_slice(&fs::read(reports.join(name))?)?)
    };

    let exhausted = read("001.json")?;
    let worker_error = read("001-r02.json")?;
    let recovered = read("001-r03.json")?;
    assert_eq!(exhausted["ssh_retries"], 3);
    assert!(exhausted["error"].is_string());
    assert_eq!(worker_error["ssh_retries"], 0);
    assert!(worker_error["error"].is_string());
    assert_eq!(recovered["ssh_retries"], 0);
    assert!(recovered["reports"].is_array());
    assert!(reports.join("index.html").is_file());
    check_cleanup(&fs::read_to_string(dir.join("uploads"))?)?;
    fs::remove_dir_all(dir)?;
    Ok(())
}
