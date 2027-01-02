use std::env;
use std::time::Duration;

use anyhow::{Result, ensure};
use arctic_rt_bench_support::runtimes::tokio;
use common::proto::{
    EchoLoad, IdleLoad, Plan, ProxyProfile, Runtime, TcpServer, Traffic, UdpFlow, UdpFlowServer,
    Upstream, Workload,
};
use orchestrator::{Deployment, Machines, Options, SshConfig};
use serde_json::{from_value, json};

#[tokio::test]
#[ignore = "requires an SSH config with a bench alias and installed Linux binaries"]
async fn loopback() -> Result<()> {
    let machines: Machines = from_value(json!({
        "server":{"ssh":"bench"},"loadgen":{"ssh":"bench"},"upstream":{"ssh":"bench"}
    }))?;

    let options = Options {
        binaries: env::var_os("BENCH_BINARIES")
            .expect("BENCH_BINARIES")
            .into(),
        ssh_config: SshConfig::File(
            env::var_os("BENCH_SSH_CONFIG")
                .expect("BENCH_SSH_CONFIG")
                .into(),
        ),
        attempt_timeout: Duration::from_secs(15),
    };

    let address = "127.0.0.1:39170".parse()?;

    let server = TcpServer {
        address,
        runtime: Runtime::Tokio,
        buffer_bytes: 16384,
        is_abrupt: false,
        upstream: None,
        half_close: None,
    };

    let loadgen = EchoLoad {
        address,
        connections: 2,
        requests_per_connection: 4,
        payload_bytes: 64,
        warmup_ms: 0,
        streaming_echo: false,
        traffic: None,
    };

    let upstream = Upstream {
        address: "127.0.0.1:39171".parse()?,
        traffic: Traffic {
            warmup_ms: 0,
            profile: ProxyProfile::SmallPackets,
            chunks: 4,
            slow_read_us: 1000,
        },
    };

    let flow = |is_sender| {
        let flow = UdpFlow {
            local: address,
            peer: "127.0.0.2:39170".parse().expect("peer"),
            streams: 1,
            rate_pps: 0,
            payload_bytes: 64,
            datagrams: 10,
            tag: 1,
            warmup_ms: 0,
            is_sender,
            burst: None,
        };

        Workload::UdpFlow {
            server: UdpFlowServer {
                runtime: Runtime::Tokio,
                flow,
            },
            loadgen: UdpFlow {
                local: flow.peer,
                peer: flow.local,
                is_sender: !is_sender,
                ..flow
            },
            drain_ms: 10,
        }
    };

    let workloads = [
        Workload::TcpEcho {
            server,
            loadgen,
            upstream: None,
        },
        Workload::TcpIdle {
            server,
            loadgen: IdleLoad {
                address,
                connections: 2,
                warmup_ms: 0,
            },
            idle_ms: 10,
        },
        flow(false),
        flow(true),
        Workload::TcpEcho {
            server: TcpServer {
                upstream: Some(upstream.address),
                ..server
            },
            loadgen: EchoLoad {
                traffic: Some(upstream.traffic),
                ..loadgen
            },
            upstream: Some(upstream),
        },
    ];

    let plans = workloads.map(|workload| Plan {
        run: 0,
        scenario: "loopback".into(),
        loadgen_threads: 2,
        upstream_threads: Some(3),
        workload,
    });

    let mut deployment = Deployment::connect(&machines, &plans, &options).await?;

    let result = async {
        let builds: Vec<_> = deployment.builds().collect();
        let binaries: Vec<_> = builds.iter().map(|b| (b.package, b.binary)).collect();

        let expected = [
            ("server", "tcp_echo"),
            ("server", "udp_flow"),
            ("loadgen", "tcp_echo"),
            ("loadgen", "tcp_idle"),
            ("loadgen", "udp_flow"),
            ("upstream", "tcp"),
        ];

        assert_eq!(binaries, expected);

        for build in builds {
            assert!(!build.target.kernel_release.is_empty());
            assert!(build.target.triple.starts_with(build.target.arch));
            assert!(build.target.triple.contains("-unknown-linux-"));

            assert_eq!(
                build.target,
                deployment.builds().next().expect("server").target
            );
        }

        deployment.upload().await?;
        let mut invalid = plans[0].clone();

        if let Workload::TcpEcho { loadgen, .. } = &mut invalid.workload {
            loadgen.requests_per_connection = 0;
        }

        let error = deployment
            .execute(&invalid)
            .await
            .expect_err("invalid request count");

        ensure!(
            format!("{error:#}").contains("no requests to measure"),
            "{error:#}"
        );

        for plan in &plans {
            let reports = deployment.execute(plan).await?;
            ensure!(reports.loadgen.0["loadgen_threads"] == 2);

            if let Workload::TcpEcho {
                upstream: Some(_), ..
            } = plan.workload
            {
                ensure!(reports.upstream.expect("upstream report").0["upstream_threads"] == 3);
            }
        }

        Ok(())
    }
    .await;

    deployment.shutdown().await?;
    result
}

// The bench alias must point to a local SSH server. Its host key must also be
// trusted on the relay port. Only the load generator goes through the relay.
#[tokio::test]
#[ignore = "requires local SSH, BENCH_SSH_PORT, BENCH_RELAY_PORT and installed UDP binaries"]
async fn interrupted_udp_attempt() -> Result<()> {
    use tokio::io::copy_bidirectional;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::time::sleep;

    let ssh_port = env::var("BENCH_SSH_PORT")?.parse::<u16>()?;
    let relay_port = env::var("BENCH_RELAY_PORT")?.parse::<u16>()?;
    let (cut, interrupted) = oneshot::channel();

    let proxy = async move |relay: TcpListener| {
        let (mut client, _) = relay.accept().await?;
        let mut remote = TcpStream::connect(("127.0.0.1", ssh_port)).await?;

        let interrupt = async {
            interrupted.await.expect("disconnect requested");
            sleep(Duration::from_millis(300)).await;
        };

        tokio::select! {
            result = copy_bidirectional(&mut client, &mut remote) => anyhow::bail!("early disconnect: {result:?}"),
            _ = interrupt => {},
        }

        drop(client);
        drop(remote);
        let (mut client, _) = relay.accept().await?;
        let mut remote = TcpStream::connect(("127.0.0.1", ssh_port)).await?;
        copy_bidirectional(&mut client, &mut remote).await?;
        Ok::<_, anyhow::Error>(())
    };

    let machines: Machines = from_value(json!({
        "server":{"ssh":"bench","ssh_port":ssh_port},
        "loadgen":{"ssh":"bench","ssh_port":relay_port}
    }))?;

    let options = Options {
        binaries: env::var("BENCH_BINARIES")?.into(),
        ssh_config: SshConfig::File(env::var("BENCH_SSH_CONFIG")?.into()),
        attempt_timeout: Duration::from_secs(10),
    };

    let flow = UdpFlow {
        local: "127.0.0.1:39172".parse()?,
        peer: "127.0.0.2:39172".parse()?,
        streams: 1,
        rate_pps: 0,
        payload_bytes: 64,
        datagrams: 10,
        tag: 0x7fff_ffff,
        warmup_ms: 1000,
        is_sender: true,
        burst: None,
    };

    let mut plan = Plan {
        run: 0,
        scenario: "udp_send".into(),
        loadgen_threads: 2,
        upstream_threads: None,
        workload: Workload::UdpFlow {
            server: UdpFlowServer {
                runtime: Runtime::Tokio,
                flow,
            },
            loadgen: UdpFlow {
                local: flow.peer,
                peer: flow.local,
                is_sender: false,
                ..flow
            },
            drain_ms: 10,
        },
    };

    let plans = std::slice::from_ref(&plan);
    let mut deployment = Deployment::prepare_with(&machines, plans, &options).await?;

    let result = async {
        let snapshots = deployment.probe(&machines).await;
        ensure!(snapshots.contains_key("server"));
        ensure!(!snapshots.contains_key("loadgen"));

        let relay = TcpListener::bind(("127.0.0.1", relay_port)).await?;
        let proxy = tokio::spawn(proxy(relay));
        let mut builds = Vec::new();
        let mut first = plan.clone();

        if let Workload::UdpFlow {
            server, loadgen, ..
        } = &mut first.workload
        {
            server.flow.tag = 42;
            loadgen.tag = 42;
        }

        let (retries, outcome) = deployment
            .execute_with(&mut first, async |item| {
                builds.push((item.package, item.binary));
                Ok(())
            })
            .await;

        outcome?;
        ensure!(retries == 0);
        ensure!(builds == [("loadgen", "udp_flow")]);
        ensure!(deployment.take_snapshots().contains_key("loadgen"));

        cut.send(()).expect("relay stopped");
        let (retries, outcome) = deployment
            .execute_with(&mut plan, async |_| anyhow::bail!("unexpected rebuild"))
            .await;
        Ok::<_, anyhow::Error>((retries, outcome?, proxy))
    }
    .await;

    let cleanup = deployment.shutdown().await;
    let (retries, reports, proxy) = result?;
    proxy.abort();
    cleanup?;
    assert_eq!(retries, 1);

    assert!(
        reports.server.0["warmup_sent"]
            .as_u64()
            .is_some_and(|n| n > 0)
    );

    assert_eq!(reports.server.0["sent"], 10);
    assert_eq!(reports.loadgen.0["received"], 10);

    let Workload::UdpFlow {
        server, loadgen, ..
    } = plan.workload
    else {
        anyhow::bail!("expected UDP flow");
    };

    assert_eq!(server.flow.tag, 0);
    assert_eq!(server.flow.tag, loadgen.tag);
    Ok(())
}
