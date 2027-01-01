use std::net::SocketAddr;

use common::proto::{Plan, Runtime, UdpFlow, UdpFlowServer, Workload};

pub fn plan(run: usize, scenario: &str, workload: Workload) -> Plan {
    Plan {
        run,
        scenario: scenario.into(),
        loadgen_threads: 1,
        upstream_threads: None,
        workload,
    }
}

pub fn udp_send(runtime: Runtime, streams: usize, rate_pps: usize) -> Plan {
    let flow = UdpFlow {
        streams,
        rate_pps,
        warmup_ms: 0,
        local: SocketAddr::from(([127, 0, 0, 1], 9001)),
        peer: SocketAddr::from(([127, 0, 0, 2], 9001)),
        payload_bytes: 512,
        datagrams: 32,
        tag: 0,
        is_sender: true,
        burst: None,
    };

    let workload = Workload::UdpFlow {
        server: UdpFlowServer { runtime, flow },
        loadgen: UdpFlow {
            local: flow.peer,
            peer: flow.local,
            is_sender: false,
            ..flow
        },
        drain_ms: 10,
    };

    plan(0, "udp_send", workload)
}
