use std::net::SocketAddr;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Runtime {
    Arctic,
    Tokio,
    TokioUring,
    Monoio,
    Glommio,
    Compio,
    Smol,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyProfile {
    SmallPackets,
    LargePackets,
    FullDuplex,
    SlowClient,
    SlowUpstream,
    HalfClose,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Traffic {
    #[serde(default)]
    pub warmup_ms: u64,
    pub profile: ProxyProfile,
    pub slow_read_us: u64,
    pub chunks: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Upstream {
    pub address: SocketAddr,
    pub traffic: Traffic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HalfClose {
    pub request_bytes: usize,
    pub response_bytes: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TcpServer {
    pub address: SocketAddr,
    pub buffer_bytes: usize,
    pub runtime: Runtime,
    #[serde(default)]
    pub is_abrupt: bool,
    pub upstream: Option<SocketAddr>,
    pub half_close: Option<HalfClose>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UdpServer {
    pub address: SocketAddr,
    pub runtime: Runtime,
    pub payload_bytes: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UdpLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<SocketAddr>,
    pub clients: usize,
    pub requests_per_client: u32,
    pub payload_bytes: usize,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdleLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ChurnLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
    pub cycles_per_client: u32,
    #[serde(default)]
    pub is_abrupt: bool,
    pub payload_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_bytes: Option<usize>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct EchoLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
    pub requests_per_connection: u32,
    pub payload_bytes: usize,
    #[serde(default)]
    pub streaming_echo: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traffic: Option<Traffic>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Burst {
    pub size: u32,
    pub gap_us: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UdpFlow {
    pub streams: usize,
    pub rate_pps: usize,
    #[serde(default)]
    pub warmup_ms: u64,
    pub local: SocketAddr,
    pub peer: SocketAddr,
    pub payload_bytes: usize,
    pub datagrams: u32,
    pub tag: u32,
    pub is_sender: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst: Option<Burst>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UdpFlowServer {
    pub runtime: Runtime,
    #[serde(flatten)]
    pub flow: UdpFlow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendMode {
    Send,
    SendZc,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SendLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
    pub bytes_per_connection: usize,
    pub payload_bytes: usize,
    pub mode: SendMode,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultiWork {
    Tcp,
    Udp { peer: SocketAddr, clients: usize },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct MultiServer {
    pub address: SocketAddr,
    pub work: MultiWork,
    pub is_multi: bool,
    pub payload_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BufferMode {
    Plain,
    Provided,
    PlainReadWrite,
    Fixed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BufferServer {
    pub address: SocketAddr,
    pub connections: usize,
    pub buffer_bytes: usize,
    pub mode: BufferMode,
}

/// Workers for one measurement. For UDP flows, `is_sender` determines the traffic direction.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workload {
    TcpEcho {
        server: TcpServer,
        loadgen: EchoLoad,
        upstream: Option<Upstream>,
    },
    TcpChurn {
        server: TcpServer,
        loadgen: ChurnLoad,
        upstream: Option<Upstream>,
    },
    TcpIdle {
        server: TcpServer,
        loadgen: IdleLoad,
        idle_ms: u64,
    },
    TcpSend(SendLoad),
    TcpBuffer {
        server: BufferServer,
        loadgen: EchoLoad,
    },
    UdpEcho {
        server: UdpServer,
        loadgen: UdpLoad,
    },
    UdpFlow {
        server: UdpFlowServer,
        loadgen: UdpFlow,
        drain_ms: u64,
    },
    MultishotTcp {
        server: MultiServer,
        loadgen: EchoLoad,
    },
    MultishotUdp {
        server: MultiServer,
        loadgen: UdpLoad,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Plan {
    pub run: usize,
    pub scenario: String,
    /// Passed to the load generator via `TOKIO_WORKER_THREADS`, not its JSON arguments.
    pub loadgen_threads: usize,
    /// Set through TOKIO_WORKER_THREADS only for proxy workloads.
    pub upstream_threads: Option<usize>,
    pub workload: Workload,
}

impl Plan {
    pub fn server_runtime(&self) -> Runtime {
        match &self.workload {
            Workload::TcpEcho { server, .. }
            | Workload::TcpChurn { server, .. }
            | Workload::TcpIdle { server, .. } => server.runtime,
            Workload::UdpEcho { server, .. } => server.runtime,
            Workload::UdpFlow { server, .. } => server.runtime,
            Workload::TcpSend(_)
            | Workload::TcpBuffer { .. }
            | Workload::MultishotTcp { .. }
            | Workload::MultishotUdp { .. } => Runtime::Arctic,
        }
    }
}

/// Commands the orchestrator sends to a running worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    StartIdle,
    StopIdle,
    Wake,
    Stop,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    Ready,
    Finished(WorkerReport),
    Failed(String),
}

/// Raw data from one worker before metrics are computed across workers.
#[derive(Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkerReport(pub Value);

#[derive(Debug, Serialize, Deserialize)]
pub struct Reports {
    pub server: WorkerReport,
    pub loadgen: WorkerReport,
    pub upstream: Option<WorkerReport>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Metrics {
    Send {
        delivered_mib_per_s: f64,
        cpu_ms_per_gib: f64,
        elapsed_ms: f64,
        operations: u64,
    },
    UdpFlow {
        sent_per_s: f64,
        delivered_per_s: f64,
        delivered_bytes_per_s: f64,
        loss_percent: f64,
        #[serde(skip_serializing_if = "Option::is_none")]
        complete_bursts_percent: Option<f64>,
    },
    UdpEcho {
        replies_per_s: f64,
        payload_bytes_per_s_each_way: f64,
        mean_rtt_us: f64,
        loss_percent: f64,
    },
    Idle {
        verified_connections: u64,
        mean_wake_us: f64,
        p99_wake_us: f64,
        #[serde(default)]
        idle_cpu_percent: f64,
        #[serde(default)]
        rss_kib: u64,
    },
    Exchange {
        requests_per_s: f64,
        payload_bytes_per_s_each_way: f64,
        mean_rtt_us: f64,
        max_rtt_us: f64,
        p50_rtt_us: f64,
        p95_rtt_us: f64,
        p99_rtt_us: f64,
        p999_rtt_us: f64,
    },
    HalfClose {
        completed_connections: u64,
        errors: u64,
        incomplete_responses: u64,
        connections_per_s: f64,
        response_bytes_per_s: f64,
        mean_ttfb_us: f64,
        mean_cycle_us: f64,
    },
    Churn {
        completed_connections: u64,
        connections_per_s: f64,
        mean_connect_us: f64,
        mean_cycle_us: f64,
        max_cycle_us: f64,
    },
    Stream {
        upload_bytes_per_s: f64,
        download_bytes_per_s: f64,
        elapsed_s: f64,
    },
}
