use std::fs;
use std::future::Future;
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, BenchmarkId, Criterion, Throughput};

use super::artifacts::{criterion_home, runtime_version};
use super::{BenchRuntime, Profile, StartGate};

const SIZES: &[usize] = &[64, 1024, 16 * 1024];
const CONNECTIONS: &[usize] = &[1, 32, 256];
const ROUNDS: u64 = 16;
const WARMUP_ROUNDS: u64 = 4;

pub trait BenchStream: Sized + 'static {
    fn read(&mut self, buffer: Vec<u8>, offset: usize) -> impl Future<Output = (usize, Vec<u8>)>;
    fn write(&mut self, buffer: Vec<u8>, offset: usize) -> impl Future<Output = (usize, Vec<u8>)>;
}

impl BenchStream for arctic_rt::io::SharedFd {
    async fn read(&mut self, buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
        use arctic_rt::buffer::SliceTrait;

        let end = buffer.len();
        let view = buffer.slice(offset..end).expect("valid buffer range");

        let (result, view) = arctic_rt::op::Op::recv(self, view, 0)
            .await
            .expect("Arctic operation submitted");

        (result.expect("Arctic recv"), view.into_inner())
    }

    async fn write(&mut self, buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
        use arctic_rt::buffer::SliceTrait;

        let end = buffer.len();
        let view = buffer.slice(offset..end).expect("valid buffer range");

        let (result, view) = arctic_rt::op::Op::send(self, view, 0)
            .await
            .expect("Arctic operation submitted");

        (result.expect("Arctic send"), view.into_inner())
    }
}

#[cfg(feature = "compio")]
impl BenchStream for compio::net::TcpStream {
    async fn read(&mut self, buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
        use compio::buf::{IntoInner, IoBuf};
        use compio::io::AsyncRead;

        let end = buffer.len();

        let compio::BufResult(result, view) =
            AsyncRead::read(self, buffer.slice(offset..end)).await;

        (result.expect("compio read"), view.into_inner())
    }

    async fn write(&mut self, buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
        use compio::buf::{IntoInner, IoBuf};
        use compio::io::AsyncWrite;

        let end = buffer.len();

        let compio::BufResult(result, view) =
            AsyncWrite::write(self, buffer.slice(offset..end)).await;

        (result.expect("compio write"), view.into_inner())
    }
}

#[cfg(feature = "tokio")]
impl BenchStream for tokio::net::TcpStream {
    async fn read(&mut self, mut buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
        use tokio::io::AsyncReadExt;

        let n = AsyncReadExt::read(self, &mut buffer[offset..])
            .await
            .expect("Tokio read");
        (n, buffer)
    }

    async fn write(&mut self, buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
        use tokio::io::AsyncWriteExt;

        let n = AsyncWriteExt::write(self, &buffer[offset..])
            .await
            .expect("Tokio write");
        (n, buffer)
    }
}

async fn read_exact<S: BenchStream>(stream: &mut S, mut buffer: Vec<u8>) -> Vec<u8> {
    let mut offset = 0;

    while offset < buffer.len() {
        let (n, returned) = stream.read(buffer, offset).await;
        buffer = returned;

        assert!(
            n > 0 && n <= buffer.len() - offset,
            "unexpected EOF/read length"
        );

        offset += n;
    }

    buffer
}

async fn write_all<S: BenchStream>(stream: &mut S, mut buffer: Vec<u8>) -> Vec<u8> {
    let mut offset = 0;

    while offset < buffer.len() {
        let (n, returned) = stream.write(buffer, offset).await;
        buffer = returned;

        assert!(
            n > 0 && n <= buffer.len() - offset,
            "zero/invalid write length"
        );
        offset += n;
    }
    buffer
}

fn pairs(count: usize) -> Vec<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind loopback listener");
    let address = listener.local_addr().unwrap();

    (0..count)
        .map(|_| {
            let client = TcpStream::connect(address).expect("connect loopback");
            let (server, _) = listener.accept().expect("accept loopback");
            client.set_nodelay(true).unwrap();
            server.set_nodelay(true).unwrap();
            (client, server)
        })
        .collect()
}

pub fn bench(c: &mut Criterion) {
    let profile = Profile::from_env();
    let mut group = c.benchmark_group(format!("tcp_echo/{}", profile.name()));
    let output = criterion_home().join(format!("tcp_echo_{}", profile.name()));

    let names =
        std::env::var("RUNTIME_BENCH_RUNTIMES").unwrap_or_else(|_| "arctic,compio,tokio".into());

    let mut seen = std::collections::HashSet::new();

    for name in names.split(',').map(str::trim) {
        assert!(seen.insert(name), "duplicate runtime: {name}");
        match name {
            "arctic" => tcp_benches(&mut group, &super::Arctic::new(profile), &output),

            #[cfg(feature = "compio")]
            "compio" => tcp_benches(&mut group, &super::Compio::new(profile), &output),

            #[cfg(feature = "tokio")]
            "tokio" => tcp_benches(&mut group, &super::Tokio::new(profile), &output),

            _ => panic!("unknown runtime {name:?}; expected arctic,compio,tokio"),
        }
    }
    group.finish();
}

fn tcp_benches<R: BenchRuntime>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    runtime: &R,
    output: &Path,
) {
    let version = runtime_version(R::NAME).unwrap_or("—");

    for &size in SIZES {
        for &connections in CONNECTIONS {
            let parameter = format!("{size}B_{connections}conn");
            let dir = output.join(R::NAME).join(&parameter).join("new");

            let modified = || {
                fs::metadata(dir.join("estimates.json"))
                    .ok()?
                    .modified()
                    .ok()
            };

            let previous = modified();
            // Elements are complete request/echo round trips, not syscalls.
            group.throughput(Throughput::Elements(connections as u64 * ROUNDS));

            group.bench_function(BenchmarkId::new(R::NAME, parameter), |b| {
                b.iter_custom(|iters| {
                    // Connections are established outside both the timer and the
                    // async executor. Both endpoints then run on the tested runtime.
                    let sockets = pairs(connections);
                    runtime.block_on(echo::<R>(sockets, size, iters))
                })
            });

            // Criterion filters can skip individual cases. Never relabel cached estimates.
            let updated = modified();

            if updated.is_some() && updated != previous {
                let path = dir.join("runtime-version.txt");

                if let Err(error) = fs::write(&path, version) {
                    eprintln!("{}: {error}", path.display());
                }
            }
        }
    }
}

async fn echo<R: BenchRuntime>(
    pairs: Vec<(TcpStream, TcpStream)>,
    size: usize,
    iters: u64,
) -> Duration {
    let rounds = ROUNDS.checked_mul(iters).expect("iteration overflow");
    let mut gate = StartGate::default();
    let mut clients = Vec::with_capacity(pairs.len());
    let mut servers = Vec::with_capacity(pairs.len());

    for (id, (client, server)) in pairs.into_iter().enumerate() {
        let mut client = R::stream(client);
        let mut server = R::stream(server);
        let client_gate = gate.participant();
        let server_gate = gate.participant();
        let mut tx = vec![(id % 251) as u8; size];
        let mut rx = vec![0; size];
        let mut server_buffer = vec![0; size];

        clients.push(R::spawn(async move {
            for round in 0..WARMUP_ROUNDS {
                tx[..8].copy_from_slice(&round.to_le_bytes());
                tx = write_all(&mut client, tx).await;
                rx = read_exact(&mut client, rx).await;
                assert_eq!(rx, tx, "warmup payload corrupted");
            }

            client_gate.wait().await;

            for round in 0..rounds {
                tx[..8].copy_from_slice(&round.to_le_bytes());
                tx = write_all(&mut client, tx).await;
                rx = read_exact(&mut client, rx).await;
                assert_eq!(rx, tx, "echo payload corrupted");
            }

            // Keep sockets and buffers alive until the timer has stopped.
            (client, tx, rx)
        }));

        servers.push(R::spawn(async move {
            for _ in 0..WARMUP_ROUNDS {
                server_buffer = read_exact(&mut server, server_buffer).await;
                server_buffer = write_all(&mut server, server_buffer).await;
            }

            server_gate.wait().await;

            for _ in 0..rounds {
                server_buffer = read_exact(&mut server, server_buffer).await;
                server_buffer = write_all(&mut server, server_buffer).await;
            }

            (server, server_buffer)
        }));
    }

    gate.ready().await;
    let mut finished_clients = Vec::with_capacity(clients.len());
    let mut finished_servers = Vec::with_capacity(servers.len());
    let started = Instant::now();
    gate.start();

    for client in clients {
        finished_clients.push(client.await);
    }

    for server in servers {
        finished_servers.push(server.await);
    }

    let elapsed = started.elapsed();
    drop((finished_clients, finished_servers));
    elapsed
}

///////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
#[allow(dead_code)] // Cargo also sets cfg(test) for harness-free benchmarks.
mod tests {
    use super::*;

    struct Chunked {
        input: Vec<u8>,
        consumed: usize,
        output: Vec<u8>,
    }

    impl BenchStream for Chunked {
        async fn read(&mut self, mut buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
            let n = 3
                .min(buffer.len() - offset)
                .min(self.input.len() - self.consumed);

            buffer[offset..offset + n]
                .copy_from_slice(&self.input[self.consumed..self.consumed + n]);

            self.consumed += n;
            (n, buffer)
        }

        async fn write(&mut self, buffer: Vec<u8>, offset: usize) -> (usize, Vec<u8>) {
            let n = 5.min(buffer.len() - offset);
            self.output.extend_from_slice(&buffer[offset..offset + n]);
            (n, buffer)
        }
    }

    #[arctic_rt::test]
    async fn partial_reads_and_writes_preserve_frames_and_reuse_buffer() {
        let frame: Vec<u8> = (0..97).collect();

        let mut stream = Chunked {
            input: frame.repeat(2),
            consumed: 0,
            output: Vec::new(),
        };

        let buffer = vec![0; frame.len()];
        let allocation = buffer.as_ptr();
        let mut buffer = buffer;

        for _ in 0..2 {
            buffer = read_exact(&mut stream, buffer).await;
            assert_eq!(buffer, frame);
            buffer = write_all(&mut stream, buffer).await;
            assert_eq!(buffer.as_ptr(), allocation);
        }

        assert_eq!(stream.output, frame.repeat(2));
    }

    #[arctic_rt::test]
    #[should_panic(expected = "unexpected EOF/read length")]
    async fn truncated_frame_fails_instead_of_reporting_a_fast_result() {
        let mut stream = Chunked {
            input: vec![1; 7],
            consumed: 0,
            output: Vec::new(),
        };

        read_exact(&mut stream, vec![0; 8]).await;
    }
}
