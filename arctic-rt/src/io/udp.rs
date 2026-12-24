//! UDP sockets and per-datagram transmit options.
//!
//! # Echo a datagram over loopback
//!
//! Bind both sockets to ephemeral ports and connect each to the other so
//! [`UdpSocket::send`] needs no destination. Each receive consumes one datagram.
//! A length of zero is a valid empty message, not EOF.
//!
//! ```
//! use arctic_rt::Result;
//! use arctic_rt::buffer::SliceTrait;
//! use arctic_rt::io::UdpSocket;
//!
//! fn main() -> Result<()> {
//!     arctic_rt::block_on(async {
//!         let addr = ([127, 0, 0, 1], 0).into();
//!         let server = UdpSocket::bind(addr).await?;
//!         let client = UdpSocket::bind(addr).await?;
//!         server.connect(client.local_addr()?).await?;
//!         client.connect(server.local_addr()?).await?;
//!
//!         let (sent, _) = client.send(b"ping".to_vec()).await?;
//!         assert_eq!(sent?, 4);
//!
//!         let (received, buffer) = server.recv(vec![0; 1024]).await?;
//!         let payload = buffer.slice(..received?)?;
//!         let (sent, _) = server.send(payload).await?;
//!         assert_eq!(sent?, 4);
//!
//!         let (received, reply) = client.recv(vec![0; 1024]).await?;
//!         assert_eq!(reply.slice(..received?)?.as_ref(), b"ping");
//!         Ok(())
//!     })?
//! }
//! ```
//!
//! [`UdpSocket::recv`] reports the original datagram length even when the
//! buffer is too small. The checked `slice` above rejects a truncated message
//! rather than echoing a partial payload. For an unconnected socket, use
//! [`Transmit::to`] with [`UdpSocket::send_datagram`] to specify the peer.

use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket as StdUdpSocket};
use std::num::{NonZeroU16, NonZeroU32};
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Instant;

use crate::buffer::{BufferView, BufferViewMut};
use crate::io::SharedFd;
use crate::io::msg::MsgHdr;
use crate::io::socket::Socket;
use crate::io::traits::{Device, SocketDevice};
use crate::op::{Op, recv_msg::RecvMsg, send_msg::SendMsg};
use crate::time::{Timer, TimerError};

#[derive(Debug, Clone, Copy)]
pub struct TrafficClass {
    /// Differentiated Services Code Point, 6 bits.
    dscp: Dscp,

    /// Explicit Congestion Notification, 2 bits.
    ecn: EcnCodepoint,
}

impl Default for TrafficClass {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TrafficClass {
    const DEFAULT: Self = Self {
        dscp: Dscp::DEFAULT,
        ecn: EcnCodepoint::NotEct,
    };

    pub const fn new(dscp: Dscp, ecn: EcnCodepoint) -> Self {
        Self { dscp, ecn }
    }

    pub fn from_bits(bits: u8) -> Self {
        let dscp = Dscp(bits >> 2);
        let ecn = EcnCodepoint::from_bits(bits);
        Self { dscp, ecn }
    }

    pub fn bits(&self) -> u8 {
        (self.dscp.bits() << 2) | self.ecn.bits()
    }

    pub const fn dscp(self) -> Dscp {
        self.dscp
    }

    pub const fn with_dscp(self, dscp: Dscp) -> Self {
        Self { dscp, ..self }
    }

    pub const fn with_ecn(self, ecn: EcnCodepoint) -> Self {
        Self { ecn, ..self }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Dscp(u8);

impl Default for Dscp {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl Dscp {
    const DEFAULT: Self = Self(0);

    pub const fn try_new(bits: u8) -> Option<Self> {
        if bits <= 0b11_1111 {
            Some(Self(bits))
        } else {
            None
        }
    }

    pub fn bits(&self) -> u8 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum EcnCodepoint {
    #[default]
    NotEct = 0b00,
    Ect1 = 0b01,
    Ect0 = 0b10,
    Ce = 0b11,
}

impl EcnCodepoint {
    pub fn from_bits(bits: u8) -> Self {
        match bits & 0b11 {
            0b00 => EcnCodepoint::NotEct,
            0b01 => EcnCodepoint::Ect1,
            0b10 => EcnCodepoint::Ect0,
            0b11 => EcnCodepoint::Ce,
            _ => unreachable!(),
        }
    }

    pub fn bits(&self) -> u8 {
        *self as u8
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Transmit<B> {
    /// Data to send.
    payload: B,

    /// Destination address to send the data to.
    destination: Option<SocketAddr>,

    /// Local address to send the data from. The port is defined by the bound socket.
    source_ip: Option<IpAddr>,

    /// Index of the network interface to send the data through.
    interface_index: Option<NonZeroU32>,

    /// Full IPv4 TOS / IPv6 Traffic Class value:
    /// the upper 6 bits contain DSCP and the lower 2 bits contain ECN.
    traffic_class: Option<TrafficClass>,

    /// IPv4 TTL / IPv6 hop limit for this transmission.
    hop_limit: Option<u8>,

    /// UDP payload size of a single GSO segment.
    segment_size: Option<NonZeroU16>,

    /// Do not send before the specified time.
    at: Option<Instant>,
}

impl<B> Transmit<B> {
    pub fn connected(payload: B) -> Self {
        Self {
            payload,
            destination: None,
            source_ip: None,
            interface_index: None,
            traffic_class: None,
            hop_limit: None,
            segment_size: None,
            at: None,
        }
    }

    pub fn to(payload: B, destination: SocketAddr) -> Self {
        Self::connected(payload).with_destination(destination)
    }

    pub fn with_destination(mut self, destination: SocketAddr) -> Self {
        self.destination = Some(destination);
        self
    }

    pub fn with_source_ip(mut self, source_ip: IpAddr) -> Self {
        self.source_ip = Some(source_ip);
        self
    }

    pub fn with_interface_index(mut self, interface_index: NonZeroU32) -> Self {
        self.interface_index = Some(interface_index);
        self
    }

    pub fn with_traffic_class(mut self, traffic_class: TrafficClass) -> Self {
        self.traffic_class = Some(traffic_class);
        self
    }

    pub fn with_hop_limit(mut self, hop_limit: u8) -> Self {
        self.hop_limit = Some(hop_limit);
        self
    }

    pub fn with_segment_size(mut self, segment_size: NonZeroU16) -> Self {
        self.segment_size = Some(segment_size);
        self
    }

    pub fn with_send_at(mut self, at: Instant) -> Self {
        self.at = Some(at);
        self
    }

    pub fn payload(&self) -> &B {
        &self.payload
    }

    pub fn payload_mut(&mut self) -> &mut B {
        &mut self.payload
    }

    pub fn into_payload(self) -> B {
        self.payload
    }

    pub fn destination(&self) -> Option<SocketAddr> {
        self.destination
    }

    pub fn source_ip(&self) -> Option<IpAddr> {
        self.source_ip
    }

    pub fn interface_index(&self) -> Option<NonZeroU32> {
        self.interface_index
    }

    pub fn traffic_class(&self) -> Option<TrafficClass> {
        self.traffic_class
    }

    pub fn hop_limit(&self) -> Option<u8> {
        self.hop_limit
    }

    pub fn segment_size(&self) -> Option<NonZeroU16> {
        self.segment_size
    }

    pub fn send_at(&self) -> Option<Instant> {
        self.at
    }

    fn into_parts(self) -> (B, TransmitMeta) {
        let Self {
            payload,
            destination,
            source_ip,
            interface_index,
            traffic_class,
            hop_limit,
            segment_size,
            at,
        } = self;

        (
            payload,
            TransmitMeta {
                destination,
                source_ip,
                interface_index,
                traffic_class,
                hop_limit,
                segment_size,
                at,
            },
        )
    }
}

#[derive(Clone, Copy, Debug)]
struct TransmitMeta {
    destination: Option<SocketAddr>,
    source_ip: Option<IpAddr>,
    interface_index: Option<NonZeroU32>,
    traffic_class: Option<TrafficClass>,
    hop_limit: Option<u8>,
    segment_size: Option<NonZeroU16>,
    at: Option<Instant>,
}

impl TransmitMeta {
    fn with_payload<B>(self, payload: B) -> Transmit<B> {
        Transmit {
            payload,
            destination: self.destination,
            source_ip: self.source_ip,
            interface_index: self.interface_index,
            traffic_class: self.traffic_class,
            hop_limit: self.hop_limit,
            segment_size: self.segment_size,
            at: self.at,
        }
    }
}

#[must_use = "futures do nothing unless polled"]
pub struct SendDatagram<B>
where
    B: BufferView + Unpin,
{
    fd: SharedFd,
    state: SendDatagramState<B>,
}

enum SendDatagramState<B>
where
    B: BufferView + Unpin,
{
    Waiting {
        timer: Timer,
        transmit: Option<Transmit<B>>,
        ipv4: bool,
    },
    Sending {
        op: Op<SendMsg<B>>,
        meta: TransmitMeta,
    },
    Ready(Option<(io::Result<usize>, Transmit<B>)>),
    Failed(Option<(io::Error, Transmit<B>)>),
    Done,
}

impl<B> SendDatagram<B>
where
    B: BufferView + Unpin,
{
    fn new(socket: &UdpSocket, transmit: Transmit<B>) -> Self {
        let fd = socket.fd().clone();
        let state = match socket.is_ipv4() {
            Ok(ipv4) => {
                let wrong_dst_family = transmit
                    .destination
                    .is_some_and(|addr| addr.is_ipv4() != ipv4);
                let wrong_source_family = transmit.source_ip.is_some_and(|ip| ip.is_ipv4() != ipv4);

                if wrong_dst_family || wrong_source_family {
                    SendDatagramState::Ready(Some((
                        Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "Address family not supported",
                        )),
                        transmit,
                    )))
                } else {
                    match transmit.at.filter(|at| *at > Instant::now()) {
                        Some(at) => match Timer::until(at) {
                            Ok(timer) => SendDatagramState::Waiting {
                                timer,
                                transmit: Some(transmit),
                                ipv4,
                            },
                            Err(error) => {
                                SendDatagramState::Failed(Some((io::Error::other(error), transmit)))
                            }
                        },
                        None => prepare_send(&fd, transmit, ipv4),
                    }
                }
            }
            Err(error) => SendDatagramState::Failed(Some((error, transmit))),
        };

        Self { fd, state }
    }
}

impl<B> Future for SendDatagram<B>
where
    B: BufferView + Unpin,
{
    type Output = io::Result<(io::Result<usize>, Transmit<B>)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        loop {
            if let SendDatagramState::Waiting {
                timer,
                transmit,
                ipv4,
            } = &mut this.state
            {
                match Pin::new(timer).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => {
                        this.state = SendDatagramState::Done;
                        let error = match error {
                            TimerError::Io(error) => error,
                            error => io::Error::other(error),
                        };
                        return Poll::Ready(Err(error));
                    }
                    Poll::Ready(Ok(())) => {}
                }

                let Some(transmit) = transmit.take() else {
                    this.state = SendDatagramState::Done;
                    return Poll::Ready(Err(io::Error::other("UDP datagram payload is missing")));
                };
                this.state = prepare_send(&this.fd, transmit, *ipv4);
                continue;
            }

            if let SendDatagramState::Sending { op, .. } = &mut this.state {
                let (send_result, mut msg) = match Pin::new(op).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(output)) => output,
                    Poll::Ready(Err(error)) => {
                        this.state = SendDatagramState::Done;
                        return Poll::Ready(Err(error));
                    }
                };

                let SendDatagramState::Sending { meta, .. } =
                    std::mem::replace(&mut this.state, SendDatagramState::Done)
                else {
                    unreachable!()
                };
                let Some(payload) = msg.pop_buffer() else {
                    return Poll::Ready(Err(io::Error::other("UDP datagram payload is missing")));
                };

                return Poll::Ready(Ok((send_result, meta.with_payload(payload))));
            }

            return match std::mem::replace(&mut this.state, SendDatagramState::Done) {
                SendDatagramState::Ready(mut output) => {
                    Poll::Ready(Ok(output.take().expect("future polled after completion")))
                }
                SendDatagramState::Failed(mut failure) => {
                    let (error, _transmit) =
                        failure.take().expect("future polled after completion");
                    Poll::Ready(Err(error))
                }
                SendDatagramState::Done => panic!("future polled after completion"),
                SendDatagramState::Waiting { .. } | SendDatagramState::Sending { .. } => {
                    unreachable!()
                }
            };
        }
    }
}

fn prepare_send<B>(fd: &SharedFd, transmit: Transmit<B>, ipv4: bool) -> SendDatagramState<B>
where
    B: BufferView + Unpin,
{
    let (payload, meta) = transmit.into_parts();
    let payload_len = payload.init();
    let mut msg = MsgHdr::new();

    msg.add_buffer(payload);
    msg.set_addr(meta.destination);

    if meta.source_ip.is_some() || meta.interface_index.is_some() {
        if ipv4 {
            let source = match meta.source_ip {
                Some(IpAddr::V4(ip)) => ip,
                _ => Ipv4Addr::UNSPECIFIED,
            };

            let packet_info = libc::in_pktinfo {
                ipi_ifindex: meta.interface_index.map_or(0, |idx| idx.get() as i32),
                ipi_spec_dst: libc::in_addr {
                    s_addr: u32::from_ne_bytes(source.octets()),
                },
                ipi_addr: libc::in_addr { s_addr: 0 },
            };

            msg.push_cmsg(libc::IPPROTO_IP, libc::IP_PKTINFO, packet_info);
        } else {
            let source = match meta.source_ip {
                Some(IpAddr::V6(ip)) => ip,
                _ => std::net::Ipv6Addr::UNSPECIFIED,
            };

            let packet_info = libc::in6_pktinfo {
                ipi6_addr: libc::in6_addr {
                    s6_addr: source.octets(),
                },
                ipi6_ifindex: meta.interface_index.map_or(0, NonZeroU32::get),
            };

            msg.push_cmsg(libc::IPPROTO_IPV6, libc::IPV6_PKTINFO, packet_info);
        }
    }

    if let Some(traffic_class) = meta.traffic_class {
        let value = libc::c_int::from(traffic_class.bits());
        if ipv4 {
            msg.push_cmsg(libc::IPPROTO_IP, libc::IP_TOS, value);
        } else {
            msg.push_cmsg(libc::IPPROTO_IPV6, libc::IPV6_TCLASS, value);
        }
    }

    if let Some(hop_limit) = meta.hop_limit {
        let value = libc::c_int::from(hop_limit);
        if ipv4 {
            msg.push_cmsg(libc::IPPROTO_IP, libc::IP_TTL, value);
        } else {
            msg.push_cmsg(libc::IPPROTO_IPV6, libc::IPV6_HOPLIMIT, value);
        }
    }

    if let Some(segment_size) = meta
        .segment_size
        .filter(|size| (size.get() as usize) < payload_len)
    {
        msg.push_cmsg(libc::IPPROTO_UDP, libc::UDP_SEGMENT, segment_size.get());
    }

    SendDatagramState::Sending {
        op: Op::send_msg(fd, msg, 0, 0),
        meta,
    }
}

#[derive(Clone, Debug)]
pub struct UdpSocket {
    socket: Socket,
    is_ipv4: OnceLock<bool>,
}

impl UdpSocket {
    pub async fn unbound(local_addr: SocketAddr) -> io::Result<Self> {
        let socket = Socket::build_udp(local_addr).await?;

        Ok(UdpSocket {
            socket,
            is_ipv4: OnceLock::from(local_addr.is_ipv4()),
        })
    }

    fn is_ipv4(&self) -> io::Result<bool> {
        if let Some(&is_ipv4) = self.is_ipv4.get() {
            return Ok(is_ipv4);
        }

        let is_ipv4 = self.local_addr()?.is_ipv4();
        let _ = self.is_ipv4.set(is_ipv4);
        Ok(is_ipv4)
    }

    pub async fn bind_to(&self, local_addr: SocketAddr) -> io::Result<()> {
        self.socket.bind_blocking(local_addr)
    }

    pub async fn bind(local_addr: SocketAddr) -> io::Result<Self> {
        let socket = Self::unbound(local_addr).await?;

        socket.bind_to(local_addr).await?;

        Ok(socket)
    }

    pub async fn connect(&self, remote_addr: SocketAddr) -> io::Result<()> {
        self.socket.connect(remote_addr).await
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.socket.peer_addr()
    }

    pub async fn send<B>(&self, buffer: B) -> io::Result<(io::Result<usize>, B)>
    where
        B: BufferView + Unpin,
    {
        Op::send(self.fd(), buffer, 0).await
    }

    /// Receives one datagram and returns its original length.
    ///
    /// The returned length can exceed the writable length of `buffer`. In that
    /// case only `buffer.init()` bytes were written and the rest of the datagram
    /// was discarded. The caller must check the length before slicing the buffer.
    pub async fn recv<B>(&self, buffer: B) -> io::Result<(io::Result<usize>, B)>
    where
        B: BufferViewMut + Unpin,
    {
        Op::recv(self.fd(), buffer, libc::MSG_TRUNC).await
    }

    pub async fn send_msg<T: BufferView + Unpin>(
        &self,
        msg: MsgHdr<T>,
        flags: u32,
        ioprio: u16,
    ) -> io::Result<(io::Result<usize>, MsgHdr<T>)> {
        Op::send_msg(self.fd(), msg, flags, ioprio).await
    }

    pub fn send_datagram<B>(&self, transmit: Transmit<B>) -> SendDatagram<B>
    where
        B: BufferView + Unpin,
    {
        SendDatagram::new(self, transmit)
    }

    pub fn recvmsg<B>(&self, msg: MsgHdr<B>, flags: u32) -> Op<RecvMsg<B>>
    where
        B: BufferViewMut + Unpin,
    {
        Op::recv_msg(self.fd(), msg, flags, 0)
    }
}

impl Device for UdpSocket {
    fn fd(&self) -> &SharedFd {
        self.socket.fd()
    }
}

impl SocketDevice for UdpSocket {
    fn as_socket(&self) -> &Socket {
        &self.socket
    }
}

impl From<StdUdpSocket> for UdpSocket {
    fn from(socket: StdUdpSocket) -> Self {
        let raw_fd = socket.into_raw_fd();

        // SAFETY: The socket ownership was transferred and it is open at this point.
        let owned_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

        Self {
            socket: Socket::from(SharedFd::from(owned_fd)),
            is_ipv4: OnceLock::new(),
        }
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use std::io;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use std::num::{NonZeroU16, NonZeroU32};
    use std::time::{Duration, Instant};

    use crate::io::udp::TrafficClass;

    use super::{Transmit, UdpSocket};
    use crate::io::msg::MsgHdr;
    use crate::{Error, Result};

    impl UdpSocket {
        async fn duplex() -> Result<(Self, Self)> {
            Self::duplex_on(IpAddr::V4(Ipv4Addr::LOCALHOST)).await
        }

        async fn duplex_on(ip: IpAddr) -> Result<(Self, Self)> {
            let client = Self::bind(SocketAddr::new(ip, 0)).await?;
            let server = Self::bind(SocketAddr::new(ip, 0)).await?;

            let client_addr = client.local_addr()?;
            let server_addr = server.local_addr()?;

            client.connect(server_addr).await?;
            server.connect(client_addr).await?;

            Ok((client, server))
        }
    }

    #[crate::test]
    async fn duplex_simple_round_trip() -> Result<()> {
        let (client, server) = UdpSocket::duplex().await?;

        assert_eq!(client.peer_addr()?, server.local_addr()?);
        assert_eq!(server.peer_addr()?, client.local_addr()?);

        let request = b"request".to_vec();
        let request_len = request.len();
        let (sent, request) = client.send(request).await.map_err(Error::from)?;
        assert_eq!(sent.map_err(Error::from)?, request_len);
        assert_eq!(request, b"request");

        let (received, request_buffer) = server.recv(vec![0; 64]).await.map_err(Error::from)?;
        let received = received.map_err(Error::from)?;
        assert_eq!(&request_buffer[..received], b"request");

        let response = b"response".to_vec();
        let response_len = response.len();
        let (sent, response) = server.send(response).await.map_err(Error::from)?;
        assert_eq!(sent.map_err(Error::from)?, response_len);
        assert_eq!(response, b"response");

        let (received, response_buffer) = client.recv(vec![0; 64]).await.map_err(Error::from)?;
        let received = received.map_err(Error::from)?;
        assert_eq!(&response_buffer[..received], b"response");

        Ok(())
    }

    #[crate::test]
    async fn empty_datagram_is_not_end_of_stream() -> Result<()> {
        let (client, server) = UdpSocket::duplex().await?;

        let (sent, payload) = client.send(Vec::<u8>::new()).await.map_err(Error::from)?;
        assert_eq!(sent.map_err(Error::from)?, 0);
        assert!(payload.is_empty());

        let (received, buffer) = server.recv(vec![0; 1]).await.map_err(Error::from)?;
        assert_eq!(received.map_err(Error::from)?, 0);
        assert_eq!(buffer.len(), 1);

        let (sent, _) = client.send(b"next".to_vec()).await.map_err(Error::from)?;
        assert_eq!(sent.map_err(Error::from)?, 4);
        let (received, buffer) = server.recv(vec![0; 4]).await.map_err(Error::from)?;
        let received = received.map_err(Error::from)?;
        assert_eq!(&buffer[..received], b"next");

        Ok(())
    }

    #[crate::test]
    async fn simple_recv_reports_original_length_and_discards_tail() -> Result<()> {
        let (client, server) = UdpSocket::duplex().await?;

        let (sent, _) = client
            .send(b"too large".to_vec())
            .await
            .map_err(Error::from)?;
        assert_eq!(sent.map_err(Error::from)?, 9);

        let (received, buffer) = server.recv(vec![0; 3]).await.map_err(Error::from)?;
        let received = received.map_err(Error::from)?;
        assert_eq!(received, 9);
        assert!(received > buffer.len());
        assert_eq!(&buffer, b"too");

        let (sent, _) = client.send(b"ok".to_vec()).await.map_err(Error::from)?;
        assert_eq!(sent.map_err(Error::from)?, 2);
        let (received, buffer) = server.recv(vec![0; 8]).await.map_err(Error::from)?;
        let received = received.map_err(Error::from)?;
        assert_eq!(&buffer[..received], b"ok");

        Ok(())
    }

    #[crate::test]
    async fn send_datagram_applies_metadata_and_returns_transmit() -> Result<()> {
        let (client, server) = UdpSocket::duplex().await?;
        let client_addr = client.local_addr()?;
        let server_addr = server.local_addr()?;

        let inactive_segment_size = NonZeroU16::new(4096).expect("non-zero segment size");
        let transmit = Transmit::to(b"metadata".to_vec(), server_addr)
            .with_source_ip(client_addr.ip())
            .with_traffic_class(TrafficClass::from_bits(0x02))
            .with_hop_limit(32)
            .with_segment_size(inactive_segment_size);

        let (sent, transmit) = client.send_datagram(transmit).await?;
        assert_eq!(sent?, 8);
        assert_eq!(transmit.payload(), b"metadata");
        assert_eq!(transmit.destination(), Some(server_addr));
        assert_eq!(transmit.source_ip(), Some(client_addr.ip()));
        assert_eq!(transmit.interface_index(), None);
        assert_eq!(
            transmit.traffic_class().as_ref().map(TrafficClass::bits),
            Some(0x02)
        );
        assert_eq!(transmit.hop_limit(), Some(32));
        assert_eq!(transmit.segment_size(), Some(inactive_segment_size));
        assert_eq!(transmit.send_at(), None);

        let (received, buffer) = server.recv(vec![0; 64]).await.map_err(Error::from)?;
        assert_eq!(&buffer[..received.map_err(Error::from)?], b"metadata");

        Ok(())
    }

    #[crate::test]
    async fn send_datagram_returns_send_errno_and_payload() -> Result<()> {
        let socket = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).await?;
        let transmit = Transmit::connected(b"payload".to_vec());

        let (result, transmit) = socket.send_datagram(transmit).await?;

        assert_eq!(
            result
                .expect_err("an unconnected socket needs a destination")
                .raw_os_error(),
            Some(libc::EDESTADDRREQ)
        );
        assert_eq!(transmit.into_payload(), b"payload");
        Ok(())
    }

    #[crate::test]
    async fn send_datagram_rejects_mismatched_address_family() -> Result<()> {
        let (client, _) = UdpSocket::duplex().await?;
        let destination = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 443);
        let transmit = Transmit::to(b"payload".to_vec(), destination);

        let (result, transmit) = client.send_datagram(transmit).await?;
        let error = result.expect_err("IPv6 destination must be rejected by an IPv4 socket");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(transmit.destination(), Some(destination));
        assert_eq!(transmit.into_payload(), b"payload");

        let transmit =
            Transmit::connected(b"source".to_vec()).with_source_ip(IpAddr::V6(Ipv6Addr::LOCALHOST));
        let (result, transmit) = client.send_datagram(transmit).await?;
        let error = result.expect_err("IPv6 source must be rejected by an IPv4 socket");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(transmit.into_payload(), b"source");

        Ok(())
    }

    #[test_case::test_case("127.0.0.1:0", true; "ipv4")]
    #[test_case::test_case("[::1]:0", false; "ipv6")]
    #[crate::test]
    async fn send_datagram_caches_imported_socket_family(
        address: &str,
        is_ipv4: bool,
    ) -> Result<()> {
        let socket = std::net::UdpSocket::bind(address).expect("bind standard UDP socket");
        let sender = UdpSocket::from(socket);
        let receiver = UdpSocket::bind(address.parse().expect("socket address")).await?;
        let destination = receiver.local_addr()?;
        let source_ip = sender.local_addr()?.ip();

        assert!(sender.is_ipv4.get().is_none());
        for _ in 0..2 {
            let transmit = Transmit::to(b"cached".to_vec(), destination).with_source_ip(source_ip);
            let (sent, _) = sender.send_datagram(transmit).await?;
            assert_eq!(sent?, 6);
            assert_eq!(sender.is_ipv4.get(), Some(&is_ipv4));
            let (received, buffer) = receiver.recv(vec![0; 16]).await.map_err(Error::from)?;
            assert_eq!(&buffer[..received.map_err(Error::from)?], b"cached");
        }
        assert_eq!(sender.clone().is_ipv4.get(), Some(&is_ipv4));
        Ok(())
    }

    #[crate::test]
    async fn send_datagram_waits_until_requested_time() -> Result<()> {
        let (client, server) = UdpSocket::duplex().await?;
        let send_at = Instant::now() + Duration::from_millis(20);
        let transmit = Transmit::connected(b"later".to_vec()).with_send_at(send_at);

        let (sent, transmit) = client.send_datagram(transmit).await?;
        assert_eq!(sent?, 5);
        assert!(Instant::now() >= send_at);
        assert_eq!(transmit.send_at(), Some(send_at));

        let (received, buffer) = server.recv(vec![0; 16]).await.map_err(Error::from)?;
        let received = received.map_err(Error::from)?;
        assert_eq!(&buffer[..received], b"later");

        Ok(())
    }

    #[crate::test]
    async fn send_datagram_segments_udp_gso_payload() -> Result<()> {
        let (client, server) = UdpSocket::duplex().await?;
        let segment_size = NonZeroU16::new(4).expect("non-zero segment size");
        let payload = b"aaaabbbbcc".to_vec();
        let transmit = Transmit::connected(payload).with_segment_size(segment_size);

        let (sent, transmit) = client.send_datagram(transmit).await?;
        assert_eq!(sent?, 10);
        assert_eq!(transmit.segment_size(), Some(segment_size));

        for expected in [b"aaaa".as_slice(), b"bbbb".as_slice(), b"cc".as_slice()] {
            let (received, buffer) = server.recv(vec![0; 16]).await.map_err(Error::from)?;
            assert_eq!(&buffer[..received.map_err(Error::from)?], expected);
        }

        Ok(())
    }

    #[crate::test]
    async fn bind_reports_address_in_use() -> Result<()> {
        let (_, server) = UdpSocket::duplex().await?;
        let address = server.local_addr()?;

        let error = UdpSocket::bind(address)
            .await
            .expect_err("second bind to the same address must fail");

        assert_eq!(error.raw_os_error(), Some(libc::EADDRINUSE));
        Ok(())
    }

    #[test]
    fn cmsg_builder_appends_to_start_of_reserved_buffer() {
        let ttl = 42_i32;
        let segment_size = 1200_u16;
        let mut msg = MsgHdr::<Vec<u8>>::new();

        msg.set_control(1);
        msg.push_cmsg(libc::IPPROTO_IP, libc::IP_TTL, ttl);
        msg.push_cmsg(libc::IPPROTO_UDP, libc::UDP_SEGMENT, segment_size);

        let expected_len = unsafe {
            libc::CMSG_SPACE(size_of_val(&ttl) as libc::c_uint)
                + libc::CMSG_SPACE(size_of_val(&segment_size) as libc::c_uint)
        } as usize;

        assert_eq!(msg.control_len(), expected_len);
        assert_eq!(
            unsafe { msg.cmsg::<i32>(libc::IPPROTO_IP, libc::IP_TTL) },
            Some(ttl)
        );
        assert_eq!(
            unsafe { msg.cmsg::<u16>(libc::IPPROTO_UDP, libc::UDP_SEGMENT) },
            Some(segment_size)
        );
    }

    #[test]
    fn transmit_builder_exposes_and_mutates_payload() {
        let interface_index = NonZeroU32::new(1).expect("non-zero interface index");
        let mut transmit = Transmit::connected(vec![1_u8])
            .with_interface_index(interface_index)
            .with_hop_limit(64);

        transmit.payload_mut().push(2);

        assert_eq!(transmit.interface_index(), Some(interface_index));
        assert_eq!(transmit.hop_limit(), Some(64));
        assert_eq!(transmit.into_payload(), vec![1, 2]);
    }
}
