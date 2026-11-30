use std::net::{SocketAddr, UdpSocket as StdUdpSocket};

use arctic_rt::Runtime;
use arctic_rt::buffer::SliceTrait;
use arctic_rt::io::UdpSocket;
use arctic_rt::io::msg::MsgHdr;
use arctic_rt::io::traits::Device as _;
use arctic_rt::op::Op;

#[test]
fn udp_send_recv_vec() {
    udp_send_recv_outline(
        async |socket, peer_addr, message_to_send, message_to_recv| {
            let message_to_send_len = message_to_send.len();

            let mut msg = MsgHdr::new();
            msg.add_buffer(message_to_send);
            msg.set_addr(Some(peer_addr));
            let (result, _) = socket.send_msg(msg, 0, 0).await.expect("op submitted");

            let len = result.expect("send msg to peer");
            assert_eq!(len, message_to_send_len);

            let buf = vec![0; 100];
            let mut msg = MsgHdr::new();
            msg.add_buffer(buf);
            msg.set_addr(Some(peer_addr));
            let (result, mut msg) = Op::recv_msg(socket.fd(), msg, 0, 0)
                .await
                .expect("op submitted");
            let len = result.expect("recv message from peer");
            let buffer = msg.pop_buffer().expect("buffer");
            assert_eq!(len, message_to_recv.len());
            assert_eq!(&buffer[..len], message_to_recv);
        },
    );
}

#[test]
fn udp_send_recv_fixed() {
    udp_send_recv_outline(
        async |socket, peer_addr, message_to_send, message_to_recv| {
            let buf = vec![0; 1024];

            let message_to_send_len = message_to_send.len();
            let mut slice = buf.slice(0..message_to_send_len).expect("slice");
            let len = std::cmp::min(message_to_send.len(), slice.len());
            slice.as_mut().copy_from_slice(&message_to_send[..len]);

            let mut msg = MsgHdr::new();
            msg.add_buffer(slice);
            msg.set_addr(Some(peer_addr));
            let (result, mut msg) = socket.send_msg(msg, 0, 0).await.expect("op submitted");
            let len = result.expect("send msg to peer");
            assert_eq!(len, message_to_send_len);

            let buf = msg.pop_buffer().expect("buffer").into_inner();
            let mut msg = MsgHdr::new();
            msg.add_buffer(buf);
            msg.set_addr(Some(peer_addr));
            let (result, mut msg) = Op::recv_msg(socket.fd(), msg, 0, 0)
                .await
                .expect("op submitted");
            let len = result.expect("recv message from peer");
            let ret_buf = msg.pop_buffer().expect("buffer");
            assert_eq!(len, message_to_recv.len());
            assert_eq!(&ret_buf[..len], &message_to_recv);
        },
    );
}

fn udp_send_recv_outline(send_recv: impl AsyncFnOnce(UdpSocket, SocketAddr, Vec<u8>, Vec<u8>)) {
    let message_to_send = b"hello".to_vec();
    let message_to_recv = b"hi".to_vec();

    let peer = StdUdpSocket::bind("127.0.0.1:0").expect("bind UDP peer");
    let peer_addr = peer.local_addr().expect("peer local addr");

    let join_handle = std::thread::spawn({
        let peer_message_to_recv = message_to_send.clone();
        let peer_message_to_send = message_to_recv.clone();

        move || {
            let mut buf = [0; 100];
            let (len, recv_addr) = peer.recv_from(&mut buf).expect("peer recv");
            assert_eq!(len, peer_message_to_recv.len());
            assert_eq!(&buf[..len], peer_message_to_recv);

            let len = peer
                .send_to(&peer_message_to_send, recv_addr)
                .expect("send message");

            assert_eq!(len, peer_message_to_send.len());
        }
    });

    Runtime::builder()
        .build()
        .expect("runtime")
        .block_on(async move {
            let socket = UdpSocket::bind(([127, 0, 0, 1], 0).into())
                .await
                .expect("bind UDP");

            send_recv(socket, peer_addr, message_to_send, message_to_recv).await
        })
        .expect("execute test");

    join_handle.join().expect("join peer");
}
