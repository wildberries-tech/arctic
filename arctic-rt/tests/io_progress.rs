use std::{
    cell::Cell,
    io::Write,
    os::unix::net::UnixStream,
    process::{Command, Stdio},
    rc::Rc,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use arctic_rt::{
    Builder, IoUringOptions, Runtime,
    io::SharedFd,
    op::{Op, recv::Recv},
};
use test_case::test_case;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Plain,
    Coop,
    Defer,
    SqPoll,
}

fn isolated(test: impl FnOnce()) {
    let name = thread::current().name().unwrap().to_owned();
    if std::env::var("ARCTIC_IO_PROGRESS_CHILD").as_deref() == Ok(name.as_str()) {
        test();
        return;
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture", "--test-threads=1"])
        .env("ARCTIC_IO_PROGRESS_CHILD", &name)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let timed_out = loop {
        if child.try_wait().unwrap().is_some() {
            break false;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            break true;
        }
        thread::sleep(Duration::from_millis(10));
    };
    let output = child.wait_with_output().unwrap();
    assert!(
        !timed_out && output.status.success(),
        "{name}: timed_out={timed_out}, status={}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test_case(Mode::Plain, true; "plain_busy")]
#[test_case(Mode::Coop, true; "coop_busy")]
#[test_case(Mode::Defer, true; "defer_busy")]
#[test_case(Mode::SqPoll, true; "sqpoll_busy")]
#[test_case(Mode::Plain, false; "plain_idle")]
#[test_case(Mode::Coop, false; "coop_idle")]
#[test_case(Mode::Defer, false; "defer_idle")]
#[test_case(Mode::SqPoll, false; "sqpoll_idle")]
fn io_progress(mode: Mode, busy: bool) {
    isolated(|| {
        let mut io_uring = IoUringOptions::default();
        match mode {
            Mode::Plain => {}
            Mode::Coop => {
                io_uring.coop_taskrun = true;
                io_uring.taskrun_flag = true;
            }
            Mode::Defer => {
                io_uring.defer_taskrun = true;
                io_uring.single_issuer = true;
                io_uring.taskrun_flag = true;
            }
            Mode::SqPoll => io_uring.sqpoll = Some(Duration::from_millis(100)),
        }
        let rt = Builder::new()
            .wake_batch_size(if busy { 61 } else { 0 })
            .io_uring(io_uring)
            .build()
            .unwrap();
        let (socket, mut peer) = UnixStream::pair().unwrap();
        let (send, receive) = mpsc::channel();
        let writer = thread::spawn(move || {
            for sequence in 0..4u8 {
                receive.recv_timeout(Duration::from_secs(5)).unwrap();
                peer.write_all(&[sequence]).unwrap();
            }
        });

        rt.block_on(async {
            let fd = SharedFd::from(std::os::fd::OwnedFd::from(socket));
            let stop = Rc::new(Cell::new(false));
            let request = Rc::new(Cell::new(false));
            let turns = Rc::new(Cell::new(0usize));
            let spinner = busy.then(|| {
                let (stop, request, turns, send) =
                    (stop.clone(), request.clone(), turns.clone(), send.clone());
                arctic_rt::spawn(async move {
                    while !stop.get() {
                        arctic_rt::yield_now().await;
                        turns.set(turns.get() + 1);
                        // Give the loop time to submit recv before the peer writes.
                        if turns.get() % 64 == 0 && request.replace(false) {
                            send.send(()).unwrap();
                        }
                    }
                })
                .unwrap()
            });
            for sequence in 0..4u8 {
                let recv = Op::recv(&fd, vec![0u8; 1], 0);
                if busy {
                    request.set(true);
                } else {
                    send.send(()).unwrap();
                }
                let (result, buffer) = recv.await.expect("recv submitted");
                assert_eq!(result.unwrap(), 1);
                assert_eq!(buffer, [sequence]);
                assert!(!stop.get(), "I/O must finish before the spinner stops");
            }
            stop.set(true);
            if let Some(spinner) = spinner {
                spinner.await.unwrap();
                assert!(turns.get() >= 4 * 64);
            }
        })
        .unwrap();
        writer.join().unwrap();
    });
}

#[test]
fn forwarded_submission_preserves_owned_fd() {
    use std::{
        fs::File,
        io::{self, Read},
        os::fd::AsFd,
    };

    use arctic_rt::op::{CqeResult, Operation, Submission, open_at::OpenAt};
    use io_uring::{squeue::Entry as Sqe, types::Fd};

    struct WrappedOpen {
        inner: OpenAt,
        submitted: bool,
    }

    impl Operation for WrappedOpen {
        type Output = io::Result<SharedFd>;

        fn sqe(&mut self) -> Sqe {
            panic!("Op::submit must use the submission override");
        }

        fn submission(&mut self) -> Submission {
            assert!(!self.submitted, "submission must be called once");
            self.submitted = true;
            self.inner.submission()
        }

        fn complete(self, cqe: CqeResult) -> Self::Output {
            self.inner.complete(cqe)
        }

        fn error(self, err: io::Error) -> Self::Output {
            self.inner.error(err)
        }
    }

    isolated(|| {
        let runtime = Runtime::builder().build().unwrap();
        let fd = runtime
            .block_on(async {
                Op::submit(WrappedOpen {
                    inner: OpenAt::new(
                        Fd(libc::AT_FDCWD),
                        c"/dev/null".to_owned(),
                        libc::O_RDONLY | libc::O_CLOEXEC,
                        0,
                    ),
                    submitted: false,
                })
                .await
                .unwrap()
                .unwrap()
            })
            .unwrap();

        let mut file = File::from(fd.as_fd().try_clone_to_owned().unwrap());
        assert_eq!(file.read(&mut [0]).unwrap(), 0);
    });
}

#[test]
fn accept_unix_returns_peer_path() {
    use std::{fs, os::fd::OwnedFd, os::unix::net::UnixListener};

    use socket2::{Domain, SockAddr, Socket, Type};

    isolated(|| {
        let directory = std::env::temp_dir().join(format!("arctic-accept-{}", std::process::id()));
        fs::create_dir(&directory).unwrap();
        let server_path = directory.join("server.sock");
        let client_path = directory.join("client.sock");
        let listener = UnixListener::bind(&server_path).unwrap();
        let client = Socket::new(Domain::UNIX, Type::STREAM, None).unwrap();
        client.bind(&SockAddr::unix(&client_path).unwrap()).unwrap();
        client
            .connect(&SockAddr::unix(&server_path).unwrap())
            .unwrap();

        let listener = SharedFd::from(OwnedFd::from(listener));
        let runtime = Runtime::builder().build().unwrap();
        let (_, address) = runtime
            .block_on(async { Op::accept_unix(&listener).await.unwrap().unwrap() })
            .unwrap();
        fs::remove_file(server_path).unwrap();
        fs::remove_file(&client_path).unwrap();
        fs::remove_dir(directory).unwrap();

        assert_eq!(address.unwrap().as_pathname(), Some(client_path.as_path()));
    });
}

#[test]
fn shutdown_reclaims_buffered_final_cqe_of_live_op() {
    isolated(|| {
        let runtime = Runtime::builder().build().unwrap();
        let (socket, _peer) = UnixStream::pair().unwrap();
        let fd = SharedFd::from(std::os::fd::OwnedFd::from(socket));
        let ops = runtime
            .block_on(async {
                let completed = Op::nop();
                let pending = Op::recv(&fd, vec![0u8; 1], 0);
                // Both NOPs complete in order. Await only the second.
                Op::nop().await.unwrap().unwrap();
                (completed, pending)
            })
            .unwrap();

        // Both handles survive shutdown. The recv still needs cancellation.
        drop(runtime);
        drop(ops);
    });
}

fn pending_recv(runtime: &Runtime, fd: &SharedFd) -> Op<Recv<Vec<u8>>> {
    let (recv, nop) = runtime.enter(|| (Op::recv(fd, vec![0u8; 1], 0), Op::nop()));
    // Drive the ring until the NOP completes, leaving recv pending for cancellation.
    runtime
        .block_on(nop)
        .unwrap()
        .flatten()
        .expect("NOP failed");
    recv
}

#[test]
fn explicit_cancel_uses_owner_outside_runtime() {
    isolated(|| {
        let runtime = Runtime::builder().build().unwrap();
        let (socket, _peer) = UnixStream::pair().unwrap();
        let fd = SharedFd::from(std::os::fd::OwnedFd::from(socket));
        let mut recv = pending_recv(&runtime, &fd);

        recv.cancel();
        let (result, _) = runtime.block_on(recv).unwrap().unwrap();
        assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::ECANCELED));
    });
}

#[test]
fn shutdown_cancels_op_dropped_outside_runtime() {
    isolated(|| {
        let runtime = Runtime::builder().build().unwrap();
        let (socket, _peer) = UnixStream::pair().unwrap();
        let fd = SharedFd::from(std::os::fd::OwnedFd::from(socket));
        let recv = pending_recv(&runtime, &fd);

        drop(recv);
        drop(runtime);
    });
}
