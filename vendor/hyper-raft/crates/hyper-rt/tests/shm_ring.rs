//! Native two-process integration tests for [`hyper_rt::shm`]:
//! 1. Bidirectional wrap-around round-trip + zero-idle-CPU park-then-wake.
//! 2. Hostile peer truncation refusal, unsealed regular-file rejection, and out-of-bounds index /
//!    corrupt frame-length injection across separate OS processes.
//! 3. Abrupt peer `SIGKILL` disconnect detection while parked (blocking and async `LocalRuntime`).

#![cfg(unix)]
#![allow(
    unsafe_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]

use std::io::IoSliceMut;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::shm::{ShmChannel, ShmError, ShmListener, validate_sealed_fd};

const ENV_ROLE: &str = "HYPER_RT_SHM_TEST_ROLE";
const ENV_SOCK: &str = "HYPER_RT_SHM_TEST_SOCK";

/// Shared-memory header offsets mirrored for hostile raw-peer corruption tests.
const HEADER_BYTES: usize = 4096;
const RING_BYTES: usize = 4096;
const OFF_BA_TAIL: usize = 384;
const FRAME_MAGIC: u32 = 0x4852_5446;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let dir = std::env::temp_dir().join(format!(
            "hrt-shm-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn sock(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn spawn_child(test_name: &str, role: &str, sock: &std::path::Path) -> Child {
    let exe = std::env::current_exe().unwrap();
    Command::new(exe)
        .arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env(ENV_ROLE, role)
        .env(ENV_SOCK, sock)
        .spawn()
        .unwrap()
}

fn process_cpu_us() -> u64 {
    // SAFETY: zeroed rusage is a valid out-parameter filled by getrusage.
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_SELF fills `ru` for this process.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &raw mut ru) };
    assert_eq!(rc, 0);
    let user = u64::try_from(ru.ru_utime.tv_sec).unwrap_or(0) * 1_000_000
        + u64::try_from(ru.ru_utime.tv_usec).unwrap_or(0);
    let sys = u64::try_from(ru.ru_stime.tv_sec).unwrap_or(0) * 1_000_000
        + u64::try_from(ru.ru_stime.tv_usec).unwrap_or(0);
    user + sys
}

fn runtime_config() -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: 32,
        timers_per_shard: 32,
        interests_per_shard: 32,
        ring_entries: 64,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 1_000_000,
        batch: 32,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    }
}

/// Raw hostile client that connects via `AF_UNIX`, receives the `SCM_RIGHTS` SHM fd (+ eventfds on
/// Linux), and returns `(ctrl_fd, shm_fd, optional_wake_tx_efd)` so test code can attempt illegal
/// truncation or corrupt shared-memory headers directly without exposing test backdoors in `hyper_rt::shm`.
fn raw_hostile_attach(path: &std::path::Path) -> (OwnedFd, OwnedFd, Option<OwnedFd>) {
    use rustix::net::{
        AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SocketAddrUnix,
        SocketFlags, SocketType, connect, recvmsg, socket_with,
    };

    let ctrl = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::empty(),
        None,
    )
    .unwrap();
    connect(&ctrl, &SocketAddrUnix::new(path).unwrap()).unwrap();

    let mut payload = [0u8; 16];
    let mut iov = [IoSliceMut::new(&mut payload)];
    let mut space = [std::mem::MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(3))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let msg = recvmsg(&ctrl, &mut iov, &mut control, RecvFlags::empty()).unwrap();
    assert_eq!(msg.bytes, 16);

    let mut fds = Vec::new();
    for cmsg in control.drain() {
        if let RecvAncillaryMessage::ScmRights(iter) = cmsg {
            fds.extend(iter);
        }
    }
    let mut iter = fds.into_iter();
    let shm_fd = iter.next().expect("expected shm fd");
    #[cfg(target_os = "linux")]
    let wake_tx = {
        let _rx_efd = iter.next().expect("expected peer rx eventfd");
        Some(iter.next().expect("expected peer tx eventfd"))
    };
    #[cfg(not(target_os = "linux"))]
    let wake_tx = None;

    (ctrl, shm_fd, wake_tx)
}

fn hostile_wake_parent(ctrl: &OwnedFd, wake_tx: Option<&OwnedFd>) {
    if let Some(efd) = wake_tx {
        let one = 1u64.to_ne_bytes();
        let _ = rustix::io::write(efd, &one);
    } else {
        let _ = rustix::io::write(ctrl, &[1u8]);
    }
}

/// 1. Two-process bidirectional wrap-around round-trip + zero-idle-CPU park-then-wake.
#[test]
fn two_process_round_trip_and_zero_cpu_park_wake() {
    if std::env::var(ENV_ROLE).as_deref() == Ok("echo") {
        let path = PathBuf::from(std::env::var(ENV_SOCK).unwrap());
        let mut ch = ShmChannel::connect_blocking(&path).unwrap();
        let mut buf = [0u8; 512];
        for _ in 0..400u32 {
            let n = ch
                .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
                .unwrap();
            ch.send_blocking(&buf[..n], Some(Duration::from_secs(5)))
                .unwrap();
        }
        // Hold off 250 ms so the parent stays parked in the kernel, then wake it.
        std::thread::sleep(Duration::from_millis(250));
        ch.send_blocking(b"woken-from-park", Some(Duration::from_secs(5)))
            .unwrap();
        // Wait for parent ack before exiting so peer identity & close stay orderly.
        let n = ch
            .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
            .unwrap();
        assert_eq!(&buf[..n], b"done");
        return;
    }

    let dir = TempDir::new("rt");
    let sock = dir.sock("ipc.sock");
    let listener = ShmListener::bind(&sock, RING_BYTES).unwrap();
    let mut child = spawn_child(
        "two_process_round_trip_and_zero_cpu_park_wake",
        "echo",
        &sock,
    );

    let mut ch = listener.accept_blocking().unwrap();
    let peer = ch.peer_identity().unwrap();
    assert_eq!(peer.pid, Some(child.id()));

    let mut buf = [0u8; 512];
    for i in 0u32..400 {
        let payload = format!("msg-{i:04}-wrapping-across-4096-byte-ring-buffer");
        ch.send_blocking(payload.as_bytes(), Some(Duration::from_secs(5)))
            .unwrap();
        let n = ch
            .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
            .unwrap();
        assert_eq!(&buf[..n], payload.as_bytes());
    }

    // Measure parent CPU usage across a ~250 ms kernel park waiting for child wake.
    let cpu_before = process_cpu_us();
    let wall_before = Instant::now();
    let n = ch
        .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
        .unwrap();
    let wall_ms = wall_before.elapsed().as_millis();
    let cpu_us = process_cpu_us().saturating_sub(cpu_before);
    assert_eq!(&buf[..n], b"woken-from-park");
    assert!(wall_ms >= 150, "expected >=150ms park, got {wall_ms}ms");
    assert!(
        cpu_us < 25_000,
        "parked parent burned {cpu_us} us CPU during {wall_ms} ms park (expected ~0% idle CPU)"
    );

    ch.send_blocking(b"done", Some(Duration::from_secs(5)))
        .unwrap();
    let status = child.wait().unwrap();
    assert!(status.success(), "child failed: {status}");
}

/// 2. Hostile peer truncation refusal, unsealed regular-file rejection, and corrupt index / frame injection.
#[test]
fn hostile_peer_truncation_unsealed_fd_and_corrupt_header_never_crash() {
    match std::env::var(ENV_ROLE).as_deref() {
        Ok("hostile_index") => {
            let path = PathBuf::from(std::env::var(ENV_SOCK).unwrap());
            let (ctrl, shm_fd, wake_tx) = raw_hostile_attach(&path);
            // Attempt hostile peer truncation to 0 bytes: kernel MUST refuse!
            // SAFETY: testing kernel refusal of `ftruncate` on our received SHM fd.
            let rc = unsafe { libc::ftruncate(shm_fd.as_raw_fd(), 0) };
            assert_eq!(rc, -1, "kernel must refuse ftruncate(0) on sealed SHM");
            let total = HEADER_BYTES + 2 * RING_BYTES;
            // SAFETY: mapping our received SHM fd of verified size `total` for hostile write test.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    total,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    shm_fd.as_raw_fd(),
                    0,
                )
            };
            assert_ne!(ptr, libc::MAP_FAILED);
            // Write out-of-bounds B->A tail (exceeding RING_BYTES = 4096) and wake parent.
            // SAFETY: OFF_BA_TAIL (384) is 8-byte aligned and inside the mapped header page.
            unsafe {
                let tail = &*(ptr.cast::<u8>().add(OFF_BA_TAIL).cast::<AtomicU64>());
                tail.store(1_000_000, Ordering::Release);
            }
            hostile_wake_parent(&ctrl, wake_tx.as_ref());
            // Keep mapping alive briefly until parent reads it, then unmap.
            std::thread::sleep(Duration::from_millis(100));
            // SAFETY: unmapping the mapping created above.
            unsafe { libc::munmap(ptr, total) };
            return;
        }
        Ok("hostile_frame") => {
            let path = PathBuf::from(std::env::var(ENV_SOCK).unwrap());
            let (ctrl, shm_fd, wake_tx) = raw_hostile_attach(&path);
            let total = HEADER_BYTES + 2 * RING_BYTES;
            // SAFETY: mapping our received SHM fd of size `total`.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    total,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    shm_fd.as_raw_fd(),
                    0,
                )
            };
            assert_ne!(ptr, libc::MAP_FAILED);
            // Write valid tail=16, but corrupt frame payload length (99_999 > available 16).
            let mut hdr = [0u8; 8];
            hdr[0..4].copy_from_slice(&99_999u32.to_le_bytes());
            hdr[4..8].copy_from_slice(&FRAME_MAGIC.to_le_bytes());
            // SAFETY: B->A ring data starts at HEADER_BYTES + RING_BYTES, within `total`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    hdr.as_ptr(),
                    ptr.cast::<u8>().add(HEADER_BYTES + RING_BYTES),
                    8,
                );
                let tail = &*(ptr.cast::<u8>().add(OFF_BA_TAIL).cast::<AtomicU64>());
                tail.store(16, Ordering::Release);
            }
            hostile_wake_parent(&ctrl, wake_tx.as_ref());
            std::thread::sleep(Duration::from_millis(100));
            // SAFETY: unmapping the mapping created above.
            unsafe { libc::munmap(ptr, total) };
            return;
        }
        _ => {}
    }

    let dir = TempDir::new("hostile");

    // 2a. An unsealed regular file MUST be rejected before mmap with UnsealedMapping.
    let unsealed_path = dir.sock("unsealed.bin");
    let unsealed = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&unsealed_path)
        .unwrap();
    unsealed
        .set_len((HEADER_BYTES + 2 * RING_BYTES) as u64)
        .unwrap();
    assert_eq!(
        validate_sealed_fd(unsealed.as_fd(), HEADER_BYTES + 2 * RING_BYTES),
        Err(ShmError::UnsealedMapping),
        "unsealed regular file must be rejected before mmap"
    );

    // 2b. Hostile child attempts ftruncate(0) (refused by kernel) and injects OOB tail -> CorruptIndex.
    let sock1 = dir.sock("hostile_index.sock");
    let listener1 = ShmListener::bind(&sock1, RING_BYTES).unwrap();
    let mut child1 = spawn_child(
        "hostile_peer_truncation_unsealed_fd_and_corrupt_header_never_crash",
        "hostile_index",
        &sock1,
    );
    let mut ch1 = listener1.accept_blocking().unwrap();
    let mut buf = [0u8; 64];
    let err1 = ch1
        .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
        .unwrap_err();
    assert_eq!(err1, ShmError::CorruptIndex);
    assert!(child1.wait().unwrap().success());

    // 2c. Hostile child injects corrupt frame length exceeding available committed bytes -> CorruptFrame.
    let sock2 = dir.sock("hostile_frame.sock");
    let listener2 = ShmListener::bind(&sock2, RING_BYTES).unwrap();
    let mut child2 = spawn_child(
        "hostile_peer_truncation_unsealed_fd_and_corrupt_header_never_crash",
        "hostile_frame",
        &sock2,
    );
    let mut ch2 = listener2.accept_blocking().unwrap();
    let err2 = ch2
        .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
        .unwrap_err();
    assert_eq!(err2, ShmError::CorruptFrame);
    assert!(child2.wait().unwrap().success());
}

/// 3. Abrupt peer `SIGKILL` while parked (both blocking and async `LocalRuntime`) returns PeerDisconnected.
#[test]
fn two_process_abrupt_sigkill_wakes_parked_parent_with_peer_disconnected() {
    if std::env::var(ENV_ROLE).as_deref() == Ok("hang_for_kill") {
        let path = PathBuf::from(std::env::var(ENV_SOCK).unwrap());
        let mut ch = ShmChannel::connect_blocking(&path).unwrap();
        ch.send_blocking(b"ready", Some(Duration::from_secs(5)))
            .unwrap();
        // Park until killed by SIGKILL from parent.
        let mut buf = [0u8; 16];
        let _ = ch.recv_blocking(&mut buf, Some(Duration::from_secs(30)));
        return;
    }

    let dir = TempDir::new("sigkill");

    // 3a. Blocking recv_blocking parked across peer SIGKILL.
    let sock1 = dir.sock("kill_blocking.sock");
    let listener1 = ShmListener::bind(&sock1, RING_BYTES).unwrap();
    let mut child1 = spawn_child(
        "two_process_abrupt_sigkill_wakes_parked_parent_with_peer_disconnected",
        "hang_for_kill",
        &sock1,
    );
    let mut ch1 = listener1.accept_blocking().unwrap();
    let mut buf = [0u8; 64];
    let n = ch1
        .recv_blocking(&mut buf, Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(&buf[..n], b"ready");

    let pid1 = child1.id() as libc::pid_t;
    let killer1 = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(60));
        // SAFETY: killing our own child process for the SIGKILL disconnect test.
        unsafe { libc::kill(pid1, libc::SIGKILL) };
    });
    let start = Instant::now();
    let res1 = ch1.recv_blocking(&mut buf, Some(Duration::from_secs(5)));
    assert_eq!(res1, Err(ShmError::PeerDisconnected));
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "SIGKILL disconnect took too long: {:?}",
        start.elapsed()
    );
    killer1.join().unwrap();
    let _ = child1.wait();

    // 3b. Async hyper-rt LocalRuntime recv_into parked across peer SIGKILL.
    let sock2 = dir.sock("kill_async.sock");
    let listener2 = ShmListener::bind(&sock2, RING_BYTES).unwrap();
    let mut child2 = spawn_child(
        "two_process_abrupt_sigkill_wakes_parked_parent_with_peer_disconnected",
        "hang_for_kill",
        &sock2,
    );
    let pid2 = child2.id() as libc::pid_t;
    let mut rt = LocalRuntime::new(&runtime_config()).unwrap();
    rt.block_on(async move {
        let mut ch2 = listener2.accept().await.unwrap();
        let mut abuf = [0u8; 64];
        let n = ch2.recv_into(&mut abuf).await.unwrap();
        assert_eq!(&abuf[..n], b"ready");
        let killer2 = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(60));
            // SAFETY: killing our own child process for the async SIGKILL disconnect test.
            unsafe { libc::kill(pid2, libc::SIGKILL) };
        });
        let res2 = ch2.recv_into(&mut abuf).await;
        assert_eq!(res2, Err(ShmError::PeerDisconnected));
        killer2.join().unwrap();
    })
    .unwrap();
    let _ = child2.wait();
}

/// SHM-1: `ShmChannel::connect` and `ShmListener::accept` run genuinely async via shard readiness
/// so joining them on a single shard completes cleanly without blocking `poll(-1)`.
#[test]
fn shm1_async_connect_and_accept_join_on_single_shard_without_deadlock() {
    let dir = TempDir::new("shm1_async");
    let sock = dir.sock("ipc.sock");
    let listener = ShmListener::bind(&sock, RING_BYTES).unwrap();

    let sock_bg = sock.clone();
    let handle = std::thread::spawn(move || {
        let mut rt = LocalRuntime::new(&runtime_config()).unwrap();
        rt.block_on(async move {
            let (client_res, server_res) =
                hyper_rt::combine::join2(ShmChannel::connect(&sock_bg), listener.accept()).await;
            let mut client = client_res.unwrap();
            let mut server = server_res.unwrap();

            client.send(b"hello-single-shard").await.unwrap();
            let mut buf = [0u8; 64];
            let n = server.recv_into(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"hello-single-shard");

            server.send(b"ack-single-shard").await.unwrap();
            let m = client.recv_into(&mut buf).await.unwrap();
            assert_eq!(&buf[..m], b"ack-single-shard");
        })
        .unwrap();
    });

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if handle.is_finished() {
            handle.join().unwrap();
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("SHM-1 regression: async connect+accept deadlocked single-shard LocalRuntime");
}

/// SHM-3: With default OS `SIGPIPE` disposition (`SIG_DFL`), peer close/drop never terminates the
/// process with signal 13 (`SIGPIPE`) on `WakeChannel::wake()` or `ShmChannel::close()`.
#[test]
fn shm3_sigpipe_default_disposition_survives_peer_close() {
    if std::env::var(ENV_ROLE).as_deref() == Ok("sigpipe_child") {
        // SAFETY: restoring default OS SIGPIPE disposition in isolated child test process.
        unsafe {
            libc::signal(libc::SIGPIPE, libc::SIG_DFL);
        }
        let (mut a, b) = ShmChannel::pair(RING_BYTES).unwrap();
        drop(b);
        a.close();
        return;
    }

    let dir = TempDir::new("shm3_sigpipe");
    let sock = dir.sock("unused.sock");
    let mut child = spawn_child(
        "shm3_sigpipe_default_disposition_survives_peer_close",
        "sigpipe_child",
        &sock,
    );
    let status = child.wait().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_ne!(
        status.signal(),
        Some(libc::SIGPIPE),
        "child killed by SIGPIPE (signal {})",
        libc::SIGPIPE
    );
    assert!(status.success(), "child exited non-zero: {status:?}");
}

/// Partial-read Unix `SOCK_STREAM` handshake preserves `SCM_RIGHTS` fds across split writes for
/// both `ShmChannel::connect_blocking` and async `ShmChannel::connect`.
#[test]
fn partial_handshake_writes_with_scm_rights_succeed_blocking_and_async() {
    use rustix::net::{
        AddressFamily, SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketAddrUnix,
        SocketFlags, SocketType, accept, bind, listen, send, sendmsg, socket_with,
    };
    use std::io::IoSlice;

    let dir = TempDir::new("partial_hs");
    let sock = dir.sock("split.sock");
    let lfd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::empty(),
        None,
    )
    .unwrap();
    bind(&lfd, &SocketAddrUnix::new(&sock).unwrap()).unwrap();
    listen(&lfd, 8).unwrap();

    // Helper server thread that serves 2 split handshakes (one for blocking, one for async).
    let srv = std::thread::spawn(move || {
        for _ in 0..2 {
            let conn = accept(&lfd).unwrap();
            let total_bytes = HEADER_BYTES + 2 * RING_BYTES;
            let shm_fd = create_test_sealed_shm(total_bytes);

            // Build exact 16-byte handshake header (magic, version, ring_bytes).
            let mut hdr = [0u8; 16];
            hdr[0..8].copy_from_slice(&0x4852_5453_484D_3031u64.to_le_bytes());
            hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
            hdr[12..16].copy_from_slice(&u32::try_from(RING_BYTES).unwrap().to_le_bytes());

            // Chunk 1: first 5 bytes + SCM_RIGHTS fd(s).
            let mut space =
                [std::mem::MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(3))];
            let mut control = SendAncillaryBuffer::new(&mut space);
            #[cfg(target_os = "linux")]
            let (efd1, efd2) = (
                rustix::event::eventfd(
                    0,
                    rustix::event::EventfdFlags::CLOEXEC | rustix::event::EventfdFlags::NONBLOCK,
                )
                .unwrap(),
                rustix::event::eventfd(
                    0,
                    rustix::event::EventfdFlags::CLOEXEC | rustix::event::EventfdFlags::NONBLOCK,
                )
                .unwrap(),
            );
            #[cfg(target_os = "linux")]
            let fds = [shm_fd.as_fd(), efd1.as_fd(), efd2.as_fd()];
            #[cfg(not(target_os = "linux"))]
            let fds = [shm_fd.as_fd()];
            assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
            let iov = [IoSlice::new(&hdr[..5])];
            assert_eq!(
                sendmsg(&conn, &iov, &mut control, SendFlags::empty()).unwrap(),
                5
            );

            // Pause briefly so client observes the short 5-byte read and loops for the remaining 11 bytes.
            std::thread::sleep(Duration::from_millis(15));
            assert_eq!(send(&conn, &hdr[5..], SendFlags::empty()).unwrap(), 11);
        }
    });

    // 1. Blocking connect handles split 5+11 handshake cleanly.
    let ch_blocking = ShmChannel::connect_blocking(&sock).unwrap();
    assert_eq!(ch_blocking.capacity(), RING_BYTES);
    drop(ch_blocking);

    // 2. Async connect handles split 5+11 handshake cleanly.
    let sock_async = sock.clone();
    let mut rt = LocalRuntime::new(&runtime_config()).unwrap();
    rt.block_on(async move {
        let ch_async = ShmChannel::connect(&sock_async).await.unwrap();
        assert_eq!(ch_async.capacity(), RING_BYTES);
    })
    .unwrap();

    srv.join().unwrap();
}

fn create_test_sealed_shm(total_bytes: usize) -> OwnedFd {
    use std::os::fd::FromRawFd;
    let total_off = libc::off_t::try_from(total_bytes).unwrap();
    #[cfg(target_os = "linux")]
    let fd = {
        // SAFETY: static NUL-terminated memfd name for test fixture.
        let raw = unsafe {
            libc::memfd_create(
                c"hyper_rt_test".as_ptr(),
                libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
            )
        };
        assert!(raw >= 0);
        // SAFETY: `raw` is a fresh valid fd from `memfd_create`.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: sizing freshly created memfd.
        let rc_trunc = unsafe { libc::ftruncate(fd.as_raw_fd(), total_off) };
        assert_eq!(rc_trunc, 0);
        // SAFETY: sealing freshly created memfd against shrinking/growing.
        let rc_seal = unsafe {
            libc::fcntl(
                fd.as_raw_fd(),
                libc::F_ADD_SEALS,
                libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL,
            )
        };
        assert_eq!(rc_seal, 0);
        fd
    };
    #[cfg(target_os = "macos")]
    let fd = {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let name = std::ffi::CString::new(format!(
            "/ht{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ))
        .unwrap();
        // SAFETY: NUL-terminated POSIX SHM name with O_CREAT | O_EXCL | O_RDWR.
        let raw = unsafe {
            libc::shm_open(
                name.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                libc::c_uint::from(0o600u16),
            )
        };
        assert!(raw >= 0);
        // SAFETY: immediately unlink POSIX SHM name just created.
        unsafe { libc::shm_unlink(name.as_ptr()) };
        // SAFETY: `raw` is a fresh valid fd from `shm_open`.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: sizing freshly created XNU POSIX SHM object once.
        let rc_trunc = unsafe { libc::ftruncate(fd.as_raw_fd(), total_off) };
        assert_eq!(rc_trunc, 0);
        fd
    };

    // SAFETY: mapping freshly sized sealed SHM fd of length `total_bytes`.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            total_bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd.as_raw_fd(),
            0,
        )
    };
    assert_ne!(ptr, libc::MAP_FAILED);
    // SAFETY: `ptr` points to `total_bytes` writable bytes; header offsets 0, 8, 12 are aligned and in bounds.
    unsafe {
        std::ptr::write_bytes(ptr.cast::<u8>(), 0, total_bytes);
        *(ptr.cast::<u8>().add(8).cast::<u32>()) = 1;
        *(ptr.cast::<u8>().add(12).cast::<u32>()) = u32::try_from(RING_BYTES).unwrap();
        *(ptr.cast::<u8>().cast::<u64>()) = 0x4852_5453_484D_3031u64;
        libc::munmap(ptr, total_bytes);
    }
    fd
}
