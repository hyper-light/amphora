//! Standalone `HRTSHM01` shared-memory PostgreSQL wire client library and drop-in `libpq` socket
//! interposer (`libamphora_pq_shm.dylib` / `.so` / `.dll`).
//!
//! Speaks the exact `HRTSHM01` protocol served by Amphora's `--pg-shm` transport with adaptive
//! look-while-paying spinning and zero-syscall steady-state request/response latency.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_possible_wrap,
        clippy::disallowed_macros,
        clippy::undocumented_unsafe_blocks,
        unsafe_code
    )
)]

pub mod adaptive;
pub mod c_api;
mod clock;
pub mod discovery;
pub mod epoll_state;
#[cfg(unix)]
pub mod interpose;
#[cfg(windows)]
pub mod interpose_win;
pub mod kqueue_state;
pub mod launcher;
pub mod layout;
mod mapping;
#[cfg(unix)]
mod os_unix;
#[cfg(windows)]
mod os_win;
pub mod pe_iat;
#[cfg(unix)]
mod real_unix;
pub mod stream;
mod wait_mux;

pub use layout::{MAX_RING_BYTES, MIN_RING_BYTES, RingSide, SHM_MAGIC, SHM_VERSION, ShmError};
pub use stream::ShmClient;

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    #[cfg(unix)]
    use std::time::Duration;

    use crate::adaptive::{Looking, ParkCost};
    #[cfg(unix)]
    use crate::layout::FRAME_MAGIC;
    use crate::layout::{
        FRAME_HEADER_BYTES, HEADER_BYTES, MAX_RING_BYTES, MIN_RING_BYTES, RingSide, SHM_MAGIC,
        SHM_VERSION, ShmError, align_up_8, decode_handshake, encode_handshake, frame_wire_bytes,
        max_payload_bytes, stream_chunk_bytes, validate_capacity,
    };
    #[cfg(unix)]
    use crate::stream::ShmClient;

    /// Serializes Unix interposer tests that inspect process-global counters (`upgrade_count`),
    /// environment variables (`AMPHORA_PG_SHM_DIR`), or spawn `fork()` children (`SIGCHLD`).
    #[cfg(unix)]
    static INTERPOSE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn ring_geometry_and_handshake_round_trip() {
        assert_eq!(validate_capacity(4096), Ok(HEADER_BYTES + 8192));
        assert_eq!(validate_capacity(32768), Ok(HEADER_BYTES + 65536));
        assert_eq!(
            validate_capacity(2048),
            Err(ShmError::BadCapacity { requested: 2048 })
        );
        assert_eq!(
            validate_capacity(5000),
            Err(ShmError::BadCapacity { requested: 5000 })
        );
        assert_eq!(
            validate_capacity(MAX_RING_BYTES * 2),
            Err(ShmError::BadCapacity {
                requested: MAX_RING_BYTES * 2
            })
        );

        assert_eq!(align_up_8(0), Some(0));
        assert_eq!(align_up_8(1), Some(8));
        assert_eq!(align_up_8(8), Some(8));
        assert_eq!(align_up_8(9), Some(16));
        assert_eq!(frame_wire_bytes(1), Some(16));
        assert_eq!(frame_wire_bytes(8), Some(16));
        assert_eq!(frame_wire_bytes(9), Some(24));
        assert_eq!(max_payload_bytes(32768), 32768 - FRAME_HEADER_BYTES);
        assert_eq!(stream_chunk_bytes(32768), 16384 - FRAME_HEADER_BYTES);

        let hs = encode_handshake(32768).unwrap();
        assert_eq!(decode_handshake(&hs), Ok((32768, HEADER_BYTES + 65536)));

        let mut bad_magic = hs;
        bad_magic[0] ^= 0xFF;
        assert_eq!(decode_handshake(&bad_magic), Err(ShmError::InvalidHeader));

        let mut bad_ver = hs;
        bad_ver[8] = 2;
        assert_eq!(decode_handshake(&bad_ver), Err(ShmError::InvalidHeader));

        let mut bad_cap = hs;
        bad_cap[12..16].copy_from_slice(&3000u32.to_le_bytes());
        assert_eq!(
            decode_handshake(&bad_cap),
            Err(ShmError::BadCapacity { requested: 3000 })
        );

        assert_eq!(SHM_MAGIC, 0x4852_5453_484D_3031);
        assert_eq!(SHM_VERSION, 1);
        assert_eq!(MIN_RING_BYTES, 4096);
        assert_eq!(
            RingSide::Creator.tx_offsets(32768),
            RingSide::Peer.rx_offsets(32768)
        );
        assert_eq!(
            RingSide::Creator.rx_offsets(32768),
            RingSide::Peer.tx_offsets(32768)
        );
    }

    #[test]
    fn adaptive_looking_hysteresis_and_park_cost_window() {
        let mut looking = Looking::new();
        assert!(looking.pays());
        looking.answered(5_000, 5_000, u64::MAX);
        assert!(looking.pays(), "single late wait must not disable looking");
        looking.answered(5_000, 5_000, 5_000);
        assert!(
            !looking.pays(),
            "two consecutive late waits disable looking"
        );
        looking.answered(5_000, 5_000, 1_000);
        assert!(
            !looking.pays(),
            "single fast wait must not re-enable looking"
        );
        looking.answered(5_000, 5_000, 1_000);
        assert!(looking.pays(), "two fast waits re-enable looking");

        let mut cost = ParkCost::new();
        assert_eq!(cost.mean_ns(), None);
        for _ in 0..59 {
            assert!(cost.due());
            cost.record(4_000);
        }
        assert_eq!(cost.mean_ns(), Some(4_000));
        // Past warm-up, sampling drops to once per derived window (>= 59).
        let sampled = (0..59).filter(|_| cost.due()).count();
        assert_eq!(sampled, 1);
    }

    #[cfg(unix)]
    #[test]
    fn stream_partial_reads_wraparound_and_coalescing() {
        let (mut server, mut client) = ShmClient::pair(4096).unwrap();
        // Push many messages across multiple wraparounds and read in odd 5-byte PG-header chunks.
        let mut expected = Vec::new();
        let mut received = Vec::new();
        let mut chunk = [0u8; 5];

        for i in 0u32..400 {
            let msg = format!("Q\x00\x00\x00\x10SELECT {i:04};\x00");
            server.send_all(msg.as_bytes()).unwrap();
            expected.extend_from_slice(msg.as_bytes());
            while client.has_readable() {
                let n = client.try_recv(&mut chunk).unwrap().unwrap();
                received.extend_from_slice(&chunk[..n]);
            }
        }
        assert_eq!(received, expected);

        // Multi-frame coalescing: server writes 4 separate frames, client reads all in one recv.
        for tag in [b"aaaa", b"bbbb", b"cccc", b"dddd"] {
            server.try_send(tag).unwrap();
        }
        let mut big = [0u8; 64];
        let n = client.try_recv(&mut big).unwrap().unwrap();
        assert_eq!(&big[..n], b"aaaabbbbccccdddd");
    }

    #[cfg(unix)]
    #[test]
    fn nonblocking_wouldblock_and_backpressure_unblocks_on_drain() {
        let (mut server, mut client) = ShmClient::pair(4096).unwrap();
        client.set_nonblocking(true);
        server.set_nonblocking(true);

        let mut buf = [0u8; 32];
        assert_eq!(client.recv(&mut buf), Err(ShmError::WouldBlock));

        // Fill TX ring until WouldBlock.
        let payload = [0x5Au8; 512];
        let mut sent_total = 0usize;
        loop {
            match client.send(&payload) {
                Ok(n) => sent_total += n,
                Err(ShmError::WouldBlock) => break,
                Err(e) => panic!("unexpected send error: {e}"),
            }
        }
        assert!(sent_total > 0);
        assert!(!client.has_writable());

        // Drain from server; client becomes writable again and data matches byte-for-byte.
        let mut read_total = 0usize;
        let mut sink = [0u8; 4096];
        while let Some(n) = server.try_recv(&mut sink).unwrap() {
            assert!(sink[..n].iter().all(|&b| b == 0x5A));
            read_total += n;
        }
        assert_eq!(read_total, sent_total);
        assert!(client.has_writable());
        assert_eq!(client.send(b"after-drain"), Ok(11));
        let n = server.try_recv(&mut sink).unwrap().unwrap();
        assert_eq!(&sink[..n], b"after-drain");
    }

    #[cfg(unix)]
    #[test]
    fn disconnect_eof_drains_queued_bytes_first() {
        let (mut server, mut client) = ShmClient::pair(4096).unwrap();
        server.send_all(b"final-pg-ready").unwrap();
        server.close();

        let mut buf = [0u8; 64];
        let n = client.recv(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"final-pg-ready");
        assert_eq!(client.recv(&mut buf), Ok(0));
        assert_eq!(client.send(b"late"), Err(ShmError::PeerDisconnected));
    }

    #[cfg(unix)]
    #[test]
    fn blocking_recv_wakes_across_threads_and_handles_peer_drop() {
        let (mut server, mut client) = ShmClient::pair(4096).unwrap();
        let handle = std::thread::spawn(move || {
            let cons_parked_off = server.test_tx_offsets().cons_parked;
            // Wait deterministically until the client actually armed `cons_parked = 1` in SHM.
            let guard_start = std::time::Instant::now();
            while server
                .test_mapping()
                .atomic_u32(cons_parked_off)
                .unwrap()
                .load(Ordering::Acquire)
                == 0
            {
                assert!(
                    guard_start.elapsed() < Duration::from_secs(5),
                    "client never parked on empty RX ring"
                );
                std::thread::yield_now();
            }
            server.send_all(b"woken-by-doorbell").unwrap();
            // Wait until the client parks again waiting for the next frame, then close/drop.
            let guard_eof = std::time::Instant::now();
            while server
                .test_mapping()
                .atomic_u32(cons_parked_off)
                .unwrap()
                .load(Ordering::Acquire)
                == 0
            {
                assert!(
                    guard_eof.elapsed() < Duration::from_secs(5),
                    "client never parked for EOF"
                );
                std::thread::yield_now();
            }
            drop(server);
        });

        let mut buf = [0u8; 64];
        let n = client
            .recv_timeout(&mut buf, Duration::from_secs(5))
            .unwrap();
        assert_eq!(&buf[..n], b"woken-by-doorbell");
        let eof = client
            .recv_timeout(&mut buf, Duration::from_secs(5))
            .unwrap();
        assert_eq!(eof, 0);
        handle.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn corrupt_peer_index_and_bad_frame_magic_return_typed_errors() {
        let (server, mut client) = ShmClient::pair(4096).unwrap();
        let mut buf = [0u8; 64];

        // Corrupt TX tail past capacity -> CorruptIndex.
        server
            .test_mapping()
            .atomic_u64(server.test_tx_offsets().tail)
            .unwrap()
            .store(8192, Ordering::Release);
        assert_eq!(client.try_recv(&mut buf), Err(ShmError::CorruptIndex));

        // Corrupt frame magic -> CorruptFrame.
        let (server2, mut client2) = ShmClient::pair(4096).unwrap();
        let bad_hdr = [4u8, 0, 0, 0, 0xDE, 0xAD, 0xBE, 0xEF];
        server2
            .test_mapping()
            .copy_to_shm(server2.test_tx_offsets().data, &bad_hdr);
        server2
            .test_mapping()
            .atomic_u64(server2.test_tx_offsets().tail)
            .unwrap()
            .store(16, Ordering::Release);
        assert_eq!(client2.try_recv(&mut buf), Err(ShmError::CorruptFrame));

        // Valid magic, payload_len exceeding committed tail -> CorruptFrame.
        let (server3, mut client3) = ShmClient::pair(4096).unwrap();
        let mut over = [0u8; 8];
        over[0..4].copy_from_slice(&1024u32.to_le_bytes());
        over[4..8].copy_from_slice(&FRAME_MAGIC.to_le_bytes());
        server3
            .test_mapping()
            .copy_to_shm(server3.test_tx_offsets().data, &over);
        server3
            .test_mapping()
            .atomic_u64(server3.test_tx_offsets().tail)
            .unwrap()
            .store(16, Ordering::Release);
        assert_eq!(client3.try_recv(&mut buf), Err(ShmError::CorruptFrame));
    }

    #[cfg(unix)]
    #[test]
    fn discovery_rule_and_end_to_end_handshake_plus_c_abi() {
        use crate::c_api::{
            amphora_shm_close, amphora_shm_connect, amphora_shm_has_readable, amphora_shm_poll_fd,
            amphora_shm_recv, amphora_shm_send, amphora_shm_set_nonblocking,
        };
        use crate::interpose::discover_shm_path;
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        assert_eq!(
            discover_shm_path(Path::new("/tmp/pg/.s.PGSQL.5432"), None),
            Some(PathBuf::from("/tmp/pg/.s.PGSQL.5432.shm"))
        );
        assert_eq!(
            discover_shm_path(Path::new("/var/run/mDNSResponder"), None),
            None
        );
        assert_eq!(
            discover_shm_path(Path::new("/tmp/pg/.s.PGSQL.5432"), Some(OsStr::new("off"))),
            None
        );
        assert_eq!(
            discover_shm_path(
                Path::new("/tmp/pg/.s.PGSQL.5432"),
                Some(OsStr::new("/custom/override.shm"))
            ),
            Some(PathBuf::from("/custom/override.shm"))
        );

        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join(".s.PGSQL.15432.shm");

        let listener = bind_listener(&sock_path).unwrap();
        let server_thread = std::thread::spawn(move || {
            let ctrl = accept_one(&listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            let mut buf = [0u8; 64];
            let n = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n], b"ping-c-abi");
            io.send_blocking(
                &core,
                b"pong-c-abi",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
            core.close();
        });

        let c_path = std::ffi::CString::new(sock_path.to_str().unwrap()).unwrap();
        let conn = unsafe { amphora_shm_connect(c_path.as_ptr()) };
        assert!(!conn.is_null());
        assert!(unsafe { amphora_shm_poll_fd(conn) } >= 0);
        assert_eq!(unsafe { amphora_shm_set_nonblocking(conn, 0) }, 0);
        let sent = unsafe { amphora_shm_send(conn, b"ping-c-abi".as_ptr(), 10) };
        assert_eq!(sent, 10);
        let mut reply = [0u8; 32];
        let got = unsafe { amphora_shm_recv(conn, reply.as_mut_ptr(), reply.len()) };
        assert_eq!(got, 10);
        assert_eq!(&reply[..10], b"pong-c-abi");
        let eof = unsafe { amphora_shm_recv(conn, reply.as_mut_ptr(), reply.len()) };
        assert_eq!(eof, 0);
        assert_eq!(unsafe { amphora_shm_has_readable(conn) }, 1);
        unsafe { amphora_shm_close(conn) };

        server_thread.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn interposer_auto_upgrade_fallback_and_dup_close_lifecycle() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::os::fd::AsRawFd;

        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_dup,
            amphora_interpose_getsockopt, amphora_interpose_poll, amphora_interpose_recv,
            amphora_interpose_select, amphora_interpose_send, amphora_is_shm_fd, upgrade_count,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15433");
        let shm_path = dir.path().join(".s.PGSQL.15433.shm");

        // 1. Transparent fallback when `.shm` does not exist -> connects to plain UDS listener.
        let plain_uds = bind_listener(&uds_path).unwrap();
        let fallback_srv = std::thread::spawn(move || {
            let cli = accept_one(&plain_uds).unwrap();
            let mut msg = [0u8; 16];
            let mut pfd = libc::pollfd {
                fd: cli.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            unsafe { libc::poll(&raw mut pfd, 1, 5000) };
            let n = unsafe { libc::recv(cli.as_raw_fd(), msg.as_mut_ptr().cast(), msg.len(), 0) };
            assert_eq!(&msg[..usize::try_from(n).unwrap()], b"uds-only");
            let ack = unsafe { libc::send(cli.as_raw_fd(), b"ok".as_ptr().cast(), 2, 0) };
            assert_eq!(ack, 2);
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd_uds = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd_uds >= 0);
        let rc = unsafe { amphora_interpose_connect(fd_uds, (&raw const addr).cast(), addrlen) };
        assert_eq!(rc, 0);
        assert_eq!(
            amphora_is_shm_fd(fd_uds),
            0,
            "must fall back to UDS when .shm missing"
        );
        let n = unsafe { amphora_interpose_send(fd_uds, b"uds-only".as_ptr().cast(), 8, 0) };
        assert_eq!(n, 8);
        let mut ack = [0u8; 4];
        let got = unsafe { amphora_interpose_recv(fd_uds, ack.as_mut_ptr().cast(), ack.len(), 0) };
        assert_eq!(&ack[..usize::try_from(got).unwrap()], b"ok");
        assert_eq!(unsafe { amphora_interpose_close(fd_uds) }, 0);
        fallback_srv.join().unwrap();
        let _ = std::fs::remove_file(&uds_path);

        // 2. Auto-upgrade when sibling `.shm` exists + poll/select/getsockopt/dup/close.
        let shm_listener = bind_listener(&shm_path).unwrap();
        let shm_srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            let mut buf = [0u8; 64];
            let n = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n], b"hello-shm");
            io.send_blocking(
                &core,
                b"reply-shm",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
            // Wait for client close EOF.
            let eof = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(eof, 0);
        });

        let upgrades_before = upgrade_count();
        let fd_shm = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd_shm >= 0);
        let rc = unsafe { amphora_interpose_connect(fd_shm, (&raw const addr).cast(), addrlen) };
        assert_eq!(rc, 0);
        assert_eq!(amphora_is_shm_fd(fd_shm), 1);
        assert_eq!(upgrade_count(), upgrades_before + 1);

        // Verify getsockopt(SO_ERROR) reports 0.
        let mut so_err: libc::c_int = -1;
        let mut optlen = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        assert_eq!(
            unsafe {
                amphora_interpose_getsockopt(
                    fd_shm,
                    libc::SOL_SOCKET,
                    libc::SO_ERROR,
                    (&raw mut so_err).cast(),
                    &raw mut optlen,
                )
            },
            0
        );
        assert_eq!(so_err, 0);

        // Dup fd, send on original, wait with select + poll on dup, close original, recv on dup.
        let fd_dup = unsafe { amphora_interpose_dup(fd_shm) };
        assert!(fd_dup >= 0);
        assert_eq!(amphora_is_shm_fd(fd_dup), 1);

        let sent = unsafe { amphora_interpose_send(fd_shm, b"hello-shm".as_ptr().cast(), 9, 0) };
        assert_eq!(sent, 9);

        let mut pfd = libc::pollfd {
            fd: fd_dup,
            events: libc::POLLIN,
            revents: 0,
        };
        assert_eq!(unsafe { amphora_interpose_poll(&raw mut pfd, 1, 5000) }, 1);
        assert_ne!(pfd.revents & libc::POLLIN, 0);

        let mut rfds: libc::fd_set = unsafe { std::mem::zeroed() };
        unsafe { libc::FD_SET(fd_dup, &raw mut rfds) };
        let mut tv = libc::timeval {
            tv_sec: 1,
            tv_usec: 0,
        };
        assert_eq!(
            unsafe {
                amphora_interpose_select(
                    fd_dup + 1,
                    &raw mut rfds,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    &raw mut tv,
                )
            },
            1
        );
        assert!(unsafe { libc::FD_ISSET(fd_dup, &raw const rfds) });

        // Closing original fd must keep dup alive until dup also closes.
        assert_eq!(unsafe { amphora_interpose_close(fd_shm) }, 0);
        assert_eq!(amphora_is_shm_fd(fd_shm), 0);
        assert_eq!(amphora_is_shm_fd(fd_dup), 1);

        let mut out = [0u8; 32];
        let got = unsafe { amphora_interpose_recv(fd_dup, out.as_mut_ptr().cast(), out.len(), 0) };
        assert_eq!(got, 9);
        assert_eq!(&out[..9], b"reply-shm");

        assert_eq!(unsafe { amphora_interpose_close(fd_dup) }, 0);
        assert_eq!(amphora_is_shm_fd(fd_dup), 0);

        shm_srv.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn interposer_mixed_poll_writev_peek_fcntl_and_abrupt_ctrl_close_eof() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_fcntl_getfl,
            amphora_interpose_fcntl_setfl, amphora_interpose_ioctl_fionbio, amphora_interpose_poll,
            amphora_interpose_recv, amphora_interpose_writev,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15434");
        let shm_path = dir.path().join(".s.PGSQL.15434.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();

        let srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            let mut buf = [0u8; 64];
            let n = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n], b"part1-part2");
            io.send_blocking(
                &core,
                b"peek-me!",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
            // Simulate abrupt peer crash (SIGKILL): drop `core` WITHOUT setting `OFF_CLOSED_CREATOR`
            // by waiting until client drains `peek-me!`, then dropping `WakeChannel` fd directly.
            let rx_head = core.mapping.atomic_u64(core.tx.head).unwrap();
            let start = std::time::Instant::now();
            while rx_head.load(Ordering::Acquire) == 0 {
                assert!(start.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            // Drop closes the OS ctrl socket without setting `OFF_CLOSED_CREATOR`.
            drop(core);
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert_eq!(
            unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) },
            0
        );

        // Toggle O_NONBLOCK via fcntl and FIONBIO via ioctl and verify F_GETFL reflects it.
        assert_eq!(
            unsafe { amphora_interpose_fcntl_setfl(fd, libc::O_NONBLOCK) },
            0
        );
        assert_ne!(
            unsafe { amphora_interpose_fcntl_getfl(fd) } & libc::O_NONBLOCK,
            0
        );
        let mut zero: libc::c_int = 0;
        assert_eq!(
            unsafe { amphora_interpose_ioctl_fionbio(fd, &raw mut zero) },
            0
        );
        assert_eq!(
            unsafe { amphora_interpose_fcntl_getfl(fd) } & libc::O_NONBLOCK,
            0
        );

        // writev across 2 iovecs.
        let iovs = [
            libc::iovec {
                iov_base: b"part1-".as_ptr().cast_mut().cast(),
                iov_len: 6,
            },
            libc::iovec {
                iov_base: b"part2".as_ptr().cast_mut().cast(),
                iov_len: 5,
            },
        ];
        assert_eq!(
            unsafe { amphora_interpose_writev(fd, iovs.as_ptr(), 2) },
            11
        );

        // Mixed poll: SHM fd + regular OS pipe fd together.
        let mut pipe_fds = [-1i32; 2];
        assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);
        let mut pfds = [
            libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: pipe_fds[0],
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        assert_eq!(
            unsafe { amphora_interpose_poll(pfds.as_mut_ptr(), 2, 5000) },
            1
        );
        assert_ne!(pfds[0].revents & libc::POLLIN, 0);
        assert_eq!(pfds[1].revents, 0);

        // MSG_PEEK reads without consuming, then regular recv consumes all 8 bytes.
        let mut peek_buf = [0u8; 4];
        assert_eq!(
            unsafe { amphora_interpose_recv(fd, peek_buf.as_mut_ptr().cast(), 4, libc::MSG_PEEK) },
            4
        );
        assert_eq!(&peek_buf, b"peek");
        let mut full_buf = [0u8; 16];
        assert_eq!(
            unsafe { amphora_interpose_recv(fd, full_buf.as_mut_ptr().cast(), 16, 0) },
            8
        );
        assert_eq!(&full_buf[..8], b"peek-me!");

        // Next poll/recv observes abrupt peer ctrl EOF without hanging.
        let mut eof_pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        assert_eq!(
            unsafe { amphora_interpose_poll(&raw mut eof_pfd, 1, 5000) },
            1
        );
        assert_ne!(eof_pfd.revents & libc::POLLIN, 0);
        assert_eq!(
            unsafe { amphora_interpose_recv(fd, full_buf.as_mut_ptr().cast(), 16, 0) },
            0
        );

        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }
        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();
    }

    #[test]
    fn discovery_loopback_and_fortify_bounds_validation() {
        use crate::discovery::{
            ConnectTarget, FortifyError, ShmEnvConfig, parse_ipv4_loopback, parse_ipv6_loopback,
            resolve_candidates, validate_fortify_array, validate_fortify_bytes,
        };

        assert_eq!(
            parse_ipv4_loopback(5432u16.to_be_bytes(), [127, 0, 0, 1]),
            Some(5432)
        );
        assert_eq!(
            parse_ipv4_loopback(0u16.to_be_bytes(), [127, 0, 0, 1]),
            None
        );
        assert_eq!(
            parse_ipv4_loopback(5432u16.to_be_bytes(), [10, 0, 0, 1]),
            None
        );
        assert_eq!(
            parse_ipv4_loopback(5432u16.to_be_bytes(), [127, 0, 0, 2]),
            None
        );

        let mut v6_lo = [0u8; 16];
        v6_lo[15] = 1;
        assert_eq!(
            parse_ipv6_loopback(15432u16.to_be_bytes(), v6_lo),
            Some(15432)
        );
        let v4_mapped = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF, 127, 0, 0, 1];
        assert_eq!(
            parse_ipv6_loopback(5432u16.to_be_bytes(), v4_mapped),
            Some(5432)
        );
        let mut v6_other = [0u8; 16];
        v6_other[0] = 0x20;
        assert_eq!(parse_ipv6_loopback(5432u16.to_be_bytes(), v6_other), None);

        // Explicit AMPHORA_PG_SHM override upgrades loopback TCP and UDS sockets.
        let explicit = ShmEnvConfig::from_values(
            Some(OsStr::new("/custom/pg.shm")),
            None,
            vec![PathBuf::from("/tmp")],
        );
        assert_eq!(
            resolve_candidates(&ConnectTarget::LoopbackTcp { port: 5432 }, &explicit),
            vec![PathBuf::from("/custom/pg.shm")]
        );
        assert_eq!(
            resolve_candidates(
                &ConnectTarget::UnixSocket(PathBuf::from("/run/postgresql/.s.PGSQL.5432")),
                &explicit
            ),
            vec![PathBuf::from("/custom/pg.shm")]
        );
        // Never double-upgrade `.s.PGSQL.<port>.shm` sockets!
        assert!(
            resolve_candidates(
                &ConnectTarget::UnixSocket(PathBuf::from("/run/postgresql/.s.PGSQL.5432.shm")),
                &explicit
            )
            .is_empty()
        );

        // Auto loopback searches AMPHORA_PG_SHM_DIR first, then platform PG dirs, deduplicated.
        let auto = ShmEnvConfig::from_values(
            None,
            Some(OsStr::new("/srv/shm")),
            vec![
                PathBuf::from("/run/postgresql"),
                PathBuf::from("/var/run/postgresql"),
                PathBuf::from("/srv/shm"),
                PathBuf::from("/tmp"),
            ],
        );
        assert_eq!(
            resolve_candidates(&ConnectTarget::LoopbackTcp { port: 6432 }, &auto),
            vec![
                PathBuf::from("/srv/shm/.s.PGSQL.6432.shm"),
                PathBuf::from("/run/postgresql/.s.PGSQL.6432.shm"),
                PathBuf::from("/var/run/postgresql/.s.PGSQL.6432.shm"),
                PathBuf::from("/tmp/.s.PGSQL.6432.shm"),
            ]
        );

        let disabled = ShmEnvConfig::from_values(Some(OsStr::new("OFF")), None, vec![]);
        assert!(
            resolve_candidates(&ConnectTarget::LoopbackTcp { port: 5432 }, &disabled).is_empty()
        );

        // _FORTIFY_SOURCE checks.
        assert_eq!(validate_fortify_bytes(64, 64), Ok(()));
        assert_eq!(validate_fortify_bytes(32, 64), Ok(()));
        assert_eq!(
            validate_fortify_bytes(65, 64),
            Err(FortifyError::BufferOverflow {
                requested: 65,
                buflen: 64
            })
        );
        assert_eq!(validate_fortify_array(4, 8, 32), Ok(()));
        assert_eq!(
            validate_fortify_array(5, 8, 32),
            Err(FortifyError::BufferOverflow {
                requested: 40,
                buflen: 32
            })
        );
        assert_eq!(
            validate_fortify_array(usize::MAX, 8, usize::MAX),
            Err(FortifyError::SizeOverflow {
                count: usize::MAX,
                elem_size: 8
            })
        );
    }

    #[test]
    fn epoll_interest_state_machine_level_et_oneshot_and_bounds() {
        use crate::epoll_state::{
            EPOLL_CTL_ADD, EPOLL_CTL_DEL, EPOLL_CTL_MOD, EPOLLERR, EPOLLET, EPOLLHUP, EPOLLIN,
            EPOLLONESHOT, EPOLLOUT, EPOLLRDHUP, EpollError, EpollInterestSet, RingReadiness,
            decode_doorbell_tag, doorbell_tag,
        };

        assert_eq!(
            decode_doorbell_tag(0x1234_5679, doorbell_tag(0x1234_5679, 42)),
            Some(42)
        );
        assert_eq!(
            decode_doorbell_tag(0x1234_5679, doorbell_tag(0x9999_0001, 42)),
            None
        );

        let mut set = EpollInterestSet::new(2);
        assert_eq!(
            set.ctl(EPOLL_CTL_ADD, 10, 1, EPOLLIN | EPOLLRDHUP, 0xAA),
            Ok(())
        );
        assert_eq!(
            set.ctl(EPOLL_CTL_ADD, 10, 1, EPOLLIN, 0xAA),
            Err(EpollError::AlreadyExists)
        );
        assert_eq!(
            set.ctl(EPOLL_CTL_ADD, 11, 2, EPOLLIN | EPOLLET, 0xBB),
            Ok(())
        );
        assert_eq!(
            set.ctl(EPOLL_CTL_ADD, 12, 3, EPOLLIN, 0xCC),
            Err(EpollError::CapacityExceeded)
        );
        assert_eq!(set.ctl(99, 10, 1, 0, 0), Err(EpollError::InvalidOp));

        let readable = RingReadiness {
            has_readable: true,
            has_unread_bytes: true,
            has_writable: true,
            peer_closed: false,
            rx_tail: 16,
            tx_head: 0,
        };
        let mut fired = Vec::new();
        set.collect_ready(8, |_, _| Some(readable), &mut fired);
        assert_eq!(fired.len(), 2);
        assert_eq!(fired[0].data, 0xAA);
        assert_eq!(fired[0].events, EPOLLIN);
        assert_eq!(fired[1].data, 0xBB);
        assert_eq!(fired[1].events, EPOLLIN);

        // Second poll with unchanged rx_tail: level-triggered fd=10 fires again, EPOLLET fd=11 does not.
        fired.clear();
        set.collect_ready(8, |_, _| Some(readable), &mut fired);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].fd, 10);

        // New data arrives (rx_tail advances 16 -> 32): EPOLLET fd=11 fires again!
        let readable_more = RingReadiness {
            rx_tail: 32,
            ..readable
        };
        fired.clear();
        set.collect_ready(8, |_, _| Some(readable_more), &mut fired);
        assert_eq!(fired.len(), 2);

        // EPOLLONESHOT fires once, disarms, and re-arms on EPOLL_CTL_MOD.
        assert_eq!(
            set.ctl(
                EPOLL_CTL_MOD,
                10,
                1,
                EPOLLIN | EPOLLOUT | EPOLLONESHOT,
                0x1111
            ),
            Ok(())
        );
        fired.clear();
        set.collect_ready(
            8,
            |fd, _| if fd == 10 { Some(readable_more) } else { None },
            &mut fired,
        );
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].events, EPOLLIN | EPOLLOUT);
        assert_eq!(fired[0].data, 0x1111);
        // Stale fd=11 (probe returned None) was pruned automatically.
        assert!(!set.contains_fd(11));

        // Disarmed oneshot must not fire again until MOD.
        fired.clear();
        set.collect_ready(8, |_, _| Some(readable_more), &mut fired);
        assert!(fired.is_empty());

        // Peer EOF reports EPOLLIN | EPOLLHUP | EPOLLRDHUP | EPOLLERR after re-arming with MOD.
        assert_eq!(
            set.ctl(
                EPOLL_CTL_MOD,
                10,
                1,
                EPOLLIN | EPOLLOUT | EPOLLRDHUP,
                0x2222
            ),
            Ok(())
        );
        let eof_snap = RingReadiness {
            has_readable: true,
            has_unread_bytes: false,
            has_writable: true,
            peer_closed: true,
            rx_tail: 32,
            tx_head: 0,
        };
        fired.clear();
        set.collect_ready(8, |_, _| Some(eof_snap), &mut fired);
        assert_eq!(fired.len(), 1);
        assert_eq!(
            fired[0].events,
            EPOLLIN | EPOLLOUT | EPOLLHUP | EPOLLRDHUP | EPOLLERR
        );

        assert_eq!(set.ctl(EPOLL_CTL_DEL, 10, 1, 0, 0), Ok(()));
        assert_eq!(
            set.ctl(EPOLL_CTL_DEL, 10, 1, 0, 0),
            Err(EpollError::NotFound)
        );
    }

    #[test]
    fn pe64_synthetic_iat_and_export_parser_matches_names_ordinals_and_rejects_corrupt() {
        use crate::pe_iat::{
            HookTarget, IMAGE_DOS_SIGNATURE, IMAGE_NT_OPTIONAL_HDR64_MAGIC, IMAGE_NT_SIGNATURE,
            IMAGE_ORDINAL_FLAG64, ImportDllKind, PeError, parse_pe64_image_size,
            resolve_pe64_export_ordinal, scan_pe64_imports, winsock_target_from_ordinal,
        };

        // Verify all 13 fixed Winsock2 BSD ordinals.
        let expected_ords = [
            (3u16, HookTarget::CloseSocket),
            (4, HookTarget::Connect),
            (5, HookTarget::GetPeerName),
            (6, HookTarget::GetSockName),
            (7, HookTarget::GetSockOpt),
            (12, HookTarget::IoctlSocket),
            (16, HookTarget::Recv),
            (17, HookTarget::RecvFrom),
            (18, HookTarget::Select),
            (19, HookTarget::Send),
            (20, HookTarget::SendTo),
            (21, HookTarget::SetSockOpt),
            (22, HookTarget::Shutdown),
        ];
        for (ord, target) in expected_ords {
            assert_eq!(winsock_target_from_ordinal(ord), Some(target));
        }
        assert_eq!(winsock_target_from_ordinal(1), None);
        assert_eq!(winsock_target_from_ordinal(8), None);

        // Build a valid synthetic PE32+ image (8 KiB) with:
        // - Export directory at 0x0400 mapping ordinal 4 -> "connect" and ordinal 16 -> "recv"
        // - Import directory at 0x0600 with 4 descriptors:
        //   1. "WS2_32.DLL" (case-insensitive): name imports ("WSAConnect", "WSAPoll",
        //      "WSAEventSelect", "WSAWaitForMultipleEvents", "WSAEnumNetworkEvents", "htons")
        //      + ordinal imports (@4 connect, @12 ioctlsocket, @18 select, @19 send, @3 closesocket)
        //   2. "api-ms-win-core-libraryloader-l1-2-0.dll": "LoadLibraryW", "LoadLibraryExW"
        //   3. "WSOCK32.dll" with OriginalFirstThunk == 0 (bound IAT fallback range)
        //   4. "USER32.dll" (unhooked DLL -> ignored)
        let mut img = vec![0u8; 8192];
        let write_u16 = |buf: &mut [u8], off: usize, v: u16| {
            buf[off..off + 2].copy_from_slice(&v.to_le_bytes());
        };
        let write_u32 = |buf: &mut [u8], off: usize, v: u32| {
            buf[off..off + 4].copy_from_slice(&v.to_le_bytes());
        };
        let write_u64 = |buf: &mut [u8], off: usize, v: u64| {
            buf[off..off + 8].copy_from_slice(&v.to_le_bytes());
        };
        let write_cstr = |buf: &mut [u8], off: usize, s: &str| {
            buf[off..off + s.len()].copy_from_slice(s.as_bytes());
            buf[off + s.len()] = 0;
        };

        // DOS header -> PE header at 0x80.
        write_u16(&mut img, 0, IMAGE_DOS_SIGNATURE);
        write_u32(&mut img, 0x3C, 0x80);
        // NT headers (PE\0\0 + 20-byte FileHeader + OptionalHeader64 at 0x98).
        write_u32(&mut img, 0x80, IMAGE_NT_SIGNATURE);
        let opt = 0x80 + 4 + 20;
        write_u16(&mut img, opt, IMAGE_NT_OPTIONAL_HDR64_MAGIC);
        write_u32(&mut img, opt + 56, 8192); // SizeOfImage
        write_u32(&mut img, opt + 108, 16); // NumberOfRvaAndSizes
        // DataDirectory[0] = Export (0x400, 0x100), DataDirectory[1] = Import (0x600, 0x100).
        write_u32(&mut img, opt + 112, 0x400);
        write_u32(&mut img, opt + 116, 0x100);
        write_u32(&mut img, opt + 120, 0x600);
        write_u32(&mut img, opt + 124, 0x100);

        // Synthetic export directory at 0x400 (Base=1, 2 named exports: ord 4="connect", ord 16="recv").
        write_u32(&mut img, 0x400 + 16, 1); // Base
        write_u32(&mut img, 0x400 + 24, 2); // NumberOfNames
        write_u32(&mut img, 0x400 + 32, 0x440); // AddressOfNames
        write_u32(&mut img, 0x400 + 36, 0x450); // AddressOfNameOrdinals
        write_u32(&mut img, 0x440, 0x460);
        write_u32(&mut img, 0x444, 0x470);
        write_u16(&mut img, 0x450, 3); // 1 + 3 = ordinal 4
        write_u16(&mut img, 0x452, 15); // 1 + 15 = ordinal 16
        write_cstr(&mut img, 0x460, "connect");
        write_cstr(&mut img, 0x470, "recv");

        assert_eq!(parse_pe64_image_size(&img), Ok(8192));
        assert_eq!(resolve_pe64_export_ordinal(&img, 4), Ok(Some("connect")));
        assert_eq!(resolve_pe64_export_ordinal(&img, 16), Ok(Some("recv")));
        assert_eq!(resolve_pe64_export_ordinal(&img, 99), Ok(None));

        // Strings area starting at 0x1000.
        let mut cursor = 0x1000usize;
        let put_str = |buf: &mut [u8], cur: &mut usize, s: &str| -> u32 {
            let at = *cur;
            buf[at..at + s.len()].copy_from_slice(s.as_bytes());
            buf[at + s.len()] = 0;
            *cur += s.len() + 1;
            at as u32
        };
        let put_hint_name = |buf: &mut [u8], cur: &mut usize, s: &str| -> u64 {
            *cur = (*cur + 1) & !1;
            let at = *cur;
            buf[at..at + 2].copy_from_slice(&0u16.to_le_bytes());
            buf[at + 2..at + 2 + s.len()].copy_from_slice(s.as_bytes());
            buf[at + 2 + s.len()] = 0;
            *cur += 2 + s.len() + 1;
            at as u64
        };

        let dll_ws2 = put_str(&mut img, &mut cursor, "WS2_32.DLL");
        let dll_k32 = put_str(
            &mut img,
            &mut cursor,
            "api-ms-win-core-libraryloader-l1-2-0.dll",
        );
        let dll_wsock = put_str(&mut img, &mut cursor, "WSOCK32.dll");
        let dll_user = put_str(&mut img, &mut cursor, "USER32.dll");

        // Descriptor 0: WS2_32.DLL (INT at 0x800, IAT at 0x900).
        write_u32(&mut img, 0x600, 0x800);
        write_u32(&mut img, 0x600 + 12, dll_ws2);
        write_u32(&mut img, 0x600 + 16, 0x900);
        let ws2_thunks = [
            put_hint_name(&mut img, &mut cursor, "WSAConnect"),
            put_hint_name(&mut img, &mut cursor, "WSAPoll"),
            put_hint_name(&mut img, &mut cursor, "WSAEventSelect"),
            put_hint_name(&mut img, &mut cursor, "WSAWaitForMultipleEvents"),
            put_hint_name(&mut img, &mut cursor, "WSAEnumNetworkEvents"),
            put_hint_name(&mut img, &mut cursor, "htons"), // unhooked
            IMAGE_ORDINAL_FLAG64 | 4,                      // connect
            IMAGE_ORDINAL_FLAG64 | 12,                     // ioctlsocket
            IMAGE_ORDINAL_FLAG64 | 18,                     // select
            IMAGE_ORDINAL_FLAG64 | 19,                     // send
            IMAGE_ORDINAL_FLAG64 | 3,                      // closesocket
            0,
        ];
        for (i, &t) in ws2_thunks.iter().enumerate() {
            write_u64(&mut img, 0x800 + i * 8, t);
            write_u64(
                &mut img,
                0x900 + i * 8,
                if t == 0 { 0 } else { 0x7FF0_0000 + i as u64 },
            );
        }

        // Descriptor 1: LoadLibrary API-set (INT at 0xA00, IAT at 0xB00).
        write_u32(&mut img, 0x600 + 20, 0xA00);
        write_u32(&mut img, 0x600 + 20 + 12, dll_k32);
        write_u32(&mut img, 0x600 + 20 + 16, 0xB00);
        let k32_thunks = [
            put_hint_name(&mut img, &mut cursor, "LoadLibraryW"),
            put_hint_name(&mut img, &mut cursor, "LoadLibraryExW"),
            put_hint_name(&mut img, &mut cursor, "FreeLibrary"),
            0,
        ];
        for (i, &t) in k32_thunks.iter().enumerate() {
            write_u64(&mut img, 0xA00 + i * 8, t);
            write_u64(
                &mut img,
                0xB00 + i * 8,
                if t == 0 { 0 } else { 0x7FF1_0000 + i as u64 },
            );
        }

        // Descriptor 2: WSOCK32.dll with OriginalFirstThunk == 0 -> bound range at 0xC00.
        write_u32(&mut img, 0x600 + 40, 0);
        write_u32(&mut img, 0x600 + 40 + 12, dll_wsock);
        write_u32(&mut img, 0x600 + 40 + 16, 0xC00);

        // Descriptor 3: USER32.dll -> ignored.
        write_u32(&mut img, 0x600 + 60, 0xD00);
        write_u32(&mut img, 0x600 + 60 + 12, dll_user);
        write_u32(&mut img, 0x600 + 60 + 16, 0xD80);

        let scan = scan_pe64_imports(&img, |ord| {
            resolve_pe64_export_ordinal(&img, ord).ok().flatten()
        })
        .unwrap();

        assert_eq!(scan.bound_ranges.len(), 1);
        assert_eq!(scan.bound_ranges[0].dll, ImportDllKind::Winsock);
        assert_eq!(scan.bound_ranges[0].first_thunk_rva, 0xC00);

        let got_pairs: Vec<(usize, HookTarget)> =
            scan.patches.iter().map(|p| (p.iat_rva, p.target)).collect();
        assert_eq!(
            got_pairs,
            vec![
                (0x900, HookTarget::WsaConnect),
                (0x908, HookTarget::WsaPoll),
                (0x910, HookTarget::WsaEventSelect),
                (0x918, HookTarget::WsaWaitForMultipleEvents),
                (0x920, HookTarget::WsaEnumNetworkEvents),
                // slot 5 (0x928) was `htons` -> skipped
                (0x930, HookTarget::Connect),
                (0x938, HookTarget::IoctlSocket),
                (0x940, HookTarget::Select),
                (0x948, HookTarget::Send),
                (0x950, HookTarget::CloseSocket),
                (0xB00, HookTarget::LoadLibraryW),
                (0xB08, HookTarget::LoadLibraryExW),
            ]
        );

        // Corrupt / hostile images return typed PeError without panicking.
        assert_eq!(
            scan_pe64_imports(&[0u8; 4], |_| None),
            Err(PeError::BadDosMagic)
        );
        let mut bad_nt = img.clone();
        bad_nt[0x80] = 0;
        assert_eq!(
            scan_pe64_imports(&bad_nt, |_| None),
            Err(PeError::BadNtSignature)
        );
        let mut pe32 = img.clone();
        write_u16(&mut pe32, opt, 0x010B); // PE32 (32-bit), not PE32+
        assert_eq!(scan_pe64_imports(&pe32, |_| None), Err(PeError::NotPe64));
        assert_eq!(
            scan_pe64_imports(&img[..32], |_| None),
            Err(PeError::Truncated)
        );
    }

    #[test]
    fn launcher_cli_library_resolution_env_merge_and_win32_quoting() {
        use std::ffi::OsString;

        use crate::launcher::{
            LaunchError, LauncherAction, build_win32_cmdline, parse_launcher_args,
            prepend_colon_list, quote_win32_arg, resolve_shim_library,
        };

        let argv = |items: &[&str]| -> Vec<OsString> { items.iter().map(OsString::from).collect() };

        assert_eq!(
            parse_launcher_args(&argv(&["--help"])),
            Ok(LauncherAction::Help)
        );
        assert_eq!(
            parse_launcher_args(&argv(&["-h"])),
            Ok(LauncherAction::Help)
        );
        assert_eq!(
            parse_launcher_args(&argv(&[])),
            Err(LaunchError::MissingCommand)
        );
        assert_eq!(
            parse_launcher_args(&argv(&["--shm"])),
            Err(LaunchError::MissingValue {
                flag: "--shm".to_owned()
            })
        );
        assert_eq!(
            parse_launcher_args(&argv(&["--bogus", "psql"])),
            Err(LaunchError::UnknownFlag {
                flag: "--bogus".to_owned()
            })
        );

        let parsed = parse_launcher_args(&argv(&[
            "--shm",
            "/tmp/.s.PGSQL.5432.shm",
            "--shm-dir",
            "/run/postgresql",
            "--log",
            "--",
            "psql",
            "-h",
            "127.0.0.1",
            "-c",
            "SELECT 1",
        ]))
        .unwrap();
        let LauncherAction::Run(cfg) = parsed else {
            panic!("expected Run");
        };
        assert_eq!(cfg.shm_path, Some(OsString::from("/tmp/.s.PGSQL.5432.shm")));
        assert_eq!(cfg.shm_dir, Some(OsString::from("/run/postgresql")));
        assert!(cfg.log);
        assert_eq!(cfg.command, OsString::from("psql"));
        assert_eq!(cfg.args, argv(&["-h", "127.0.0.1", "-c", "SELECT 1"]));

        // Library lookup checks sibling first, then ../lib, and reports searched paths on miss.
        let found = resolve_shim_library(
            Some(Path::new("/usr/local/bin/amphora-pq-shm-run")),
            None,
            None,
            "libamphora_pq_shm.so",
            |p| p == Path::new("/usr/local/lib/libamphora_pq_shm.so"),
        );
        assert_eq!(
            found,
            Ok(PathBuf::from("/usr/local/lib/libamphora_pq_shm.so"))
        );

        let miss = resolve_shim_library(
            Some(Path::new("/opt/bin/amphora-pq-shm-run")),
            None,
            None,
            "amphora_pq_shm.dll",
            |_| false,
        );
        assert_eq!(
            miss,
            Err(LaunchError::LibraryNotFound {
                searched: vec![
                    PathBuf::from("/opt/bin/amphora_pq_shm.dll"),
                    PathBuf::from("/opt/lib/amphora_pq_shm.dll"),
                ]
            })
        );

        // Preload env merge preserves existing entries and avoids duplicates.
        assert_eq!(
            prepend_colon_list(None, OsStr::new("/a/lib.so")),
            OsString::from("/a/lib.so")
        );
        assert_eq!(
            prepend_colon_list(Some(OsStr::new("/b/other.so")), OsStr::new("/a/lib.so")),
            OsString::from("/a/lib.so:/b/other.so")
        );
        assert_eq!(
            prepend_colon_list(
                Some(OsStr::new("/b/other.so:/a/lib.so")),
                OsStr::new("/a/lib.so")
            ),
            OsString::from("/b/other.so:/a/lib.so")
        );

        // Win32 CommandLineToArgvW quoting.
        assert_eq!(quote_win32_arg("psql.exe"), "psql.exe");
        assert_eq!(quote_win32_arg("SELECT 1"), "\"SELECT 1\"");
        assert_eq!(quote_win32_arg(r#"a "b" c\"#), r#""a \"b\" c\\""#);
        assert_eq!(
            build_win32_cmdline(
                OsStr::new(r"C:\Program Files\pg\psql.exe"),
                &argv(&["-c", "SELECT 1"])
            ),
            r#""C:\Program Files\pg\psql.exe" -c "SELECT 1""#
        );
    }

    #[cfg(unix)]
    #[test]
    fn interposer_loopback_tcp_upgrade_fallback_and_posix_socket_surface() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_getpeername,
            amphora_interpose_pselect, amphora_interpose_readv, amphora_interpose_recvmsg,
            amphora_interpose_sendmsg, amphora_interpose_setsockopt, amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        // 1. Bind a real loopback TCP listener with no matching `.shm` -> transparent TCP fallback.
        let tcp_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tcp_port = tcp_listener.local_addr().unwrap().port();
        let tcp_srv = std::thread::spawn(move || {
            use std::io::{Read, Write};
            let (mut s, _) = tcp_listener.accept().unwrap();
            let mut buf = [0u8; 8];
            s.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"tcp-fall");
            s.write_all(b"ok").unwrap();
        });

        let mut sin: libc::sockaddr_in = unsafe { std::mem::zeroed() };
        sin.sin_family = libc::AF_INET as libc::sa_family_t;
        sin.sin_port = tcp_port.to_be();
        sin.sin_addr = libc::in_addr {
            s_addr: u32::from_be_bytes([127, 0, 0, 1]).to_be(),
        };
        let sin_len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;

        let fd_tcp = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
        assert!(fd_tcp >= 0);
        assert_eq!(
            unsafe { amphora_interpose_connect(fd_tcp, (&raw const sin).cast(), sin_len) },
            0
        );
        assert_eq!(
            amphora_is_shm_fd(fd_tcp),
            0,
            "loopback TCP with no .shm must fall back to TCP"
        );
        assert_eq!(
            unsafe { libc::send(fd_tcp, b"tcp-fall".as_ptr().cast(), 8, 0) },
            8
        );
        let mut ack = [0u8; 2];
        assert_eq!(
            unsafe { libc::recv(fd_tcp, ack.as_mut_ptr().cast(), 2, 0) },
            2
        );
        assert_eq!(&ack, b"ok");
        assert_eq!(unsafe { amphora_interpose_close(fd_tcp) }, 0);
        tcp_srv.join().unwrap();

        // 2. Loopback TCP upgrade via AMPHORA_PG_SHM_DIR + setsockopt(TCP_NODELAY) + getpeername
        //    + sendmsg/recvmsg/readv/pselect + sendmsg ancillary EOPNOTSUPP refusal.
        let dir = tempfile::tempdir().unwrap();
        let shm_port: u16 = 25439;
        let shm_path = dir.path().join(format!(".s.PGSQL.{shm_port}.shm"));
        let shm_listener = bind_listener(&shm_path).unwrap();

        let shm_srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            let mut buf = [0u8; 64];
            let n = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n], b"msgA-msgB");
            io.send_blocking(
                &core,
                b"reply-1234",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
            io.send_blocking(
                &core,
                b"tail-5678",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
            let eof = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(eof, 0);
        });

        let prev_dir = std::env::var_os("AMPHORA_PG_SHM_DIR");
        unsafe { std::env::set_var("AMPHORA_PG_SHM_DIR", dir.path()) };

        let mut sin_shm: libc::sockaddr_in = unsafe { std::mem::zeroed() };
        sin_shm.sin_family = libc::AF_INET as libc::sa_family_t;
        sin_shm.sin_port = shm_port.to_be();
        sin_shm.sin_addr = libc::in_addr {
            s_addr: u32::from_be_bytes([127, 0, 0, 1]).to_be(),
        };

        let fd_lo = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
        let rc = unsafe { amphora_interpose_connect(fd_lo, (&raw const sin_shm).cast(), sin_len) };
        match prev_dir {
            Some(v) => unsafe { std::env::set_var("AMPHORA_PG_SHM_DIR", v) },
            None => unsafe { std::env::remove_var("AMPHORA_PG_SHM_DIR") },
        }
        assert_eq!(rc, 0);
        assert_eq!(amphora_is_shm_fd(fd_lo), 1);

        // TCP_NODELAY and SO_KEEPALIVE succeed cleanly on upgraded loopback SHM sockets.
        let one: libc::c_int = 1;
        let optlen = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        assert_eq!(
            unsafe {
                amphora_interpose_setsockopt(
                    fd_lo,
                    libc::IPPROTO_TCP,
                    libc::TCP_NODELAY,
                    (&raw const one).cast(),
                    optlen,
                )
            },
            0
        );
        assert_eq!(
            unsafe {
                amphora_interpose_setsockopt(
                    fd_lo,
                    libc::SOL_SOCKET,
                    libc::SO_KEEPALIVE,
                    (&raw const one).cast(),
                    optlen,
                )
            },
            0
        );

        // getpeername returns the preserved AF_INET 127.0.0.1:<shm_port> address.
        let mut peer_out: libc::sockaddr_in = unsafe { std::mem::zeroed() };
        let mut peer_len = sin_len;
        assert_eq!(
            unsafe {
                amphora_interpose_getpeername(fd_lo, (&raw mut peer_out).cast(), &raw mut peer_len)
            },
            0
        );
        assert_eq!(i32::from(peer_out.sin_family), libc::AF_INET);
        assert_eq!(u16::from_be(peer_out.sin_port), shm_port);

        // sendmsg with ancillary control data is refused cleanly with EOPNOTSUPP.
        let mut dummy_ctrl = [0u8; 16];
        let mut bad_msg: libc::msghdr = unsafe { std::mem::zeroed() };
        bad_msg.msg_control = dummy_ctrl.as_mut_ptr().cast();
        bad_msg.msg_controllen = 16;
        assert_eq!(
            unsafe { amphora_interpose_sendmsg(fd_lo, &raw const bad_msg, 0) },
            -1
        );
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EOPNOTSUPP)
        );

        // sendmsg across 2 iovecs.
        let mut send_iov = [
            libc::iovec {
                iov_base: b"msgA-".as_ptr().cast_mut().cast(),
                iov_len: 5,
            },
            libc::iovec {
                iov_base: b"msgB".as_ptr().cast_mut().cast(),
                iov_len: 4,
            },
        ];
        let mut ok_msg: libc::msghdr = unsafe { std::mem::zeroed() };
        ok_msg.msg_iov = send_iov.as_mut_ptr();
        ok_msg.msg_iovlen = 2;
        assert_eq!(
            unsafe { amphora_interpose_sendmsg(fd_lo, &raw const ok_msg, 0) },
            9
        );

        // Wait with pselect, then read via readv and recvmsg.
        let mut rfds: libc::fd_set = unsafe { std::mem::zeroed() };
        unsafe { libc::FD_SET(fd_lo, &raw mut rfds) };
        let ts = libc::timespec {
            tv_sec: 5,
            tv_nsec: 0,
        };
        assert_eq!(
            unsafe {
                amphora_interpose_pselect(
                    fd_lo + 1,
                    &raw mut rfds,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    &raw const ts,
                    std::ptr::null(),
                )
            },
            1
        );
        assert!(unsafe { libc::FD_ISSET(fd_lo, &raw const rfds) });

        let mut p1 = [0u8; 6];
        let mut p2 = [0u8; 4];
        let read_iov = [
            libc::iovec {
                iov_base: p1.as_mut_ptr().cast(),
                iov_len: p1.len(),
            },
            libc::iovec {
                iov_base: p2.as_mut_ptr().cast(),
                iov_len: p2.len(),
            },
        ];
        let got_readv = unsafe { amphora_interpose_readv(fd_lo, read_iov.as_ptr(), 2) };
        assert_eq!(got_readv, 10);
        assert_eq!(&p1, b"reply-");
        assert_eq!(&p2, b"1234");

        let mut rbuf = [0u8; 16];
        let mut recv_iov = [libc::iovec {
            iov_base: rbuf.as_mut_ptr().cast(),
            iov_len: rbuf.len(),
        }];
        let mut rmsg: libc::msghdr = unsafe { std::mem::zeroed() };
        rmsg.msg_iov = recv_iov.as_mut_ptr();
        rmsg.msg_iovlen = 1;
        let got_recvmsg = unsafe { amphora_interpose_recvmsg(fd_lo, &raw mut rmsg, 0) };
        assert_eq!(got_recvmsg, 9);
        assert_eq!(&rbuf[..9], b"tail-5678");

        assert_eq!(unsafe { amphora_interpose_close(fd_lo) }, 0);
        shm_srv.join().unwrap();
    }

    #[test]
    fn discovery_port_scoping_tls_bypass_and_launcher_arg_inference() {
        use std::ffi::OsString;

        use crate::discovery::{
            CandidateTrust, ConnectTarget, DEFAULT_PG_PORT, ShmCandidate, ShmEnvConfig,
            parse_pg_port_from_socket_name, parse_proc_net_tcp_listen_inode,
            parse_proc_socket_link_inode, resolve_typed_candidates, sslmode_requires_tls,
        };
        use crate::launcher::{
            InferredPgArgs, LaunchError, LauncherAction, infer_pg_args, parse_launcher_args,
        };

        assert_eq!(DEFAULT_PG_PORT, 5432);
        assert_eq!(
            parse_pg_port_from_socket_name(Path::new("/tmp/.s.PGSQL.15432.shm")),
            Some(15432)
        );
        assert_eq!(
            parse_pg_port_from_socket_name(Path::new("/tmp/.s.PGSQL.0.shm")),
            None
        );
        assert_eq!(
            parse_pg_port_from_socket_name(Path::new("/tmp/custom.shm")),
            None
        );

        assert!(sslmode_requires_tls(Some(OsStr::new("require"))));
        assert!(sslmode_requires_tls(Some(OsStr::new("VERIFY-CA"))));
        assert!(sslmode_requires_tls(Some(OsStr::new("verify-full"))));
        assert!(!sslmode_requires_tls(Some(OsStr::new("prefer"))));
        assert!(!sslmode_requires_tls(Some(OsStr::new("disable"))));
        assert!(!sslmode_requires_tls(None));

        // Explicit `--shm /tmp/.s.PGSQL.15432.shm` upgrades ONLY port 15432, never 8080 or 5432.
        let scoped_by_name = ShmEnvConfig::from_values_scoped(
            Some(OsStr::new("/tmp/.s.PGSQL.15432.shm")),
            None,
            None,
            None,
            None,
            false,
            vec![PathBuf::from("/tmp")],
        );
        assert_eq!(
            resolve_typed_candidates(&ConnectTarget::LoopbackTcp { port: 15432 }, &scoped_by_name),
            vec![ShmCandidate {
                path: PathBuf::from("/tmp/.s.PGSQL.15432.shm"),
                trust: CandidateTrust::ExplicitPath,
            }]
        );
        assert!(
            resolve_typed_candidates(&ConnectTarget::LoopbackTcp { port: 8080 }, &scoped_by_name)
                .is_empty()
        );
        assert!(
            resolve_typed_candidates(&ConnectTarget::LoopbackTcp { port: 5432 }, &scoped_by_name)
                .is_empty()
        );

        // Precedence: explicit AMPHORA_PG_PORT > filename > PGPORT > 5432.
        let explicit_port_wins = ShmEnvConfig::from_values_scoped(
            Some(OsStr::new("/tmp/.s.PGSQL.15432.shm")),
            None,
            Some(OsStr::new("25432")),
            Some(OsStr::new("35432")),
            None,
            false,
            vec![],
        );
        assert_eq!(
            resolve_typed_candidates(
                &ConnectTarget::LoopbackTcp { port: 25432 },
                &explicit_port_wins
            )
            .len(),
            1
        );
        assert!(
            resolve_typed_candidates(
                &ConnectTarget::LoopbackTcp { port: 15432 },
                &explicit_port_wins
            )
            .is_empty()
        );

        // Custom filename without `.s.PGSQL.<port>` falls back to PGPORT then 5432.
        let scoped_by_pgport = ShmEnvConfig::from_values_scoped(
            Some(OsStr::new("/srv/custom.shm")),
            None,
            None,
            Some(OsStr::new("6432")),
            None,
            false,
            vec![],
        );
        assert_eq!(
            resolve_typed_candidates(
                &ConnectTarget::LoopbackTcp { port: 6432 },
                &scoped_by_pgport
            )
            .len(),
            1
        );
        assert!(
            resolve_typed_candidates(
                &ConnectTarget::LoopbackTcp { port: 5432 },
                &scoped_by_pgport
            )
            .is_empty()
        );

        // PGSSLMODE=require or AMPHORA_PG_SHM_TLS_REQUIRED=1 bypasses loopback SHM cleanly.
        let tls_env = ShmEnvConfig::from_values_scoped(
            Some(OsStr::new("/tmp/.s.PGSQL.5432.shm")),
            None,
            None,
            None,
            Some(OsStr::new("require")),
            false,
            vec![],
        );
        assert!(
            resolve_typed_candidates(&ConnectTarget::LoopbackTcp { port: 5432 }, &tls_env)
                .is_empty()
        );
        let tls_flag = ShmEnvConfig::from_values_scoped(
            None,
            None,
            None,
            None,
            None,
            true,
            vec![PathBuf::from("/tmp")],
        );
        assert!(
            resolve_typed_candidates(&ConnectTarget::LoopbackTcp { port: 5432 }, &tls_flag)
                .is_empty()
        );

        // Auto-discovery marks default dirs as AmbientDefaultDir vs explicit dir as ExplicitDir.
        let auto = ShmEnvConfig::from_values_scoped(
            None,
            Some(OsStr::new("/srv/pg")),
            None,
            None,
            None,
            false,
            vec![PathBuf::from("/tmp")],
        );
        assert_eq!(
            resolve_typed_candidates(&ConnectTarget::LoopbackTcp { port: 5432 }, &auto),
            vec![
                ShmCandidate {
                    path: PathBuf::from("/srv/pg/.s.PGSQL.5432.shm"),
                    trust: CandidateTrust::ExplicitDir,
                },
                ShmCandidate {
                    path: PathBuf::from("/tmp/.s.PGSQL.5432.shm"),
                    trust: CandidateTrust::AmbientDefaultDir,
                },
            ]
        );

        // Launcher `--pg-port` / `--port` parsing & argument inference.
        let argv = |items: &[&str]| -> Vec<OsString> { items.iter().map(OsString::from).collect() };
        assert_eq!(
            parse_launcher_args(&argv(&["--pg-port", "0", "--", "psql"])),
            Err(LaunchError::InvalidPort {
                value: "0".to_owned()
            })
        );
        assert_eq!(
            parse_launcher_args(&argv(&["--pg-port", "notaport", "--", "psql"])),
            Err(LaunchError::InvalidPort {
                value: "notaport".to_owned()
            })
        );
        let LauncherAction::Run(cfg) = parse_launcher_args(&argv(&[
            "--pg-port",
            "16432",
            "--shm",
            "/tmp/a.shm",
            "--",
            "psql",
        ]))
        .unwrap() else {
            panic!("expected Run");
        };
        assert_eq!(cfg.pg_port, Some(16432));

        assert_eq!(
            infer_pg_args(
                OsStr::new("/opt/homebrew/bin/pgbench"),
                &argv(&["-h", "127.0.0.1", "-p", "16432", "-c", "32"])
            ),
            InferredPgArgs {
                port: Some(16432),
                require_tls: false,
            }
        );
        assert_eq!(
            infer_pg_args(
                OsStr::new("psql"),
                &argv(&["postgresql://postgres@127.0.0.1:18432/postgres?sslmode=require"])
            ),
            InferredPgArgs {
                port: Some(18432),
                require_tls: true,
            }
        );
        assert_eq!(
            infer_pg_args(
                OsStr::new("python3"),
                &argv(&["app.py", "host=127.0.0.1 port=19432 sslmode=verify-full"])
            ),
            InferredPgArgs {
                port: Some(19432),
                require_tls: true,
            }
        );
        // Non-PG binary `-p` must NOT be misinterpreted as a PostgreSQL port.
        assert_eq!(
            infer_pg_args(OsStr::new("python3"), &argv(&["-p", "9999", "script.py"])),
            InferredPgArgs {
                port: None,
                require_tls: false,
            }
        );

        // Linux `/proc/net/tcp{,6}` LISTEN and `/proc/<pid>/fd` socket link parsers.
        let v4_listen_lo = "   0: 0100007F:1538 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 123456 1 0 100 0 0 10 0";
        let v4_listen_any = "   1: 00000000:1538 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 789012 1 0 100 0 0 10 0";
        let v4_estab = "   2: 0100007F:1538 0100007F:C001 01 00000000:00000000 00:00000000 00000000  1000        0 555555 1 0 100 0 0 10 0";
        let v4_non_lo = "   3: 0100A8C0:1538 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 666666 1 0 100 0 0 10 0";
        assert_eq!(
            parse_proc_net_tcp_listen_inode(v4_listen_lo, 5432, false),
            Some(123_456)
        );
        assert_eq!(
            parse_proc_net_tcp_listen_inode(v4_listen_any, 5432, false),
            Some(789_012)
        );
        assert_eq!(
            parse_proc_net_tcp_listen_inode(v4_listen_lo, 5433, false),
            None
        );
        assert_eq!(parse_proc_net_tcp_listen_inode(v4_estab, 5432, false), None);
        assert_eq!(
            parse_proc_net_tcp_listen_inode(v4_non_lo, 5432, false),
            None
        );

        let v6_listen_lo = "   0: 00000000000000000000000001000000:1538 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 999888 1 0";
        assert_eq!(
            parse_proc_net_tcp_listen_inode(v6_listen_lo, 5432, true),
            Some(999_888)
        );
        assert_eq!(
            parse_proc_socket_link_inode("socket:[123456]"),
            Some(123_456)
        );
        assert_eq!(parse_proc_socket_link_inode("pipe:[123456]"), None);
        assert_eq!(parse_proc_socket_link_inode("anon_inode:[eventfd]"), None);
    }

    #[test]
    fn epoll_round_robin_fairness_and_wake_tag_separation() {
        use crate::epoll_state::{
            EPOLL_CTL_ADD, EPOLLIN, EpollInterestSet, RingReadiness, WAKE_FD_SENTINEL,
            decode_doorbell_tag, doorbell_tag, wake_tag,
        };

        let nonce = 0x55AA_1235u32;
        let wtag = wake_tag(nonce);
        assert_eq!(decode_doorbell_tag(nonce, wtag), Some(WAKE_FD_SENTINEL));
        for fd in 0..1024 {
            assert_ne!(doorbell_tag(nonce, fd), wtag);
        }

        let mut set = EpollInterestSet::new(8);
        set.ctl(EPOLL_CTL_ADD, 10, 1, EPOLLIN, 10).unwrap();
        set.ctl(EPOLL_CTL_ADD, 11, 2, EPOLLIN, 11).unwrap();
        set.ctl(EPOLL_CTL_ADD, 12, 3, EPOLLIN, 12).unwrap();

        let ready = RingReadiness {
            has_readable: true,
            has_unread_bytes: true,
            has_writable: true,
            peer_closed: false,
            rx_tail: 8,
            tx_head: 0,
        };
        let mut fired = Vec::new();
        set.collect_ready(2, |_, _| Some(ready), &mut fired);
        assert_eq!(fired.iter().map(|e| e.fd).collect::<Vec<_>>(), vec![10, 11]);
        fired.clear();
        set.collect_ready(2, |_, _| Some(ready), &mut fired);
        assert_eq!(fired.iter().map(|e| e.fd).collect::<Vec<_>>(), vec![12, 10]);
        fired.clear();
        set.collect_ready(2, |_, _| Some(ready), &mut fired);
        assert_eq!(fired.iter().map(|e| e.fd).collect::<Vec<_>>(), vec![11, 12]);
    }

    #[test]
    fn kqueue_state_machine_flags_eof_and_round_robin() {
        use crate::kqueue_state::{
            DoorbellAction, EV_ADD, EV_CLEAR, EV_DELETE, EV_DISABLE, EV_DISPATCH, EV_ENABLE,
            EV_EOF, EV_ERROR, EV_ONESHOT, EV_RECEIPT, EVFILT_READ, EVFILT_WRITE, KQ_ENOENT,
            KQ_ENOMEM, KqueueChange, KqueueInterestSet, KqueueReadiness, kqueue_wake_ident,
        };

        assert_ne!(kqueue_wake_ident(0x1234_5679), 0);

        let mut set = KqueueInterestSet::new(3);
        // Add READ on fd=10 with EV_RECEIPT -> adds doorbell and emits 0-error receipt.
        let r1 = set.apply_change(KqueueChange {
            fd: 10,
            filter: EVFILT_READ,
            conn_id: 1,
            flags: EV_ADD | EV_RECEIPT,
            fflags: 0,
            udata: 0x100,
            ext: [1, 2],
        });
        assert_eq!(r1.doorbell, DoorbellAction::Add(10));
        assert!(r1.woke_interest);
        assert_eq!(r1.receipt.unwrap().flags & EV_ERROR, EV_ERROR);
        assert_eq!(r1.receipt.unwrap().data, 0);

        // Adding WRITE on same fd=10 must NOT re-add doorbell.
        let r2 = set.apply_change(KqueueChange {
            fd: 10,
            filter: EVFILT_WRITE,
            conn_id: 1,
            flags: EV_ADD | EV_ONESHOT,
            fflags: 0,
            udata: 0x200,
            ext: [0, 0],
        });
        assert_eq!(r2.doorbell, DoorbellAction::None);

        // Deleting missing entry reports ENOENT receipt.
        let missing = set.apply_change(KqueueChange {
            fd: 99,
            filter: EVFILT_READ,
            conn_id: 9,
            flags: EV_DELETE,
            fflags: 0,
            udata: 0,
            ext: [0, 0],
        });
        assert_eq!(missing.receipt.unwrap().data, KQ_ENOENT);

        // EV_CLEAR edge-triggered entry on fd=11.
        let r3 = set.apply_change(KqueueChange {
            fd: 11,
            filter: EVFILT_READ,
            conn_id: 2,
            flags: EV_ADD | EV_CLEAR,
            fflags: 0,
            udata: 0x300,
            ext: [0, 0],
        });
        assert_eq!(r3.doorbell, DoorbellAction::Add(11));

        // Exceeding capacity reports ENOMEM receipt.
        let full = set.apply_change(KqueueChange {
            fd: 12,
            filter: EVFILT_READ,
            conn_id: 3,
            flags: EV_ADD,
            fflags: 0,
            udata: 0,
            ext: [0, 0],
        });
        assert_eq!(full.receipt.unwrap().data, KQ_ENOMEM);

        let snap = KqueueReadiness {
            has_readable: true,
            has_unread_bytes: true,
            readable_bytes: 32,
            has_writable: true,
            writable_bytes: 4096,
            peer_closed: false,
            rx_tail: 32,
            tx_head: 0,
        };
        let mut out = Vec::new();
        // Round-robin: 3 entries ready, cap at 2 -> first 2 fire, then remaining 1 + wrap.
        set.collect_ready(2, |_, _| Some(snap), &mut out);
        assert_eq!(out.len(), 2);
        // EV_ONESHOT entry (10, WRITE) fired and was automatically removed.
        assert_eq!(out[0].ident, 10);
        assert_eq!(out[0].filter, EVFILT_WRITE);
        assert_eq!(out[1].ident, 10);
        assert_eq!(out[1].filter, EVFILT_READ);

        out.clear();
        set.collect_ready(2, |_, _| Some(snap), &mut out);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].ident, 11); // EV_CLEAR fires first time
        assert_eq!(out[1].ident, 10); // level-triggered fires again

        // Unchanged rx_tail: EV_CLEAR fd=11 does NOT re-fire; level-triggered fd=10 DOES.
        out.clear();
        set.collect_ready(4, |_, _| Some(snap), &mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].ident, 10);

        // Disable fd=10 via EV_DISABLE, then re-enable with EV_DISPATCH + EV_ENABLE.
        let _ = set.apply_change(KqueueChange {
            fd: 10,
            filter: EVFILT_READ,
            conn_id: 1,
            flags: EV_DISABLE,
            fflags: 0,
            udata: 0x100,
            ext: [0, 0],
        });
        out.clear();
        set.collect_ready(4, |_, _| Some(snap), &mut out);
        assert!(out.is_empty());

        let _ = set.apply_change(KqueueChange {
            fd: 10,
            filter: EVFILT_READ,
            conn_id: 1,
            flags: EV_ADD | EV_DISPATCH | EV_ENABLE,
            fflags: 0,
            udata: 0x100,
            ext: [0, 0],
        });
        out.clear();
        set.collect_ready(4, |_, _| Some(snap), &mut out);
        assert_eq!(out.len(), 1);
        // EV_DISPATCH disarmed fd=10 after delivery.
        out.clear();
        set.collect_ready(4, |_, _| Some(snap), &mut out);
        assert!(out.is_empty());

        // Peer EOF wakes EV_CLEAR fd=11 with EV_EOF set.
        let eof_snap = KqueueReadiness {
            has_readable: true,
            has_unread_bytes: false,
            readable_bytes: 0,
            has_writable: true,
            writable_bytes: 4096,
            peer_closed: true,
            rx_tail: 32,
            tx_head: 0,
        };
        out.clear();
        set.collect_ready(4, |_, _| Some(eof_snap), &mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].ident, 11);
        assert_ne!(out[0].flags & EV_EOF, 0);

        let del11 = set.apply_change(KqueueChange {
            fd: 11,
            filter: EVFILT_READ,
            conn_id: 2,
            flags: EV_DELETE,
            fflags: 0,
            udata: 0,
            ext: [0, 0],
        });
        assert_eq!(del11.doorbell, DoorbellAction::Delete(11));
    }

    #[cfg(unix)]
    #[test]
    fn unix_discovery_rejects_symlinks_and_non_sockets() {
        use std::os::unix::fs::symlink;

        use crate::os_unix::test_support::bind_listener;
        use crate::os_unix::validate_discovered_socket_owner;

        let dir = tempfile::tempdir().unwrap();
        let real_sock = dir.path().join(".s.PGSQL.15440.shm");
        let _listener = bind_listener(&real_sock).unwrap();

        assert!(validate_discovered_socket_owner(&real_sock).is_ok());

        let sym_sock = dir.path().join(".s.PGSQL.15441.shm");
        symlink(&real_sock, &sym_sock).unwrap();
        assert_eq!(
            validate_discovered_socket_owner(&sym_sock),
            Err(ShmError::Os {
                call: "socket_type_check",
                code: Some(libc::EPERM),
            })
        );

        let reg_file = dir.path().join(".s.PGSQL.15442.shm");
        std::fs::write(&reg_file, b"not a socket").unwrap();
        assert_eq!(
            validate_discovered_socket_owner(&reg_file),
            Err(ShmError::Os {
                call: "socket_type_check",
                code: Some(libc::EPERM),
            })
        );
    }

    #[cfg(unix)]
    #[test]
    fn fork_child_close_and_shutdown_preserves_parent_shm_connection() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_recv,
            amphora_interpose_send, amphora_interpose_shutdown, amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15443");
        let shm_path = dir.path().join(".s.PGSQL.15443.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();

        let srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            let mut buf = [0u8; 64];
            let n1 = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n1], b"before-fork");
            io.send_blocking(
                &core,
                b"ok-before",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();

            let n2 = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n2], b"after-fork");
            io.send_blocking(
                &core,
                b"ok-after",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0);
        assert_eq!(
            unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) },
            0
        );
        assert_eq!(amphora_is_shm_fd(fd), 1);

        assert_eq!(
            unsafe { amphora_interpose_send(fd, b"before-fork".as_ptr().cast(), 11, 0) },
            11
        );
        let mut rbuf = [0u8; 32];
        let n1 = unsafe { amphora_interpose_recv(fd, rbuf.as_mut_ptr().cast(), rbuf.len(), 0) };
        assert_eq!(&rbuf[..usize::try_from(n1).unwrap()], b"ok-before");

        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            let shut_rc = unsafe { amphora_interpose_shutdown(fd, libc::SHUT_RDWR) };
            let shut_err = std::io::Error::last_os_error().raw_os_error();
            let close_rc = unsafe { amphora_interpose_close(fd) };
            let exit_code = if shut_rc == -1 && shut_err == Some(libc::EPERM) && close_rc == 0 {
                0
            } else {
                42
            };
            unsafe { libc::_exit(exit_code) };
        }
        let mut status: libc::c_int = 0;
        let waited = unsafe { libc::waitpid(pid, &raw mut status, 0) };
        assert_eq!(waited, pid);
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);

        // Parent connection must remain healthy after child's shutdown + close.
        assert_eq!(amphora_is_shm_fd(fd), 1);
        assert_eq!(
            unsafe { amphora_interpose_send(fd, b"after-fork".as_ptr().cast(), 10, 0) },
            10
        );
        let n2 = unsafe { amphora_interpose_recv(fd, rbuf.as_mut_ptr().cast(), rbuf.len(), 0) };
        assert_eq!(&rbuf[..usize::try_from(n2).unwrap()], b"ok-after");

        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn full_duplex_concurrent_blocking_recv_and_send() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_recv,
            amphora_interpose_send, amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15444");
        let shm_path = dir.path().join(".s.PGSQL.15444.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();
        let reader_parked = Arc::new(AtomicBool::new(false));
        let reader_parked_srv = Arc::clone(&reader_parked);

        let srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            // Wait deterministically until the client's reader thread is blocked inside recv.
            let start = std::time::Instant::now();
            while core
                .mapping
                .atomic_u32(core.tx.cons_parked)
                .unwrap()
                .load(Ordering::Acquire)
                == 0
            {
                assert!(
                    start.elapsed() < Duration::from_secs(5),
                    "reader thread never parked inside blocking recv"
                );
                std::thread::yield_now();
            }
            reader_parked_srv.store(true, Ordering::Release);

            let mut io = ShmIoState::new();
            let mut buf = [0u8; 64];
            let n = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n], b"ping-duplex");
            io.send_blocking(
                &core,
                b"pong-duplex",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0);
        assert_eq!(
            unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) },
            0
        );
        assert_eq!(amphora_is_shm_fd(fd), 1);

        let reader = std::thread::spawn(move || {
            let mut rbuf = [0u8; 32];
            let n = unsafe { amphora_interpose_recv(fd, rbuf.as_mut_ptr().cast(), rbuf.len(), 0) };
            assert_eq!(n, 11);
            assert_eq!(&rbuf[..11], b"pong-duplex");
        });

        let wait_start = std::time::Instant::now();
        while !reader_parked.load(Ordering::Acquire) {
            assert!(wait_start.elapsed() < Duration::from_secs(5));
            std::thread::yield_now();
        }
        // Send while reader is provably parked in blocking `recv` — must complete immediately.
        let sent = unsafe { amphora_interpose_send(fd, b"ping-duplex".as_ptr().cast(), 11, 0) };
        assert_eq!(sent, 11);

        reader.join().unwrap();
        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();
    }

    #[test]
    fn wait_mux_leader_follower_arm_race_and_eof_semantics() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};

        use crate::wait_mux::{ExtWakerSignal, ParkDir, PollEvent, WaitMux};

        #[derive(Clone, Copy, PartialEq, Eq)]
        struct TestWaker(usize);

        static EXT_SIGNALS: AtomicUsize = AtomicUsize::new(0);
        impl ExtWakerSignal for TestWaker {
            fn signal(self) {
                EXT_SIGNALS.fetch_add(self.0, Ordering::AcqRel);
            }
        }

        let mux: Arc<WaitMux<TestWaker>> = Arc::new(WaitMux::new());
        let rx_flag = AtomicU32::new(0);
        let tx_flag = AtomicU32::new(0);
        let rung = AtomicU32::new(0);

        // 1. Arm-vs-drain race window: if another thread drains after `arm_park` captured
        // `start_epoch`, `wait_blocking_since` must return `Ok(true)` immediately without polling.
        let tx_epoch = mux.arm_park(ParkDir::Tx, Some(&tx_flag));
        let ext = mux.try_enter_ext_uncontended().unwrap();
        assert_eq!(
            mux.drain_wakes_ext(ext.waker_id(), false, || Ok(1)),
            Ok(true)
        );
        drop(ext);
        let polled = AtomicBool::new(false);
        let res = mux.wait_blocking_since(
            tx_epoch,
            Some(std::time::Duration::from_millis(200)),
            |_| {
                polled.store(true, Ordering::Release);
                Ok(PollEvent::Timeout)
            },
            || Ok(0),
        );
        assert_eq!(res, Ok(true));
        assert!(!polled.load(Ordering::Acquire));
        mux.disarm_park(ParkDir::Tx, Some(&tx_flag), &rung);

        // 2. Reference-counted Dekker flag: two local RX waiters arming `rx_flag` must not clear
        // `rx_flag` until BOTH disarm.
        let _ep1 = mux.arm_park(ParkDir::Rx, Some(&rx_flag));
        let _ep2 = mux.arm_park(ParkDir::Rx, Some(&rx_flag));
        assert_eq!(rx_flag.load(Ordering::Acquire), 1);
        mux.disarm_park(ParkDir::Rx, Some(&rx_flag), &rung);
        assert_eq!(rx_flag.load(Ordering::Acquire), 1);
        mux.disarm_park(ParkDir::Rx, Some(&rx_flag), &rung);
        assert_eq!(rx_flag.load(Ordering::Acquire), 0);

        // 3. Leader waking an external multiplexer (`ExtWaker`) and a Follower on `cvar`, AND
        // `drain_if_rung` refusing to steal while Leader is polling.
        EXT_SIGNALS.store(0, Ordering::Release);
        let mux_f = Arc::clone(&mux);
        let leader_in_poll = Arc::new(AtomicBool::new(false));
        let release_leader = Arc::new(AtomicBool::new(false));
        let lip = Arc::clone(&leader_in_poll);
        let rl = Arc::clone(&release_leader);

        let rx_epoch = mux.arm_park(ParkDir::Rx, Some(&rx_flag));
        let leader = std::thread::spawn(move || {
            mux_f.wait_blocking_since(
                rx_epoch,
                Some(std::time::Duration::from_secs(2)),
                |_| {
                    lip.store(true, Ordering::Release);
                    while !rl.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    Ok(PollEvent::Readable)
                },
                || Ok(1),
            )
        });
        while !leader_in_poll.load(Ordering::Acquire) {
            std::thread::yield_now();
        }

        // `drain_if_rung` must NOT call `drain` while Leader is actively polling.
        rung.store(1, Ordering::Release);
        let stole = AtomicBool::new(false);
        assert_eq!(
            mux.drain_if_rung(&rung, || {
                stole.store(true, Ordering::Release);
                Ok(1)
            }),
            Ok(())
        );
        assert!(!stole.load(Ordering::Acquire));

        // External multiplexer entering while Leader is active registers `TestWaker(1)` and
        // defers draining to Leader (`Ok(false)`).
        assert!(mux.try_enter_ext_uncontended().is_none());
        let ext_guard = mux.enter_ext(Some(TestWaker(1)));
        assert_eq!(
            mux.drain_wakes_ext(ext_guard.waker_id(), false, || Ok(1)),
            Ok(false)
        );

        // Follower thread parks on `cvar`, then releasing Leader wakes BOTH Follower and `TestWaker`.
        let mux_w = Arc::clone(&mux);
        let tx_ep = mux.arm_park(ParkDir::Tx, Some(&tx_flag));
        let follower = std::thread::spawn(move || {
            mux_w.wait_blocking_since(
                tx_ep,
                Some(std::time::Duration::from_secs(2)),
                |_| panic!("follower must not poll while leader is active"),
                || Ok(0),
            )
        });
        // Give follower a moment to park on cvar, then release leader.
        std::thread::yield_now();
        release_leader.store(true, Ordering::Release);

        assert_eq!(leader.join().unwrap(), Ok(true));
        assert_eq!(follower.join().unwrap(), Ok(true));
        assert!(EXT_SIGNALS.load(Ordering::Acquire) >= 1);
        drop(ext_guard);
        mux.disarm_park(ParkDir::Rx, Some(&rx_flag), &rung);
        mux.disarm_park(ParkDir::Tx, Some(&tx_flag), &rung);

        // 4. EOF broadcast: once Leader observes `PeerDisconnected`, subsequent/concurrent waiters
        // observe `Err(PeerDisconnected)` immediately.
        let eof_ep = mux.arm_park(ParkDir::Rx, Some(&rx_flag));
        assert_eq!(
            mux.wait_blocking_since(
                eof_ep,
                Some(std::time::Duration::from_secs(1)),
                |_| Ok(PollEvent::HupOnly),
                || Err(ShmError::PeerDisconnected),
            ),
            Err(ShmError::PeerDisconnected)
        );
        assert_eq!(
            mux.wait_blocking_since(
                eof_ep,
                Some(std::time::Duration::from_secs(1)),
                |_| Ok(PollEvent::Timeout),
                || Ok(0),
            ),
            Err(ShmError::PeerDisconnected)
        );
        mux.disarm_park(ParkDir::Rx, Some(&rx_flag), &rung);
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_send_and_recv_blocking_zero_lost_wakeups_on_single_doorbell() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        use crate::adaptive::Costs;
        use crate::stream::{ShmCore, ShmRxState, ShmTxState, init_shm_header};

        let ((map_srv, wake_srv), (map_cli, wake_cli)) =
            crate::os_unix::test_support::create_pair(4096, |m| init_shm_header(m, 4096)).unwrap();
        let srv_core = Arc::new(ShmCore::new(
            map_srv,
            wake_srv,
            RingSide::Creator,
            4096,
            false,
        ));
        let cli_core = Arc::new(ShmCore::new(map_cli, wake_cli, RingSide::Peer, 4096, false));

        let stop = Arc::new(AtomicBool::new(false));
        let writer_done = Arc::new(AtomicBool::new(false));
        let rounds = 2000usize;
        let writer_progress = Arc::new(AtomicUsize::new(0));

        // Thread R: continuously blocks in `recv_blocking` while the server sends zero RX data,
        // mirroring `pq_shm_two_waiters_one_bell.c` on the real `ShmCore` + `ShmRxState`.
        let r_core = Arc::clone(&cli_core);
        let r_stop = Arc::clone(&stop);
        let reader = std::thread::spawn(move || {
            let mut rx = ShmRxState::new();
            let mut costs = Costs::new();
            let mut buf = [0u8; 64];
            let fd = r_core.wake.raw_fd();
            while !r_stop.load(Ordering::Acquire) {
                match rx.recv_blocking(
                    &r_core,
                    &mut buf,
                    false,
                    Some(Duration::from_millis(500)),
                    &mut costs,
                    fd,
                ) {
                    Ok(0) | Err(ShmError::PeerDisconnected) => break,
                    Ok(_) => {}
                    Err(ShmError::WouldBlock) => {}
                    Err(e) => panic!("unexpected reader error: {e}"),
                }
            }
        });

        // Thread W: fills the 4 KiB TX ring and blocks in `send_blocking` waiting for the server
        // to drain TX room. A 500 ms timeout (`WouldBlock`) proves a lost wakeup.
        let w_core = Arc::clone(&cli_core);
        let w_progress = Arc::clone(&writer_progress);
        let w_done = Arc::clone(&writer_done);
        let writer = std::thread::spawn(move || {
            let mut tx = ShmTxState::new();
            let mut costs = Costs::new();
            let fd = w_core.wake.raw_fd();
            let prefill = [0xABu8; 512];
            while tx
                .try_send_stream(&w_core, &prefill, &mut costs, fd)
                .is_ok()
            {}
            for i in 0..rounds {
                let mut payload = [0u8; 512];
                payload[0..4].copy_from_slice(&(i as u32).to_le_bytes());
                let res = tx.send_blocking(
                    &w_core,
                    &payload,
                    Some(Duration::from_millis(500)),
                    &mut costs,
                    fd,
                );
                match res {
                    Ok(n) => assert_eq!(n, payload.len()),
                    Err(e) => {
                        w_done.store(true, Ordering::Release);
                        panic!(
                            "lost wakeup on iteration {i}/{rounds}: send_blocking failed with {e:?}"
                        );
                    }
                }
                w_progress.fetch_add(1, Ordering::Release);
            }
            w_done.store(true, Ordering::Release);
        });

        // Server thread: waits until BOTH client `cons_parked` (RX) and `prod_parked` (TX) are
        // armed, then drains one frame from TX (swapping `prod_parked` 1 -> 0 and ringing ONE bell).
        let mut srv_rx = ShmRxState::new();
        let mut srv_costs = Costs::new();
        let srv_fd = srv_core.wake.raw_fd();
        let cons_parked = srv_core
            .mapping
            .atomic_u32(srv_core.tx.cons_parked)
            .unwrap();
        let prod_parked = srv_core
            .mapping
            .atomic_u32(srv_core.rx.prod_parked)
            .unwrap();
        let mut sink = [0u8; 512];

        let mut drained_frames = 0usize;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !writer_done.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "server watchdog expired at progress {}/{rounds}",
                writer_progress.load(Ordering::Acquire)
            );
            let sync_start = std::time::Instant::now();
            while (cons_parked.load(Ordering::Acquire) == 0
                || prod_parked.load(Ordering::Acquire) == 0)
                && !writer_done.load(Ordering::Acquire)
                && sync_start.elapsed() < Duration::from_millis(2)
            {
                std::thread::yield_now();
            }
            if let Ok(Some(n)) =
                srv_rx.try_recv_stream(&srv_core, &mut sink, false, &mut srv_costs, srv_fd)
            {
                if n > 0 {
                    drained_frames += 1;
                }
            } else {
                std::thread::yield_now();
            }
        }
        assert_eq!(writer_progress.load(Ordering::Acquire), rounds);
        assert!(drained_frames >= rounds);

        stop.store(true, Ordering::Release);
        srv_core.close();
        writer.join().unwrap();
        reader.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn interposer_full_duplex_ring_stalls_poll_and_fork_zero_fd_leaks() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        use crate::adaptive::Costs;
        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_poll,
            amphora_interpose_recv, amphora_interpose_send, amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmRxState, ShmTxState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15447");
        let shm_path = dir.path().join(".s.PGSQL.15447.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();

        let total_chunks = 1500usize;
        let chunk_len = 512usize;
        let total_bytes = total_chunks * chunk_len;

        // Full-duplex server echoing on its own split TX/RX threads over a 4 KiB ring so both
        // directions stall continuously and contend on the single doorbell.
        let srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping = send_server_handshake(&ctrl, 4096, |m| init_shm_header(m, 4096)).unwrap();
            let core = Arc::new(ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                4096,
                false,
            ));
            let core_tx = Arc::clone(&core);
            let srv_sender = std::thread::spawn(move || {
                let mut tx = ShmTxState::new();
                let mut costs = Costs::new();
                let fd = core_tx.wake.raw_fd();
                for i in 0..total_chunks {
                    let b = (i & 0xFF) as u8;
                    let buf = [b; 512];
                    let n = tx
                        .send_blocking(&core_tx, &buf, Some(Duration::from_secs(5)), &mut costs, fd)
                        .unwrap();
                    assert_eq!(n, buf.len());
                }
            });
            let mut rx = ShmRxState::new();
            let mut costs = Costs::new();
            let fd = core.wake.raw_fd();
            let mut received = 0usize;
            let mut rbuf = [0u8; 512];
            while received < total_bytes {
                let n = rx
                    .recv_blocking(
                        &core,
                        &mut rbuf,
                        false,
                        Some(Duration::from_secs(5)),
                        &mut costs,
                        fd,
                    )
                    .unwrap();
                assert!(n > 0);
                for (off, &byte) in rbuf[..n].iter().enumerate() {
                    let expected = (((received + off) / chunk_len) & 0xFF) as u8;
                    assert_eq!(byte, expected);
                }
                received += n;
            }
            srv_sender.join().unwrap();
            core.close();
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0);
        assert_eq!(
            unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) },
            0
        );
        assert_eq!(amphora_is_shm_fd(fd), 1);

        // Concurrent interposed reader (`poll` + `recv` + mixed `poll` with OS pipe) + writer (`send`).
        let reader_done = Arc::new(AtomicBool::new(false));
        let rd_flag = Arc::clone(&reader_done);
        let reader = std::thread::spawn(move || {
            let mut dummy_pipe = [-1i32; 2];
            assert_eq!(unsafe { libc::pipe(dummy_pipe.as_mut_ptr()) }, 0);
            let mut got = 0usize;
            let mut buf = [0u8; 512];
            let mut iter = 0usize;
            while got < total_bytes {
                // Alternate direct blocking recv, 1-fd poll, and mixed poll (SHM + OS pipe).
                if iter % 3 == 1 {
                    let mut pfd = libc::pollfd {
                        fd,
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    let rc = unsafe { amphora_interpose_poll(&raw mut pfd, 1, 5000) };
                    assert_eq!(rc, 1, "1-fd poll lost wakeup at byte {got}/{total_bytes}");
                } else if iter % 3 == 2 {
                    let mut pfds = [
                        libc::pollfd {
                            fd,
                            events: libc::POLLIN,
                            revents: 0,
                        },
                        libc::pollfd {
                            fd: dummy_pipe[0],
                            events: libc::POLLIN,
                            revents: 0,
                        },
                    ];
                    let rc = unsafe { amphora_interpose_poll(pfds.as_mut_ptr(), 2, 5000) };
                    assert_eq!(rc, 1, "mixed poll lost wakeup at byte {got}/{total_bytes}");
                }
                let n =
                    unsafe { amphora_interpose_recv(fd, buf.as_mut_ptr().cast(), buf.len(), 0) };
                assert!(n > 0, "unexpected recv result {n} at {got}/{total_bytes}");
                let nu = usize::try_from(n).unwrap();
                for (off, &byte) in buf[..nu].iter().enumerate() {
                    let expected = (((got + off) / chunk_len) & 0xFF) as u8;
                    assert_eq!(byte, expected);
                }
                got += nu;
                iter += 1;
            }
            unsafe {
                libc::close(dummy_pipe[0]);
                libc::close(dummy_pipe[1]);
            }
            rd_flag.store(true, Ordering::Release);
        });

        for i in 0..total_chunks {
            let b = (i & 0xFF) as u8;
            let buf = [b; 512];
            let sent = unsafe { amphora_interpose_send(fd, buf.as_ptr().cast(), buf.len(), 0) };
            assert_eq!(sent, 512);
        }

        reader.join().unwrap();
        assert!(reader_done.load(Ordering::Acquire));
        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();

        // Isolated single-process child checks exact open-FD accounting across concurrent
        // `send_blocking` + `recv_blocking` and `Drop` (proving 0 extra wake FDs and 0 FD leaks).
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            let count_open_fds = || -> usize {
                let mut open = 0usize;
                for f in 0..512 {
                    if unsafe { libc::fcntl(f, libc::F_GETFD) } != -1 {
                        open += 1;
                    }
                }
                open
            };
            let before = count_open_fds();
            let pair =
                crate::os_unix::test_support::create_pair(4096, |m| init_shm_header(m, 4096));
            let Ok(((map_a, wake_a), (map_b, wake_b))) = pair else {
                unsafe { libc::_exit(10) };
            };
            // Exactly 2 FDs added (the pair of `ctrl_fd` doorbells), zero extra wake pipes.
            let during_open = count_open_fds();
            let core_a = Arc::new(ShmCore::new(map_a, wake_a, RingSide::Creator, 4096, false));
            let core_b = Arc::new(ShmCore::new(map_b, wake_b, RingSide::Peer, 4096, false));

            let b_r = Arc::clone(&core_b);
            let b_w = Arc::clone(&core_b);
            let r_th = std::thread::spawn(move || {
                let mut rx = ShmRxState::new();
                let mut costs = Costs::new();
                let mut buf = [0u8; 64];
                let _ = rx.recv_blocking(
                    &b_r,
                    &mut buf,
                    false,
                    Some(Duration::from_millis(50)),
                    &mut costs,
                    b_r.wake.raw_fd(),
                );
            });
            let w_th = std::thread::spawn(move || {
                let mut tx = ShmTxState::new();
                let mut costs = Costs::new();
                let fill = [7u8; 512];
                while tx
                    .try_send_stream(&b_w, &fill, &mut costs, b_w.wake.raw_fd())
                    .is_ok()
                {}
                let _ = tx.send_blocking(
                    &b_w,
                    &fill,
                    Some(Duration::from_millis(50)),
                    &mut costs,
                    b_w.wake.raw_fd(),
                );
            });
            let during_park = count_open_fds();
            let _ = r_th.join();
            let _ = w_th.join();
            core_a.close();
            core_b.close();
            drop(core_a);
            drop(core_b);
            let after = count_open_fds();
            let ok = during_open == before + 2 && during_park == before + 2 && after == before;
            unsafe { libc::_exit(if ok { 0 } else { 11 }) };
        }
        let mut status: libc::c_int = 0;
        assert_eq!(unsafe { libc::waitpid(pid, &raw mut status, 0) }, pid);
        assert!(libc::WIFEXITED(status));
        assert_eq!(
            libc::WEXITSTATUS(status),
            0,
            "FD leak or extra wake FD detected"
        );
    }

    #[cfg(unix)]
    #[test]
    fn nonblocking_connect_einprogress_honors_timeout_and_completes_on_accept() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_getsockopt,
            amphora_interpose_poll, amphora_interpose_recv, amphora_interpose_send,
            amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15445");
        let shm_path = dir.path().join(".s.PGSQL.15445.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();
        let release_accept = Arc::new(AtomicBool::new(false));
        let release_srv = Arc::clone(&release_accept);

        let srv = std::thread::spawn(move || {
            let wait_start = std::time::Instant::now();
            while !release_srv.load(Ordering::Acquire) {
                assert!(wait_start.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            let mut buf = [0u8; 32];
            let n = io
                .recv_blocking(
                    &core,
                    &mut buf,
                    false,
                    Some(Duration::from_secs(5)),
                    core.wake.raw_fd(),
                )
                .unwrap();
            assert_eq!(&buf[..n], b"nb-hi");
            io.send_blocking(
                &core,
                b"nb-ok",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0);
        let cur_fl = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(fd, libc::F_SETFL, cur_fl | libc::O_NONBLOCK) },
            0
        );

        // Server has not accepted yet -> non-blocking connect returns -1 / EINPROGRESS immediately.
        let rc = unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) };
        assert_eq!(rc, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EINPROGRESS)
        );

        // Short poll timeout MUST expire cleanly (0) without blocking indefinitely.
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        };
        assert_eq!(unsafe { amphora_interpose_poll(&raw mut pfd, 1, 50) }, 0);

        // Now release server accept -> poll completes handshake and promotes fd to SHM.
        release_accept.store(true, Ordering::Release);
        assert_eq!(unsafe { amphora_interpose_poll(&raw mut pfd, 1, 5000) }, 1);
        assert_ne!(pfd.revents & libc::POLLOUT, 0);

        let mut so_err: libc::c_int = -1;
        let mut optlen = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        assert_eq!(
            unsafe {
                amphora_interpose_getsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    libc::SO_ERROR,
                    (&raw mut so_err).cast(),
                    &raw mut optlen,
                )
            },
            0
        );
        assert_eq!(so_err, 0);
        assert_eq!(amphora_is_shm_fd(fd), 1);

        assert_eq!(
            unsafe { amphora_interpose_send(fd, b"nb-hi".as_ptr().cast(), 5, 0) },
            5
        );
        let mut rpoll = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        assert_eq!(
            unsafe { amphora_interpose_poll(&raw mut rpoll, 1, 5000) },
            1
        );
        let mut rbuf = [0u8; 16];
        let got = unsafe { amphora_interpose_recv(fd, rbuf.as_mut_ptr().cast(), rbuf.len(), 0) };
        assert_eq!(&rbuf[..usize::try_from(got).unwrap()], b"nb-ok");

        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_kevent_and_kevent64_readiness_wakeup_and_eof() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_kevent,
            amphora_interpose_kevent64, amphora_interpose_recv, amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmIoState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15446");
        let shm_path = dir.path().join(".s.PGSQL.15446.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();
        let ready_for_second = Arc::new(AtomicBool::new(false));
        let ready_srv = Arc::clone(&ready_for_second);

        let srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping =
                send_server_handshake(&ctrl, 32768, |m| init_shm_header(m, 32768)).unwrap();
            let core = ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                32768,
                false,
            );
            let mut io = ShmIoState::new();
            // 1. Pre-populate SHM ring before client even registers in kqueue.
            io.send_blocking(
                &core,
                b"kq-pre",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();

            let start = std::time::Instant::now();
            while !ready_srv.load(Ordering::Acquire) {
                assert!(start.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            // 2. Wait until client parks inside kevent64, then write second message.
            let park_start = std::time::Instant::now();
            while core
                .mapping
                .atomic_u32(core.tx.cons_parked)
                .unwrap()
                .load(Ordering::Acquire)
                == 0
            {
                assert!(park_start.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            io.send_blocking(
                &core,
                b"kq-64",
                Some(Duration::from_secs(5)),
                core.wake.raw_fd(),
            )
            .unwrap();

            // 3. Wait until client drains `kq-64`, then close SHM cleanly -> EV_EOF.
            let drain_start = std::time::Instant::now();
            while core
                .mapping
                .atomic_u64(core.tx.head)
                .unwrap()
                .load(Ordering::Acquire)
                < core
                    .mapping
                    .atomic_u64(core.tx.tail)
                    .unwrap()
                    .load(Ordering::Acquire)
            {
                assert!(drain_start.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            core.close();
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0);
        assert_eq!(
            unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) },
            0
        );
        assert_eq!(amphora_is_shm_fd(fd), 1);

        let kq = unsafe { libc::kqueue() };
        assert!(kq >= 0);

        let add_ev = libc::kevent {
            ident: usize::try_from(fd).unwrap(),
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_ENABLE,
            fflags: 0,
            data: 0,
            udata: 0xDEADusize as *mut libc::c_void,
        };
        let mut out_ev: libc::kevent = unsafe { std::mem::zeroed() };
        let ts5 = libc::timespec {
            tv_sec: 5,
            tv_nsec: 0,
        };
        let n1 = unsafe {
            amphora_interpose_kevent(kq, &raw const add_ev, 1, &raw mut out_ev, 1, &raw const ts5)
        };
        assert_eq!(n1, 1);
        let (ev1_ident, ev1_filter, ev1_data, ev1_udata) = (
            out_ev.ident,
            out_ev.filter,
            out_ev.data,
            out_ev.udata as usize,
        );
        assert_eq!(ev1_ident, usize::try_from(fd).unwrap());
        assert_eq!(ev1_filter, libc::EVFILT_READ);
        assert!(ev1_data >= 6);
        assert_eq!(ev1_udata, 0xDEAD);

        let mut buf = [0u8; 16];
        let got1 = unsafe { amphora_interpose_recv(fd, buf.as_mut_ptr().cast(), buf.len(), 0) };
        assert_eq!(&buf[..usize::try_from(got1).unwrap()], b"kq-pre");

        // Now register on a dedicated `kevent64` kqueue (XNU binds each kq to kevent vs kevent64)
        // and park waiting for the second message.
        let kq64 = unsafe { libc::kqueue() };
        assert!(kq64 >= 0);
        let add64 = libc::kevent64_s {
            ident: u64::try_from(fd).unwrap(),
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_ENABLE,
            fflags: 0,
            data: 0,
            udata: 0xBEEF,
            ext: [11, 22],
        };
        ready_for_second.store(true, Ordering::Release);
        let mut out64: libc::kevent64_s = unsafe { std::mem::zeroed() };
        let n2 = unsafe {
            amphora_interpose_kevent64(
                kq64,
                &raw const add64,
                1,
                &raw mut out64,
                1,
                0,
                &raw const ts5,
            )
        };
        assert_eq!(
            n2,
            1,
            "kevent64 failed: {:?}",
            std::io::Error::last_os_error()
        );
        assert_eq!(out64.ident, u64::try_from(fd).unwrap());
        assert_eq!(out64.filter, libc::EVFILT_READ);
        assert_eq!(out64.udata, 0xBEEF);
        assert!(out64.data >= 5);

        let got2 = unsafe { amphora_interpose_recv(fd, buf.as_mut_ptr().cast(), buf.len(), 0) };
        assert_eq!(&buf[..usize::try_from(got2).unwrap()], b"kq-64");

        // Server closes -> kevent reports EV_EOF.
        let mut eof_ev: libc::kevent = unsafe { std::mem::zeroed() };
        let n3 = unsafe {
            amphora_interpose_kevent(kq, std::ptr::null(), 0, &raw mut eof_ev, 1, &raw const ts5)
        };
        assert_eq!(n3, 1);
        let eof_flags = eof_ev.flags;
        assert_ne!(eof_flags & libc::EV_EOF, 0);

        assert_eq!(unsafe { amphora_interpose_close(kq64) }, 0);
        assert_eq!(unsafe { amphora_interpose_close(kq) }, 0);
        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_kevent_concurrent_with_stalled_send_blocking_zero_lost_wakeups() {
        let _lock = INTERPOSE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Arc;

        use crate::adaptive::Costs;
        use crate::interpose::{
            amphora_interpose_close, amphora_interpose_connect, amphora_interpose_kevent,
            amphora_interpose_recv, amphora_interpose_send, amphora_is_shm_fd,
        };
        use crate::os_unix::test_support::{accept_one, bind_listener, send_server_handshake};
        use crate::stream::{ShmCore, ShmRxState, ShmTxState, init_shm_header};

        let dir = tempfile::tempdir().unwrap();
        let uds_path = dir.path().join(".s.PGSQL.15448");
        let shm_path = dir.path().join(".s.PGSQL.15448.shm");
        let shm_listener = bind_listener(&shm_path).unwrap();

        let chunks = 600usize;
        let chunk_len = 512usize;
        let total_bytes = chunks * chunk_len;

        let srv = std::thread::spawn(move || {
            let ctrl = accept_one(&shm_listener).unwrap();
            let mapping = send_server_handshake(&ctrl, 4096, |m| init_shm_header(m, 4096)).unwrap();
            let core = Arc::new(ShmCore::new(
                mapping,
                crate::os_unix::WakeChannel::from_owned(ctrl),
                RingSide::Creator,
                4096,
                false,
            ));
            let core_tx = Arc::clone(&core);
            let sender = std::thread::spawn(move || {
                let mut tx = ShmTxState::new();
                let mut costs = Costs::new();
                let fd = core_tx.wake.raw_fd();
                for i in 0..chunks {
                    let buf = [(i & 0xFF) as u8; 512];
                    let n = tx
                        .send_blocking(&core_tx, &buf, Some(Duration::from_secs(5)), &mut costs, fd)
                        .unwrap();
                    assert_eq!(n, buf.len());
                }
            });
            let mut rx = ShmRxState::new();
            let mut costs = Costs::new();
            let fd = core.wake.raw_fd();
            let mut received = 0usize;
            let mut buf = [0u8; 512];
            while received < total_bytes {
                let n = rx
                    .recv_blocking(
                        &core,
                        &mut buf,
                        false,
                        Some(Duration::from_secs(5)),
                        &mut costs,
                        fd,
                    )
                    .unwrap();
                assert!(n > 0);
                received += n;
            }
            sender.join().unwrap();
            core.close();
        });

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let uds_bytes = uds_path.to_str().unwrap().as_bytes();
        for (dst, &b) in addr.sun_path.iter_mut().zip(uds_bytes.iter()) {
            *dst = b as libc::c_char;
        }
        let addrlen = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + uds_bytes.len() + 1)
            as libc::socklen_t;

        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0);
        assert_eq!(
            unsafe { amphora_interpose_connect(fd, (&raw const addr).cast(), addrlen) },
            0
        );
        assert_eq!(amphora_is_shm_fd(fd), 1);

        let reader = std::thread::spawn(move || {
            let kq = unsafe { libc::kqueue() };
            assert!(kq >= 0);
            let add_ev = libc::kevent {
                ident: usize::try_from(fd).unwrap(),
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_ENABLE,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            let ts5 = libc::timespec {
                tv_sec: 5,
                tv_nsec: 0,
            };
            let mut out_ev: libc::kevent = unsafe { std::mem::zeroed() };
            let n0 = unsafe {
                amphora_interpose_kevent(
                    kq,
                    &raw const add_ev,
                    1,
                    &raw mut out_ev,
                    1,
                    &raw const ts5,
                )
            };
            assert_eq!(n0, 1);

            let mut got = 0usize;
            let mut buf = [0u8; 512];
            while got < total_bytes {
                let n = unsafe {
                    amphora_interpose_recv(
                        fd,
                        buf.as_mut_ptr().cast(),
                        buf.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if n > 0 {
                    let nu = usize::try_from(n).unwrap();
                    for (off, &byte) in buf[..nu].iter().enumerate() {
                        let expected = (((got + off) / chunk_len) & 0xFF) as u8;
                        assert_eq!(byte, expected);
                    }
                    got += nu;
                    continue;
                }
                let krc = unsafe {
                    amphora_interpose_kevent(
                        kq,
                        std::ptr::null(),
                        0,
                        &raw mut out_ev,
                        1,
                        &raw const ts5,
                    )
                };
                assert_eq!(krc, 1, "kevent lost wakeup at byte {got}/{total_bytes}");
            }
            assert_eq!(unsafe { amphora_interpose_close(kq) }, 0);
        });

        for i in 0..chunks {
            let buf = [(i & 0xFF) as u8; 512];
            let sent = unsafe { amphora_interpose_send(fd, buf.as_ptr().cast(), buf.len(), 0) };
            assert_eq!(sent, 512);
        }

        reader.join().unwrap();
        assert_eq!(unsafe { amphora_interpose_close(fd) }, 0);
        srv.join().unwrap();
    }
}
