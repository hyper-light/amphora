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
#[cfg(unix)]
pub mod interpose;
pub mod layout;
mod mapping;
#[cfg(unix)]
mod os_unix;
#[cfg(windows)]
mod os_win;
#[cfg(unix)]
mod real_unix;
pub mod stream;

pub use layout::{MAX_RING_BYTES, MIN_RING_BYTES, RingSide, SHM_MAGIC, SHM_VERSION, ShmError};
pub use stream::ShmClient;

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use crate::adaptive::{Looking, ParkCost};
    use crate::layout::{
        FRAME_HEADER_BYTES, FRAME_MAGIC, HEADER_BYTES, MAX_RING_BYTES, MIN_RING_BYTES, RingSide,
        SHM_MAGIC, SHM_VERSION, ShmError, align_up_8, decode_handshake, encode_handshake,
        frame_wire_bytes, max_payload_bytes, stream_chunk_bytes, validate_capacity,
    };
    use crate::stream::ShmClient;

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
}
