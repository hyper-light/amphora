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

pub use layout::{MAX_RING_BYTES, MIN_RING_BYTES, RingSide, SHM_MAGIC, SHM_VERSION, ShmError};
pub use stream::ShmClient;

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::path::{Path, PathBuf};
    #[cfg(unix)]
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
}
