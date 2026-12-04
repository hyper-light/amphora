//! `docs/CONCURRENCY_DESIGN.md` Phase 0 Item 0.2: the boot-once `MachineProfile`, its pure parsers
//! of what the Linux kernel exposes, and the budgets derived from it (S0.2.1, S0.2.2, S0.2.3).

use amphora_engine::storage::machine_profile::{
    cgroup_ancestors, linux_durability, parse_cache_size, parse_cgroup_v1_memory_limit,
    parse_cgroup_v2_cpu_max, parse_cgroup_v2_memory_max, parse_meminfo_total,
    parse_proc_self_cgroup, parse_proc_self_limits, parse_transparent_huge_pages, probe_count,
    tightest_memory_limit, DurabilityKind, MachineProfile,
};
use amphora_engine::LimboError;
use std::num::NonZeroUsize;
use std::sync::{Arc, Barrier};

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const GIB: u64 = 1024 * 1024 * 1024;

fn refused<T>(got: amphora_engine::Result<T>) -> bool {
    matches!(got, Err(LimboError::InvalidArgument(_)))
}

fn bytes(n: usize) -> Option<NonZeroUsize> {
    NonZeroUsize::new(n)
}

/// A 1-core, 64 MiB machine with 4 KiB pages and 2 MiB large pages.
fn toaster() -> MachineProfile {
    MachineProfile {
        cores: 1,
        os_page_bytes: 4 * KIB,
        memory_limit_bytes: 64 * 1024 * 1024,
        l1d_bytes: bytes(32 * KIB),
        l2_bytes: bytes(256 * KIB),
        large_page_bytes: bytes(2 * MIB),
        durability_kind: DurabilityKind::PosixFdatasync,
    }
}

/// S0.2.1: call `MachineProfile::current()` 10,000 times from 16 threads released together.
/// Expect: every call answers the same profile and the machine was probed exactly once.
#[test]
fn s0_2_1_ten_thousand_calls_across_sixteen_threads_probe_the_machine_once() {
    const THREADS: usize = 16;
    const CALLS: usize = 10_000;
    let start = Arc::new(Barrier::new(THREADS));
    let workers: Vec<_> = (0..THREADS)
        .map(|_| {
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                (0..CALLS / THREADS)
                    .map(|_| MachineProfile::current())
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let answers: Vec<_> = workers
        .into_iter()
        .flat_map(|worker| worker.join().unwrap())
        .collect();
    assert_eq!(answers.len(), CALLS);
    let first = answers[0].clone().unwrap();
    assert!(answers.iter().all(|a| matches!(a, Ok(p) if *p == first)));
    assert_eq!(probe_count(), 1);
}

/// S0.2.1: the probed profile against the platform's own answers.
/// Expect: cores no more than std's available parallelism, a power-of-two page, memory within the
/// machine's, a valid profile; on Apple Silicon the `sysctl` tool's page, memory and cache sizes,
/// no large pages and `F_FULLFSYNC` durability.
#[test]
fn s0_2_1_the_probed_profile_is_the_platforms_own_answer() {
    let profile = MachineProfile::current().unwrap();
    assert_eq!(profile.checked().unwrap(), profile);
    let parallelism = std::thread::available_parallelism().unwrap().get();
    assert!((1..=parallelism).contains(&profile.cores));
    assert!(profile.os_page_bytes.is_power_of_two());
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        let sysctl = |name: &str| -> u64 {
            let out = std::process::Command::new("/usr/sbin/sysctl")
                .args(["-n", name])
                .output()
                .unwrap();
            String::from_utf8(out.stdout)
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        };
        assert_eq!(profile.cores, parallelism);
        assert_eq!(profile.os_page_bytes as u64, sysctl("hw.pagesize"));
        assert_eq!(profile.memory_limit_bytes, sysctl("hw.memsize"));
        assert_eq!(
            profile.l1d_bytes.map(|n| n.get() as u64),
            Some(sysctl("hw.l1dcachesize"))
        );
        assert_eq!(
            profile.l2_bytes.map(|n| n.get() as u64),
            Some(sysctl("hw.l2cachesize"))
        );
        assert_eq!(profile.large_page_bytes, None);
        assert_eq!(profile.durability_kind, DurabilityKind::MacOsFullFsync);
    }
    #[cfg(windows)]
    assert_eq!(profile.durability_kind, DurabilityKind::WindowsFlushBuffers);
    #[cfg(target_os = "linux")]
    assert!(matches!(
        profile.durability_kind,
        DurabilityKind::LinuxIoUring | DurabilityKind::PosixFdatasync
    ));
}

/// S0.2.2: cgroup v2 `memory.max`.
/// Expect: `max` is no bound, a byte count is that bound, and zero, negative, empty or corrupt
/// text is refused typed.
#[test]
fn s0_2_2_cgroup_v2_memory_max_parses_max_and_bytes_and_refuses_corrupt() {
    assert_eq!(parse_cgroup_v2_memory_max("max\n").unwrap(), None);
    assert_eq!(
        parse_cgroup_v2_memory_max("536870912\n").unwrap(),
        Some(512 * 1024 * 1024)
    );
    for corrupt in ["0\n", "-1\n", "12abc\n", "", "  \n", "max max\n", "1.5\n"] {
        assert!(refused(parse_cgroup_v2_memory_max(corrupt)), "{corrupt:?}");
    }
}

/// S0.2.2: cgroup v2 `cpu.max` ("$MAX $PERIOD").
/// Expect: `max` is no bound; a quota grants its whole cores, at least one; a zero quota or
/// period, a missing period or corrupt text is refused typed.
#[test]
fn s0_2_2_cgroup_v2_cpu_max_grants_whole_cores_and_refuses_corrupt() {
    assert_eq!(parse_cgroup_v2_cpu_max("max 100000\n").unwrap(), None);
    assert_eq!(parse_cgroup_v2_cpu_max("200000 100000\n").unwrap(), Some(2));
    assert_eq!(parse_cgroup_v2_cpu_max("150000 100000\n").unwrap(), Some(1));
    assert_eq!(parse_cgroup_v2_cpu_max("50000 100000\n").unwrap(), Some(1));
    for corrupt in [
        "100000 0\n",
        "0 100000\n",
        "100000\n",
        "max\n",
        "garbage\n",
        "-100000 100000\n",
        "100000 100000 7\n",
        "",
    ] {
        assert!(refused(parse_cgroup_v2_cpu_max(corrupt)), "{corrupt:?}");
    }
}

/// S0.2.2: cgroup v1 `memory.limit_in_bytes`, whose "no limit" is a huge page-rounded number.
/// Expect: a byte count is that bound, the no-limit number loses to the machine's memory with no
/// sentinel picked, and zero, negative or corrupt text is refused typed.
#[test]
fn s0_2_2_cgroup_v1_limit_parses_bytes_and_its_unlimited_value_loses_to_physical() {
    assert_eq!(
        parse_cgroup_v1_memory_limit("268435456\n").unwrap(),
        256 * 1024 * 1024
    );
    let unlimited_4k = parse_cgroup_v1_memory_limit("9223372036854771712\n").unwrap();
    let unlimited_64k = parse_cgroup_v1_memory_limit("9223372036854710272\n").unwrap();
    assert_eq!(
        tightest_memory_limit(16 * GIB, &[Some(unlimited_4k), Some(unlimited_64k)]).unwrap(),
        16 * GIB
    );
    for corrupt in ["0\n", "-1\n", "abc\n", "", "max\n"] {
        assert!(
            refused(parse_cgroup_v1_memory_limit(corrupt)),
            "{corrupt:?}"
        );
    }
}

/// S0.2.2: `/proc/self/cgroup` on a cgroup v2 host and on a v1 (hybrid) host.
/// Expect: the unified (`0::`) path and the v1 memory controller's path; a line without three
/// fields, a relative path or an empty file is refused typed.
#[test]
fn s0_2_2_proc_self_cgroup_finds_unified_and_v1_memory_paths() {
    let v2 = parse_proc_self_cgroup("0::/user.slice/user-1000.slice/session-3.scope\n").unwrap();
    assert_eq!(
        v2.unified,
        Some("/user.slice/user-1000.slice/session-3.scope")
    );
    assert_eq!(v2.memory_v1, None);
    let hybrid = parse_proc_self_cgroup(
        "12:cpu,cpuacct:/docker/abc\n11:memory:/docker/abc\n1:name=systemd:/docker/abc\n0::/docker/abc\n",
    )
    .unwrap();
    assert_eq!(hybrid.memory_v1, Some("/docker/abc"));
    assert_eq!(hybrid.unified, Some("/docker/abc"));
    for corrupt in ["garbage\n", "", "0::user.slice\n", "11:memory\n"] {
        assert!(refused(parse_proc_self_cgroup(corrupt)), "{corrupt:?}");
    }
}

/// S0.2.2: the groups whose limits bound a cgroup.
/// Expect: the group, each ancestor, then the hierarchy's root (`""`); a container's root group
/// (`/`) is the root alone.
#[test]
fn s0_2_2_a_cgroup_is_bounded_by_itself_and_every_ancestor() {
    assert_eq!(
        cgroup_ancestors("/a/b/c").collect::<Vec<_>>(),
        ["/a/b/c", "/a/b", "/a", ""]
    );
    assert_eq!(
        cgroup_ancestors("/a/b/").collect::<Vec<_>>(),
        ["/a/b", "/a", ""]
    );
    assert_eq!(cgroup_ancestors("/").collect::<Vec<_>>(), [""]);
}

/// S0.2.2: `/proc/meminfo`'s `MemTotal:` in KiB.
/// Expect: its bytes; a missing line, a zero, a corrupt or unitless count, or one whose bytes
/// overflow is refused typed.
#[test]
fn s0_2_2_meminfo_total_in_kib_and_refuses_missing_or_corrupt() {
    let meminfo =
        "MemTotal:       16314976 kB\nMemFree:         1234567 kB\nHugepagesize:       2048 kB\n";
    assert_eq!(parse_meminfo_total(meminfo).unwrap(), 16_314_976 * 1024);
    for corrupt in [
        "MemFree:         1234567 kB\n",
        "MemTotal:              0 kB\n",
        "MemTotal:            abc kB\n",
        "MemTotal:       16314976\n",
        "MemTotal:       16314976 MB\n",
        "MemTotal: 18446744073709551615 kB\n",
        "",
    ] {
        assert!(refused(parse_meminfo_total(corrupt)), "{corrupt:?}");
    }
}

/// S0.2.2: `/proc/self/limits`, the soft `RLIMIT_AS` and `RLIMIT_DATA`.
/// Expect: `unlimited` is no bound and a byte count is that bound; a zero, a corrupt count or a
/// missing line is refused typed.
#[test]
fn s0_2_2_proc_self_limits_reads_soft_address_space_and_data() {
    let limits = "Limit                     Soft Limit           Hard Limit           Units     \n\
Max cpu time              unlimited            unlimited            seconds   \n\
Max data size             1073741824           unlimited            bytes     \n\
Max stack size            8388608              unlimited            bytes     \n\
Max address space         unlimited            unlimited            bytes     \n\
Max open files            1024                 524288               files     \n";
    let parsed = parse_proc_self_limits(limits).unwrap();
    assert_eq!(parsed.address_space, None);
    assert_eq!(parsed.data, Some(GIB));
    let both = limits.replace(
        "Max address space         unlimited",
        "Max address space         2147483648",
    );
    let parsed = parse_proc_self_limits(&both).unwrap();
    assert_eq!(parsed.address_space, Some(2 * GIB));
    for corrupt in [
        limits.replace("1073741824           unlimited", "abc           unlimited"),
        limits.replace("1073741824           unlimited", "0           unlimited"),
        limits.replace("Max address space", "Max addr space"),
        limits.replace("Max data size", "Max datum size"),
        String::new(),
    ] {
        assert!(refused(parse_proc_self_limits(&corrupt)), "{corrupt:?}");
    }
}

/// S0.2.2: the tightest of the machine's memory, cgroup v2, cgroup v1 and rlimit bounds.
/// Expect: the smallest bound whichever source gives it; the machine's memory when none is set;
/// a zero machine memory is refused typed.
#[test]
fn s0_2_2_the_tightest_memory_bound_wins() {
    let physical = 16 * GIB;
    let cgroup_v2 = Some(512 * 1024 * 1024);
    let cgroup_v1 = Some(8 * GIB);
    let rlimit_as = Some(GIB);
    assert_eq!(
        tightest_memory_limit(physical, &[cgroup_v2, cgroup_v1, rlimit_as, None]).unwrap(),
        512 * 1024 * 1024
    );
    assert_eq!(
        tightest_memory_limit(physical, &[None, cgroup_v1, rlimit_as]).unwrap(),
        GIB
    );
    assert_eq!(
        tightest_memory_limit(physical, &[None, None, None]).unwrap(),
        physical
    );
    assert_eq!(tightest_memory_limit(physical, &[]).unwrap(), physical);
    assert!(refused(tightest_memory_limit(0, &[cgroup_v2])));
}

/// S0.2.2: a sysfs cache `size` ("48K", as drivers/base/cacheinfo.c prints it).
/// Expect: its bytes; zero, unitless, negative or corrupt text is refused typed.
#[test]
fn s0_2_2_sysfs_cache_size_in_kib_and_refuses_corrupt() {
    assert_eq!(parse_cache_size("48K\n").unwrap().get(), 48 * KIB);
    assert_eq!(parse_cache_size("2048K\n").unwrap().get(), 2 * MIB);
    for corrupt in ["0K\n", "48\n", "K\n", "-48K\n", "48M\n", ""] {
        assert!(refused(parse_cache_size(corrupt)), "{corrupt:?}");
    }
}

/// S0.2.2: Linux durability from the engine's `io_uring` build and `kernel.io_uring_disabled`.
/// Expect: io_uring only when built in and the sysctl reads 0; fdatasync when restricted,
/// disabled, unreadable or not built in; any other value refused typed.
#[test]
fn s0_2_2_linux_durability_uses_io_uring_only_when_built_and_allowed() {
    assert_eq!(
        linux_durability(true, Some("0\n")).unwrap(),
        DurabilityKind::LinuxIoUring
    );
    for fdatasync in [Some("1\n"), Some("2\n"), None] {
        assert_eq!(
            linux_durability(true, fdatasync).unwrap(),
            DurabilityKind::PosixFdatasync
        );
    }
    assert_eq!(
        linux_durability(false, Some("0\n")).unwrap(),
        DurabilityKind::PosixFdatasync
    );
    for corrupt in ["7\n", "x\n", "", "-1\n"] {
        assert!(
            refused(linux_durability(true, Some(corrupt))),
            "{corrupt:?}"
        );
    }
}

/// S0.2.2: transparent huge pages (`enabled` and `hpage_pmd_size`).
/// Expect: the PMD size when the selected mode isn't `never` (2 MiB on x86_64, 512 MiB on a 64 KiB
/// arm64 kernel), none when it is; no selected mode, a zero or non-power-of-two size refused typed.
#[test]
fn s0_2_2_transparent_huge_pages_size_unless_never() {
    assert_eq!(
        parse_transparent_huge_pages("always [madvise] never\n", "2097152\n").unwrap(),
        bytes(2 * MIB)
    );
    assert_eq!(
        parse_transparent_huge_pages("[always] madvise never\n", "536870912\n").unwrap(),
        bytes(512 * MIB)
    );
    assert_eq!(
        parse_transparent_huge_pages("always madvise [never]\n", "2097152\n").unwrap(),
        None
    );
    for (enabled, size) in [
        ("always madvise never\n", "2097152\n"),
        ("[always] [madvise] never\n", "2097152\n"),
        ("[always] madvise never\n", "3000000\n"),
        ("[always] madvise never\n", "0\n"),
        ("[always] madvise never\n", "abc\n"),
    ] {
        assert!(
            refused(parse_transparent_huge_pages(enabled, size)),
            "{enabled:?} {size:?}"
        );
    }
}

/// S0.2.3: a 1-core 64 MiB toaster.
/// Expect: one shard and one worker slot holding all 64 MiB, 2 MiB slabs (a large page fits).
#[test]
fn s0_2_3_a_one_core_toaster_collapses_to_one_shard() {
    let toaster = toaster().checked().unwrap();
    assert_eq!(toaster.shard_count(), 1);
    assert_eq!(toaster.worker_slot_count(), 1);
    assert_eq!(toaster.shard_memory_bytes(), 64 * 1024 * 1024);
    assert_eq!(toaster.worker_memory_bytes(), 64 * 1024 * 1024);
    assert_eq!(toaster.slab_align_bytes(), 2 * MIB);
}

/// S0.2.3: the same memory over more cores, and more memory over the same cores.
/// Expect: shards round up to a power of two, worker slots match cores, each share is the
/// memory over its count, slabs fall back to the OS page once a large page outgrows a shard's
/// share, and doubling the memory doubles every share.
#[test]
fn s0_2_3_budgets_scale_proportionally_with_cores_and_memory() {
    let six = MachineProfile {
        cores: 6,
        ..toaster()
    };
    assert_eq!(six.shard_count(), 8);
    assert_eq!(six.worker_slot_count(), 6);
    assert_eq!(six.shard_memory_bytes(), 8 * 1024 * 1024);
    assert_eq!(six.worker_memory_bytes(), 11_184_810);
    assert_eq!(six.slab_align_bytes(), 2 * MIB);

    let sixty_four = MachineProfile {
        cores: 64,
        ..toaster()
    };
    assert_eq!(sixty_four.shard_count(), 64);
    assert_eq!(sixty_four.shard_memory_bytes(), 1024 * 1024);
    assert_eq!(sixty_four.slab_align_bytes(), 4 * KIB);

    let doubled = MachineProfile {
        memory_limit_bytes: 128 * 1024 * 1024,
        ..six
    };
    assert_eq!(doubled.shard_memory_bytes(), 16 * 1024 * 1024);
    assert_eq!(doubled.worker_memory_bytes(), 22_369_621);
}

/// S0.2.3: Apple Silicon's 16 KiB pages and a 64 KiB-page arm64 Linux kernel's 512 MiB THP.
/// Expect: 16 KiB slabs without large pages; on the 64 KiB kernel, 64 KiB slabs while 512 MiB
/// outgrows a shard's share and 512 MiB slabs once it fits.
#[test]
fn s0_2_3_slabs_follow_16k_apple_and_64k_arm64_linux_pages() {
    let apple = MachineProfile {
        cores: 10,
        os_page_bytes: 16 * KIB,
        memory_limit_bytes: 16 * GIB,
        large_page_bytes: None,
        durability_kind: DurabilityKind::MacOsFullFsync,
        ..toaster()
    }
    .checked()
    .unwrap();
    assert_eq!(apple.shard_count(), 16);
    assert_eq!(apple.slab_align_bytes(), 16 * KIB);

    let arm64_toaster = MachineProfile {
        os_page_bytes: 64 * KIB,
        large_page_bytes: bytes(512 * MIB),
        ..toaster()
    }
    .checked()
    .unwrap();
    assert_eq!(arm64_toaster.slab_align_bytes(), 64 * KIB);

    let arm64_server = MachineProfile {
        cores: 4,
        memory_limit_bytes: 4 * GIB,
        ..arm64_toaster
    };
    assert_eq!(arm64_server.shard_memory_bytes(), GIB);
    assert_eq!(arm64_server.slab_align_bytes(), 512 * MIB);
}

/// S0.2.3: profiles no machine can have.
/// Expect: zero cores, a zero or non-power-of-two page, less memory than a page, or a large page
/// that isn't a power of two or is smaller than the page are refused typed.
#[test]
fn s0_2_3_impossible_profiles_are_refused() {
    let impossible = [
        MachineProfile {
            cores: 0,
            ..toaster()
        },
        MachineProfile {
            os_page_bytes: 0,
            ..toaster()
        },
        MachineProfile {
            os_page_bytes: 12345,
            ..toaster()
        },
        MachineProfile {
            memory_limit_bytes: 1024,
            ..toaster()
        },
        MachineProfile {
            large_page_bytes: bytes(3 * MIB),
            ..toaster()
        },
        MachineProfile {
            large_page_bytes: bytes(KIB),
            ..toaster()
        },
    ];
    for profile in impossible {
        assert!(refused(profile.checked()), "{profile:?}");
    }
}

/// Item 0.2: the profile is a small immutable descriptor.
/// Expect: it is `Copy` and fits one 64-byte cache line.
#[test]
fn item_0_2_the_profile_fits_one_cache_line() {
    fn copy<T: Copy>(_: T) {}
    copy(toaster());
    assert!(std::mem::size_of::<MachineProfile>() <= 64);
}
