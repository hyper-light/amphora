//! Host monotonic clock matching `hyper-rt`'s `shard_clock_ns()` domain so `SaidOffsets`
//! timestamps (`rang_ns`, `awake_ns`) agree across client and server processes, plus per-thread
//! CPU accounting matching `hyper-rt`'s `thread_cpu_now()`.
#![allow(unsafe_code)]

/// Format: nanoseconds per second (SI units).
#[cfg(unix)]
const NS_PER_SECOND: u64 = 1_000_000_000;

/// Format: fixed-point scale shift matching `hyper-rt/src/machine/clock.rs`.
#[cfg(target_os = "macos")]
const SCALE_BITS: u32 = 32;

#[cfg(target_os = "macos")]
// SAFETY: `mach_continuous_time` (`<mach/mach_time.h>`, macOS 10.12+) takes no arguments,
// reads the system's continuous timebase, and touches no process memory.
unsafe extern "C" {
    safe fn mach_continuous_time() -> u64;
}

#[cfg(target_os = "macos")]
fn scale_of(numer: u32, denom: u32) -> Option<u64> {
    let denom = u64::from(denom);
    u64::from(numer)
        .checked_shl(SCALE_BITS)?
        .checked_add(denom / 2)?
        .checked_div(denom)
        .filter(|scale| *scale > 0)
}

#[cfg(target_os = "macos")]
fn ticks_to_ns(ticks: u64, scale: u64) -> u64 {
    u128::from(ticks)
        .saturating_mul(u128::from(scale))
        .checked_shr(SCALE_BITS)
        .and_then(|ns| u64::try_from(ns).ok())
        .unwrap_or(u64::MAX)
}

#[cfg(target_os = "macos")]
#[expect(
    deprecated,
    reason = "libc deprecates its Mach declarations in favor of mach2; declarations match hyper-rt"
)]
fn continuous_scale() -> Option<u64> {
    static SCALE: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *SCALE.get_or_init(|| {
        let mut info = libc::mach_timebase_info { numer: 0, denom: 0 };
        // SAFETY: writes two `u32` fields into our live local struct; status is checked.
        let status = unsafe { libc::mach_timebase_info(&raw mut info) };
        if status != libc::KERN_SUCCESS {
            return None;
        }
        scale_of(info.numer, info.denom)
    })
}

#[cfg(unix)]
fn clock_gettime_ns(clock_id: libc::clockid_t) -> Option<u64> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `&raw mut ts` points to a live writable `timespec`; return status is checked.
    let rc = unsafe { libc::clock_gettime(clock_id, &raw mut ts) };
    if rc != 0 {
        return None;
    }
    let sec = u64::try_from(ts.tv_sec).ok()?;
    let nsec = u64::try_from(ts.tv_nsec).ok()?;
    sec.checked_mul(NS_PER_SECOND)?.checked_add(nsec)
}

/// Host monotonic timestamp in nanoseconds in the same clock domain as `hyper-rt::shard_clock_ns`:
/// - macOS: `mach_continuous_time` scaled by `mach_timebase_info` (commpage, ~4.8 ns/read)
/// - Linux: `CLOCK_BOOTTIME` (vDSO)
/// - Windows: `QueryInterruptTimePrecise` (100 ns ticks)
#[cfg(target_os = "macos")]
#[inline]
pub fn host_clock_ns() -> u64 {
    match continuous_scale() {
        Some(scale) => ticks_to_ns(mach_continuous_time(), scale),
        None => clock_gettime_ns(libc::CLOCK_MONOTONIC).unwrap_or(0),
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
#[inline]
pub fn host_clock_ns() -> u64 {
    #[cfg(target_os = "linux")]
    let id = libc::CLOCK_BOOTTIME;
    #[cfg(not(target_os = "linux"))]
    let id = libc::CLOCK_MONOTONIC;
    clock_gettime_ns(id).unwrap_or(0)
}

#[cfg(windows)]
#[inline]
pub fn host_clock_ns() -> u64 {
    /// Format: Win32 interrupt-time unit is 100 nanoseconds (`realtimeapiset.h`).
    const NS_PER_TICK: u64 = 100;
    let mut ticks = 0u64;
    // SAFETY: writes one `u64` into our live local variable; API has no failure return.
    unsafe {
        windows_sys::Win32::System::WindowsProgramming::QueryInterruptTimePrecise(&raw mut ticks);
    }
    ticks.saturating_mul(NS_PER_TICK)
}

/// Calling thread's CPU time (`CLOCK_THREAD_CPUTIME_ID` in ns on Unix; `QueryThreadCycleTime` in
/// cycles on Windows). Used strictly to compare sleep/bell CPU cost against spinning CPU cost.
#[cfg(unix)]
#[inline]
pub fn thread_cpu_now() -> Option<u64> {
    clock_gettime_ns(libc::CLOCK_THREAD_CPUTIME_ID)
}

#[cfg(windows)]
#[inline]
pub fn thread_cpu_now() -> Option<u64> {
    use windows_sys::Win32::System::Threading::GetCurrentThread;
    use windows_sys::Win32::System::WindowsProgramming::QueryThreadCycleTime;
    let mut cycles = 0u64;
    // SAFETY: `GetCurrentThread()` returns the calling thread pseudo-handle; `cycles` is live.
    let ok = unsafe { QueryThreadCycleTime(GetCurrentThread(), &raw mut cycles) };
    if ok != 0 { Some(cycles) } else { None }
}
