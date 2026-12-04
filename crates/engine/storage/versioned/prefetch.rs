//! Amphora: a read-prefetch hint for the cache line a probe touches next
//! (`docs/CONCURRENCY_DESIGN_PT2.md`, Phase 6 Item 6.1). The coroutine scheduler
//! ([`super::coro_sched`]) issues it before it yields a probe, so the line is on its way to L1
//! while other probes run.
//!
//! CLAUDE.md §12 is to name this file: the hint is one instruction each architecture offers only
//! through `asm!` or an `unsafe` intrinsic. It is emitted only where that instruction's own
//! requirement holds: a 64-bit `aarch64` address register for `PRFM` (an ILP32 target hands the
//! template a 32-bit `w` register), and SSE enabled for `_mm_prefetch` (a target built without it,
//! such as a soft-float kernel, may not run it). Miri runs no inline assembly or vendor
//! intrinsic, and every other target compiles the hint to nothing.

/// Asks the core to start loading the cache line holding `ptr` into L1 for a read.
///
/// A hint only: it never dereferences `ptr`, faults or changes what any load returns, so any
/// address (dangling, unmapped or null) is sound to pass.
#[inline]
pub fn prefetch_read(ptr: *const u8) {
    #[cfg(all(target_arch = "aarch64", target_pointer_width = "64", not(miri)))]
    prefetch_aarch64(ptr);
    #[cfg(all(target_arch = "x86_64", target_feature = "sse", not(miri)))]
    prefetch_x86_64(ptr);
    #[cfg(not(any(
        all(target_arch = "aarch64", target_pointer_width = "64", not(miri)),
        all(target_arch = "x86_64", target_feature = "sse", not(miri))
    )))]
    let _ = ptr;
}

#[cfg(all(target_arch = "aarch64", target_pointer_width = "64", not(miri)))]
#[inline]
#[expect(
    unsafe_code,
    reason = "PRFM is reachable only through asm!; CLAUDE.md §12 is to name this file"
)]
fn prefetch_aarch64(ptr: *const u8) {
    // SAFETY: PRFM is a memory hint (Arm ARM DDI 0487, "PRFM (immediate)"): its effect is
    // IMPLEMENTATION DEFINED, it raises no synchronous Data Abort for an unmapped or faulting
    // address, and it reads only its address register. It writes no memory, no stack and no flags,
    // which `readonly`, `nostack` and `preserves_flags` state to the compiler.
    unsafe {
        core::arch::asm!(
            "prfm pldl1keep, [{p}]",
            p = in(reg) ptr,
            options(readonly, nostack, preserves_flags)
        );
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "sse", not(miri)))]
#[inline]
#[expect(
    unsafe_code,
    reason = "_mm_prefetch is an unsafe intrinsic; CLAUDE.md §12 is to name this file"
)]
fn prefetch_x86_64(ptr: *const u8) {
    let line = ptr.cast::<i8>();
    // SAFETY: PREFETCHT0 is a hint that doesn't affect program behaviour and raises no exception
    // for any address (Intel SDM Vol. 2B, "PREFETCHh"); its one requirement, SSE, is enabled for
    // this build: this function exists only under `target_feature = "sse"`.
    unsafe {
        core::arch::x86_64::_mm_prefetch(line, core::arch::x86_64::_MM_HINT_T0);
    }
}
