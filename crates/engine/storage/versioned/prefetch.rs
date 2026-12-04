//! Amphora: a read-prefetch hint for the cache line a probe touches next
//! (`docs/CONCURRENCY_DESIGN_PT2.md`, Phase 6 Item 6.1). The coroutine scheduler
//! ([`super::coro_sched`]) issues it before it yields a probe, so the line is on its way to L1
//! while other probes run.
//!
//! CLAUDE.md §12 is to name this file: the hint is one instruction each architecture offers only
//! through `asm!` or an `unsafe` intrinsic. Every other target compiles the hint to nothing.

/// Asks the core to start loading the cache line holding `ptr` into L1 for a read.
///
/// A hint only: it never dereferences `ptr`, faults or changes what any load returns, so any
/// address (dangling, unmapped or null) is sound to pass.
#[inline]
pub fn prefetch_read(ptr: *const u8) {
    #[cfg(target_arch = "aarch64")]
    prefetch_aarch64(ptr);
    #[cfg(target_arch = "x86_64")]
    prefetch_x86_64(ptr);
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = ptr;
}

#[cfg(target_arch = "aarch64")]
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

#[cfg(target_arch = "x86_64")]
#[inline]
#[expect(
    unsafe_code,
    reason = "_mm_prefetch is an unsafe intrinsic; CLAUDE.md §12 is to name this file"
)]
fn prefetch_x86_64(ptr: *const u8) {
    let line = ptr.cast::<i8>();
    // SAFETY: PREFETCHT0 is a hint that doesn't affect program behaviour and raises no exception
    // for any address (Intel SDM Vol. 2B, "PREFETCHh"); its one requirement, SSE, is in the x86_64
    // baseline every x86_64 target enables.
    unsafe {
        core::arch::x86_64::_mm_prefetch(line, core::arch::x86_64::_MM_HINT_T0);
    }
}
