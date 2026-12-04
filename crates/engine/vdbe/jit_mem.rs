//! The W^X code arena Tier-1 copy-and-patch kernels run from (P2-9.1, design item 9.1, risk 3).
//!
//! The one file of Tier 1 that uses `unsafe`, which CLAUDE.md §12 is to name: it maps executable memory, flips each slot between writable and
//! executable, invalidates the instruction cache after every write, and calls the code it holds.
//! Everything else about Tier 1 (`copy_patch`) is safe Rust.
//!
//! The arena is one mapping fixed at creation from the caller's byte budget, cut into slots of one
//! OS page: the unit `mprotect(2)` and `VirtualProtect` change protection at, so making one slot
//! executable never touches a neighbour another thread runs in. A slot is reused by a FIFO hand,
//! and only when no execution pins it (`EpochSlotGuard`); every reuse bumps the slot's generation,
//! and every arena has its own id, so a ticket to evicted code, or to another arena's, is refused
//! as `Stale` instead of running whatever the slot holds now.

use crate::vdbe::copy_patch::KernelFrame;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Why the arena can't hold or run a kernel. Every variant leaves execution on Tier 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeArenaError {
    /// The OS refused executable memory: `EACCES`/`EPERM` (SELinux `execmem`, hardened runtime
    /// without the JIT entitlement), Windows arbitrary-code guard, or `ExecPolicy::NoExecSandbox`.
    ExecDenied { os_error: Option<i32> },
    /// The budget is smaller than one slot.
    BudgetTooSmall {
        budget_bytes: usize,
        slot_bytes: usize,
    },
    /// The stitched program is longer than a slot.
    ProgramTooLarge { len: usize, slot_bytes: usize },
    /// The stitched program has no bytes to run.
    EmptyProgram,
    /// Every slot is pinned by a running execution; nothing may be evicted.
    AllSlotsPinned { slots: usize },
    /// The ticket was issued by another arena, or its slot was reused since.
    Stale,
    /// The kernel's buffers are smaller than the columns its code addresses.
    FrameTooSmall { needed: usize, given: usize },
    /// The kernel, or the batch, was made for another plan than the one it was run with.
    WrongPlan,
    /// A slot's generation counter, or the arenas' id counter, is exhausted.
    GenerationExhausted,
    /// This target has no executable-memory path.
    Unsupported,
    /// An OS memory call failed for a reason other than policy.
    Os {
        call: &'static str,
        os_error: Option<i32>,
    },
}

impl std::fmt::Display for CodeArenaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for CodeArenaError {}

/// Whether the arena may ask the OS for executable memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecPolicy {
    /// Ask the OS; its answer decides.
    Os,
    /// Behave as a sandbox that refuses executable memory (S9.1.3).
    NoExecSandbox,
}

/// A slot's claim on the code it was given; `pin` turns it into a running guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotTicket {
    arena: u64,
    index: usize,
    generation: u64,
}

/// The pin-count bit an evicting writer holds while it owns a slot exclusively.
const RECLAIMING: u64 = 0x8000_0000_0000_0000;

/// The next `CodeArena::id`; ids are never reused within a process.
static NEXT_ARENA_ID: AtomicU64 = AtomicU64::new(1);

/// A writer's exclusive claim on a slot no execution pins. Dropping it, also while unwinding
/// from a panicking `write`, gives the slot back.
struct Reclaim<'a>(&'a AtomicU64);

impl<'a> Reclaim<'a> {
    fn claim(pins: &'a AtomicU64) -> Option<Self> {
        pins.compare_exchange(0, RECLAIMING, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Self(pins))
    }
}

impl Drop for Reclaim<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(RECLAIMING, Ordering::Release);
    }
}

struct Slot {
    /// Executions inside the slot, plus `RECLAIMING` while a writer owns it.
    pins: AtomicU64,
    /// Bumped on every reuse; 0 means the slot never held code.
    generation: AtomicU64,
    /// Slot-major columns the code addresses, so a call can refuse buffers too small for it.
    columns: AtomicUsize,
}

/// The fixed, budget-sized executable arena.
pub struct CodeArena {
    id: u64,
    region: platform::Region,
    slot_bytes: usize,
    slots: Box<[Slot]>,
    hand: AtomicUsize,
}

// SAFETY: the mapping is owned by the arena and freed only on drop. A slot's bytes are written only
// by the thread holding `RECLAIMING` on it (no pins, no other writer), and executions only read
// bytes published before their pin (Release on unpin of the writer, Acquire on pin).
#[expect(
    unsafe_code,
    reason = "the W^X code arena; CLAUDE.md §12 is to name this file"
)]
unsafe impl Send for CodeArena {}
// SAFETY: as for `Send`; every shared field is atomic.
#[expect(
    unsafe_code,
    reason = "the W^X code arena; CLAUDE.md §12 is to name this file"
)]
unsafe impl Sync for CodeArena {}

/// What `install` did to make room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Installed {
    pub ticket: SlotTicket,
    /// Whether older code was evicted from the slot.
    pub evicted: bool,
}

impl CodeArena {
    /// Maps `budget_bytes / page_size` slots and proves the OS lets them execute.
    pub fn new(budget_bytes: usize, policy: ExecPolicy) -> Result<Self, CodeArenaError> {
        if policy == ExecPolicy::NoExecSandbox {
            return Err(CodeArenaError::ExecDenied { os_error: None });
        }
        let slot_bytes = platform::page_size()?;
        let count = budget_bytes
            .checked_div(slot_bytes)
            .filter(|&n| n > 0)
            .ok_or(CodeArenaError::BudgetTooSmall {
                budget_bytes,
                slot_bytes,
            })?;
        let len = count
            .checked_mul(slot_bytes)
            .ok_or(CodeArenaError::BudgetTooSmall {
                budget_bytes,
                slot_bytes,
            })?;
        let region = platform::Region::map(len)?;
        region.probe_exec(slot_bytes)?;
        let slots = (0..count)
            .map(|_| Slot {
                pins: AtomicU64::new(0),
                generation: AtomicU64::new(0),
                columns: AtomicUsize::new(0),
            })
            .collect();
        let id = NEXT_ARENA_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| CodeArenaError::GenerationExhausted)?;
        Ok(Self {
            id,
            region,
            slot_bytes,
            slots,
            hand: AtomicUsize::new(0),
        })
    }

    pub fn slot_bytes(&self) -> usize {
        self.slot_bytes
    }

    pub fn slots(&self) -> usize {
        self.slots.len()
    }

    /// Claims the slot under the FIFO hand that no execution pins, lets `write` stitch `len`
    /// bytes straight into it, then makes it executable and invalidates the instruction cache.
    /// Sweeps every slot once from where the hand stood, so concurrent writers moving the hand
    /// can't make it skip one; refuses `AllSlotsPinned` only when every slot is running.
    pub(crate) fn install(
        &self,
        len: usize,
        columns: usize,
        write: impl FnOnce(&mut [u8]) -> Result<(), CodeArenaError>,
    ) -> Result<Installed, CodeArenaError> {
        if len == 0 {
            return Err(CodeArenaError::EmptyProgram);
        }
        if len > self.slot_bytes {
            return Err(CodeArenaError::ProgramTooLarge {
                len,
                slot_bytes: self.slot_bytes,
            });
        }
        let count = self.slots.len();
        let start = self.hand.fetch_add(1, Ordering::Relaxed);
        for step in 0..count {
            let at = start.wrapping_add(step);
            let index = at
                .checked_rem(count)
                .ok_or(CodeArenaError::AllSlotsPinned { slots: count })?;
            let Some(slot) = self.slots.get(index) else {
                continue;
            };
            let Some(_claim) = Reclaim::claim(&slot.pins) else {
                continue;
            };
            self.hand.fetch_max(at.wrapping_add(1), Ordering::Relaxed);
            return self.fill(slot, index, len, columns, write);
        }
        Err(CodeArenaError::AllSlotsPinned { slots: count })
    }

    fn fill(
        &self,
        slot: &Slot,
        index: usize,
        len: usize,
        columns: usize,
        write: impl FnOnce(&mut [u8]) -> Result<(), CodeArenaError>,
    ) -> Result<Installed, CodeArenaError> {
        let old = slot.generation.load(Ordering::Relaxed);
        let generation = old
            .checked_add(1)
            .ok_or(CodeArenaError::GenerationExhausted)?;
        slot.generation.store(generation, Ordering::Relaxed);
        let offset = index
            .checked_mul(self.slot_bytes)
            .ok_or(CodeArenaError::Stale)?;
        self.region
            .write_slot(offset, self.slot_bytes, len, write)?;
        slot.columns.store(columns, Ordering::Relaxed);
        Ok(Installed {
            ticket: SlotTicket {
                arena: self.id,
                index,
                generation,
            },
            evicted: old != 0,
        })
    }

    /// Pins the ticket's slot so no writer can reuse it while the guard lives.
    pub fn pin(&self, ticket: SlotTicket) -> Result<EpochSlotGuard<'_>, CodeArenaError> {
        if ticket.arena != self.id {
            return Err(CodeArenaError::Stale);
        }
        let slot = self.slots.get(ticket.index).ok_or(CodeArenaError::Stale)?;
        let before = slot.pins.fetch_add(1, Ordering::Acquire);
        let guard = EpochSlotGuard {
            arena: self,
            slot,
            index: ticket.index,
        };
        if before & RECLAIMING != 0 || slot.generation.load(Ordering::Acquire) != ticket.generation
        {
            return Err(CodeArenaError::Stale);
        }
        Ok(guard)
    }
}

/// A running execution's hold on one slot; while it lives the slot is never rewritten.
pub struct EpochSlotGuard<'a> {
    arena: &'a CodeArena,
    slot: &'a Slot,
    index: usize,
}

impl Drop for EpochSlotGuard<'_> {
    fn drop(&mut self) {
        self.slot.pins.fetch_sub(1, Ordering::Release);
    }
}

impl EpochSlotGuard<'_> {
    /// Runs the slot's kernel on `frame`, pointing it at `values` and `nulls`, which must hold the
    /// `columns` slot-major columns of `frame.rows` rows the code addresses.
    pub(crate) fn call(
        &self,
        frame: &mut KernelFrame,
        values: &mut [u64],
        nulls: &mut [u8],
    ) -> Result<(), CodeArenaError> {
        let columns = self.slot.columns.load(Ordering::Acquire);
        let rows = usize::try_from(frame.rows).map_err(|_| CodeArenaError::FrameTooSmall {
            needed: usize::MAX,
            given: values.len(),
        })?;
        let needed = columns
            .checked_mul(rows)
            .ok_or(CodeArenaError::FrameTooSmall {
                needed: usize::MAX,
                given: values.len(),
            })?;
        let given = values.len().min(nulls.len());
        if given < needed {
            return Err(CodeArenaError::FrameTooSmall { needed, given });
        }
        frame.values = values.as_mut_ptr();
        frame.nulls = nulls.as_mut_ptr();
        let offset = self
            .index
            .checked_mul(self.arena.slot_bytes)
            .ok_or(CodeArenaError::Stale)?;
        self.arena.region.call(offset, frame)
    }
}

#[cfg(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
))]
#[expect(
    unsafe_code,
    reason = "the W^X code arena; CLAUDE.md §12 is to name this file"
)]
mod platform {
    use super::CodeArenaError;
    use crate::vdbe::copy_patch::KernelFrame;
    use std::ptr::NonNull;

    #[cfg(target_os = "macos")]
    unsafe extern "C" {
        /// libkern/OSCacheControl.h: makes `len` bytes at `start` coherent for instruction fetch.
        fn sys_icache_invalidate(start: *mut libc::c_void, len: libc::size_t);
    }

    fn last_error(call: &'static str) -> CodeArenaError {
        let os_error = std::io::Error::last_os_error().raw_os_error();
        match os_error {
            Some(libc::EACCES) | Some(libc::EPERM) => CodeArenaError::ExecDenied { os_error },
            _ => CodeArenaError::Os { call, os_error },
        }
    }

    pub(super) fn page_size() -> Result<usize, CodeArenaError> {
        // SAFETY: sysconf reads a system value by name and touches no memory of ours.
        let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        usize::try_from(size)
            .ok()
            .filter(|&n| n > 0)
            .ok_or(CodeArenaError::Os {
                call: "sysconf",
                os_error: None,
            })
    }

    pub(super) struct Region {
        base: NonNull<u8>,
        len: usize,
    }

    impl Region {
        pub(super) fn map(len: usize) -> Result<Self, CodeArenaError> {
            #[cfg(target_os = "macos")]
            let (prot, flags) = (
                libc::PROT_READ | libc::PROT_WRITE | libc::PROT_EXEC,
                libc::MAP_PRIVATE | libc::MAP_ANON | libc::MAP_JIT,
            );
            #[cfg(target_os = "linux")]
            let (prot, flags) = (
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            );
            // SAFETY: an anonymous private mapping at an address the kernel picks; no memory of
            // ours is touched. MAP_FAILED is checked before the pointer is used.
            let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, prot, flags, -1, 0) };
            if ptr == libc::MAP_FAILED {
                return Err(last_error("mmap"));
            }
            let base = NonNull::new(ptr.cast::<u8>()).ok_or(CodeArenaError::Os {
                call: "mmap",
                os_error: None,
            })?;
            Ok(Self { base, len })
        }

        /// Proves the OS lets a slot execute (Linux `execmem` policy answers only at `mprotect`).
        pub(super) fn probe_exec(&self, slot_bytes: usize) -> Result<(), CodeArenaError> {
            #[cfg(target_os = "linux")]
            {
                self.protect(0, slot_bytes, libc::PROT_READ | libc::PROT_EXEC)?;
                self.protect(0, slot_bytes, libc::PROT_READ | libc::PROT_WRITE)?;
            }
            #[cfg(target_os = "macos")]
            let _ = slot_bytes;
            Ok(())
        }

        #[cfg(target_os = "linux")]
        fn protect(&self, offset: usize, len: usize, prot: i32) -> Result<(), CodeArenaError> {
            let ptr = self
                .base
                .as_ptr()
                .wrapping_add(offset)
                .cast::<libc::c_void>();
            // SAFETY: `offset..offset + len` is a page-aligned range of this mapping (callers pass
            // whole slots), and only its protection changes.
            if unsafe { libc::mprotect(ptr, len, prot) } != 0 {
                return Err(last_error("mprotect"));
            }
            Ok(())
        }

        /// Makes the slot writable to this thread, lets `write` fill its first `len` bytes, makes
        /// it executable, and invalidates the instruction cache over them.
        pub(super) fn write_slot(
            &self,
            offset: usize,
            slot_bytes: usize,
            len: usize,
            write: impl FnOnce(&mut [u8]) -> Result<(), CodeArenaError>,
        ) -> Result<(), CodeArenaError> {
            let end = offset
                .checked_add(slot_bytes)
                .ok_or(CodeArenaError::Stale)?;
            if end > self.len || len > slot_bytes {
                return Err(CodeArenaError::Stale);
            }
            let ptr = self.base.as_ptr().wrapping_add(offset);
            #[cfg(target_os = "linux")]
            self.protect(offset, slot_bytes, libc::PROT_READ | libc::PROT_WRITE)?;
            let written = {
                #[cfg(target_os = "macos")]
                let _writable = JitWritable::new();
                // SAFETY: the caller holds the slot exclusively (`RECLAIMING`, no pins), the range
                // is inside the mapping (checked above), and it is writable to this thread.
                let bytes = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
                write(bytes)
            };
            written?;
            #[cfg(target_os = "linux")]
            self.protect(offset, slot_bytes, libc::PROT_READ | libc::PROT_EXEC)?;
            invalidate_icache(ptr, len);
            Ok(())
        }

        pub(super) fn call(
            &self,
            offset: usize,
            frame: &mut KernelFrame,
        ) -> Result<(), CodeArenaError> {
            if offset >= self.len {
                return Err(CodeArenaError::Stale);
            }
            let entry = self.base.as_ptr().wrapping_add(offset);
            // Arm ARM B2.2.5: a thread other than the writer synchronizes its context before it
            // fetches newly written instructions; the writer's cache maintenance
            // (`sys_icache_invalidate` on macOS, `dc cvau`/`ic ivau` on Linux) doesn't do it for
            // other cores.
            #[cfg(target_arch = "aarch64")]
            // SAFETY: barrier only.
            unsafe {
                std::arch::asm!("isb", options(nostack));
            }
            #[cfg(target_arch = "x86_64")]
            // SAFETY: the slot holds a kernel `copy_patch` stitched from its verified SysV AMD64
            // stencils (`x64.s`, taking `frame` in `rdi`), executable and cache-coherent since
            // `write_slot`, and pinned against reuse by the caller's guard. The kernel reads and
            // writes only `frame` and the `columns * rows` values and nulls the guard checked
            // `frame` points to.
            let kernel = unsafe {
                std::mem::transmute::<*mut u8, unsafe extern "sysv64" fn(*mut KernelFrame)>(entry)
            };
            #[cfg(not(target_arch = "x86_64"))]
            // SAFETY: the slot holds a kernel `copy_patch` stitched from its verified stencils for
            // this ISA, executable and cache-coherent since `write_slot`, and pinned against
            // reuse by the caller's guard. The kernel reads and writes only `frame` and the
            // `columns * rows` values and nulls the guard checked `frame` points to.
            let kernel = unsafe {
                std::mem::transmute::<*mut u8, unsafe extern "C" fn(*mut KernelFrame)>(entry)
            };
            // SAFETY: as above.
            unsafe { kernel(frame) };
            Ok(())
        }
    }

    /// This thread's writable view of MAP_JIT memory. Dropping it, also while unwinding from a
    /// panicking `write`, gives the thread back its executable view.
    #[cfg(target_os = "macos")]
    struct JitWritable;

    #[cfg(target_os = "macos")]
    impl JitWritable {
        fn new() -> Self {
            // SAFETY: toggles only this thread's view of MAP_JIT memory to writable.
            unsafe { libc::pthread_jit_write_protect_np(0) };
            Self
        }
    }

    #[cfg(target_os = "macos")]
    impl Drop for JitWritable {
        fn drop(&mut self) {
            // SAFETY: restores only this thread's executable view of MAP_JIT memory.
            unsafe { libc::pthread_jit_write_protect_np(1) };
        }
    }

    #[cfg(target_os = "macos")]
    fn invalidate_icache(ptr: *mut u8, len: usize) {
        // SAFETY: `ptr..ptr + len` lies in this mapping; the call only maintains caches.
        unsafe { sys_icache_invalidate(ptr.cast::<libc::c_void>(), len) };
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn invalidate_icache(_ptr: *mut u8, _len: usize) {
        // x86_64 keeps instruction fetch coherent with stores (Intel SDM vol. 3 §8.1.3); the
        // `mprotect` before execution serializes every core through its TLB shootdown.
    }

    /// Arm ARM B2.4.4: clean each data line to the point of unification, invalidate each
    /// instruction line, then synchronize; line sizes come from `CTR_EL0`.
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    fn invalidate_icache(ptr: *mut u8, len: usize) {
        let ctr: u64;
        // SAFETY: CTR_EL0 is readable at EL0 on Linux (it traps and emulates when it isn't).
        unsafe { std::arch::asm!("mrs {}, ctr_el0", out(reg) ctr, options(nomem, nostack)) };
        let field = |shift: u32| u32::try_from(ctr.checked_shr(shift).unwrap_or(0) & 0xf).ok();
        let dline = field(16).and_then(|log2_words| 4u64.checked_shl(log2_words));
        let iline = field(0).and_then(|log2_words| 4u64.checked_shl(log2_words));
        let start = u64::try_from(ptr.addr()).unwrap_or(0);
        let end = start.saturating_add(u64::try_from(len).unwrap_or(0));
        for (line, op) in [(dline, 0u8), (iline, 1u8)] {
            let Some(line) = line.filter(|&l| l > 0) else {
                continue;
            };
            let mut at = start & !(line.wrapping_sub(1));
            while at < end {
                // SAFETY: cache maintenance by address on lines of this mapping.
                unsafe {
                    if op == 0 {
                        std::arch::asm!("dc cvau, {}", in(reg) at, options(nostack));
                    } else {
                        std::arch::asm!("ic ivau, {}", in(reg) at, options(nostack));
                    }
                }
                at = at.saturating_add(line);
            }
            // SAFETY: barriers only.
            unsafe { std::arch::asm!("dsb ish", options(nostack)) };
        }
        // SAFETY: barrier only.
        unsafe { std::arch::asm!("isb", options(nostack)) };
    }

    impl Drop for Region {
        fn drop(&mut self) {
            // SAFETY: unmaps exactly the mapping `map` made; no guard outlives the arena.
            unsafe { libc::munmap(self.base.as_ptr().cast::<libc::c_void>(), self.len) };
        }
    }
}

#[cfg(all(windows, any(target_arch = "aarch64", target_arch = "x86_64")))]
#[expect(
    unsafe_code,
    reason = "the W^X code arena; CLAUDE.md §12 is to name this file"
)]
mod platform {
    use super::CodeArenaError;
    use crate::vdbe::copy_patch::KernelFrame;
    use std::ptr::NonNull;
    use windows_sys::Win32::System::Diagnostics::Debug::FlushInstructionCache;
    use windows_sys::Win32::System::Memory::{
        VirtualAlloc, VirtualFree, VirtualProtect, MEM_COMMIT, MEM_RELEASE, MEM_RESERVE,
        PAGE_EXECUTE_READ, PAGE_PROTECTION_FLAGS, PAGE_READWRITE,
    };
    use windows_sys::Win32::System::SystemInformation::{GetSystemInfo, SYSTEM_INFO};
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    /// winerror.h: the arbitrary code guard refused dynamic code.
    const ERROR_DYNAMIC_CODE_BLOCKED: i32 = 1655;
    /// winerror.h: a policy refused the protection (`VirtualProtect` to `PAGE_EXECUTE_READ`).
    const ERROR_ACCESS_DENIED: i32 = 5;

    fn last_error(call: &'static str) -> CodeArenaError {
        let os_error = std::io::Error::last_os_error().raw_os_error();
        if matches!(
            os_error,
            Some(ERROR_DYNAMIC_CODE_BLOCKED | ERROR_ACCESS_DENIED)
        ) {
            CodeArenaError::ExecDenied { os_error }
        } else {
            CodeArenaError::Os { call, os_error }
        }
    }

    pub(super) fn page_size() -> Result<usize, CodeArenaError> {
        // SAFETY: SYSTEM_INFO is plain data; GetSystemInfo fills it.
        let mut info: SYSTEM_INFO = unsafe { std::mem::zeroed() };
        // SAFETY: `info` is a valid, writable SYSTEM_INFO.
        unsafe { GetSystemInfo(&mut info) };
        usize::try_from(info.dwPageSize)
            .ok()
            .filter(|&n| n > 0)
            .ok_or(CodeArenaError::Os {
                call: "GetSystemInfo",
                os_error: None,
            })
    }

    pub(super) struct Region {
        base: NonNull<u8>,
        len: usize,
    }

    impl Region {
        pub(super) fn map(len: usize) -> Result<Self, CodeArenaError> {
            // SAFETY: reserves and commits fresh pages at an address the OS picks.
            let ptr = unsafe {
                VirtualAlloc(
                    std::ptr::null(),
                    len,
                    MEM_RESERVE | MEM_COMMIT,
                    PAGE_READWRITE,
                )
            };
            let base = NonNull::new(ptr.cast::<u8>()).ok_or_else(|| last_error("VirtualAlloc"))?;
            Ok(Self { base, len })
        }

        fn protect(
            &self,
            offset: usize,
            len: usize,
            prot: PAGE_PROTECTION_FLAGS,
        ) -> Result<(), CodeArenaError> {
            let ptr = self.base.as_ptr().wrapping_add(offset);
            let mut old: PAGE_PROTECTION_FLAGS = 0;
            // SAFETY: whole slots of this allocation; only their protection changes.
            if unsafe { VirtualProtect(ptr.cast(), len, prot, &mut old) } == 0 {
                return Err(last_error("VirtualProtect"));
            }
            Ok(())
        }

        /// Proves the OS lets a slot execute (arbitrary-code guard answers at `VirtualProtect`).
        pub(super) fn probe_exec(&self, slot_bytes: usize) -> Result<(), CodeArenaError> {
            self.protect(0, slot_bytes, PAGE_EXECUTE_READ)?;
            self.protect(0, slot_bytes, PAGE_READWRITE)
        }

        pub(super) fn write_slot(
            &self,
            offset: usize,
            slot_bytes: usize,
            len: usize,
            write: impl FnOnce(&mut [u8]) -> Result<(), CodeArenaError>,
        ) -> Result<(), CodeArenaError> {
            let end = offset
                .checked_add(slot_bytes)
                .ok_or(CodeArenaError::Stale)?;
            if end > self.len || len > slot_bytes {
                return Err(CodeArenaError::Stale);
            }
            self.protect(offset, slot_bytes, PAGE_READWRITE)?;
            let ptr = self.base.as_ptr().wrapping_add(offset);
            // SAFETY: the caller holds the slot exclusively, the range is inside the allocation
            // (checked above), and it was just made writable.
            let bytes = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
            write(bytes)?;
            self.protect(offset, slot_bytes, PAGE_EXECUTE_READ)?;
            // SAFETY: flushes this process's instruction cache over bytes of this allocation.
            if unsafe { FlushInstructionCache(GetCurrentProcess(), ptr.cast(), len) } == 0 {
                return Err(last_error("FlushInstructionCache"));
            }
            Ok(())
        }

        pub(super) fn call(
            &self,
            offset: usize,
            frame: &mut KernelFrame,
        ) -> Result<(), CodeArenaError> {
            if offset >= self.len {
                return Err(CodeArenaError::Stale);
            }
            let entry = self.base.as_ptr().wrapping_add(offset);
            // Arm ARM B2.2.5, as for the Unix `call`: `FlushInstructionCache` synchronizes only
            // the writer.
            #[cfg(target_arch = "aarch64")]
            // SAFETY: barrier only.
            unsafe {
                std::arch::asm!("isb", options(nostack));
            }
            #[cfg(target_arch = "x86_64")]
            // SAFETY: see the Unix `call`; the slot holds verified, executable, pinned `x64.s`
            // code assembled for the SysV AMD64 ABI (`frame` in `rdi`, not Windows x64 `rcx`).
            let kernel = unsafe {
                std::mem::transmute::<*mut u8, unsafe extern "sysv64" fn(*mut KernelFrame)>(entry)
            };
            #[cfg(not(target_arch = "x86_64"))]
            // SAFETY: see the Unix `call`; the slot holds verified, executable, pinned code.
            let kernel = unsafe {
                std::mem::transmute::<*mut u8, unsafe extern "C" fn(*mut KernelFrame)>(entry)
            };
            // SAFETY: as above.
            unsafe { kernel(frame) };
            Ok(())
        }
    }

    impl Drop for Region {
        fn drop(&mut self) {
            // SAFETY: releases exactly the allocation `map` made; no guard outlives the arena.
            unsafe { VirtualFree(self.base.as_ptr().cast(), 0, MEM_RELEASE) };
        }
    }
}

#[cfg(not(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(windows, any(target_arch = "aarch64", target_arch = "x86_64")),
)))]
mod platform {
    use super::CodeArenaError;
    use crate::vdbe::copy_patch::KernelFrame;

    pub(super) fn page_size() -> Result<usize, CodeArenaError> {
        Err(CodeArenaError::Unsupported)
    }

    pub(super) struct Region;

    impl Region {
        pub(super) fn map(_len: usize) -> Result<Self, CodeArenaError> {
            Err(CodeArenaError::Unsupported)
        }
        pub(super) fn probe_exec(&self, _slot_bytes: usize) -> Result<(), CodeArenaError> {
            Err(CodeArenaError::Unsupported)
        }
        pub(super) fn write_slot(
            &self,
            _offset: usize,
            _slot_bytes: usize,
            _len: usize,
            _write: impl FnOnce(&mut [u8]) -> Result<(), CodeArenaError>,
        ) -> Result<(), CodeArenaError> {
            Err(CodeArenaError::Unsupported)
        }
        pub(super) fn call(
            &self,
            _offset: usize,
            _frame: &mut KernelFrame,
        ) -> Result<(), CodeArenaError> {
            Err(CodeArenaError::Unsupported)
        }
    }
}
