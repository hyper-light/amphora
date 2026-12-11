//! Atomic-only shared-memory mapping wrapper.
//!
//! Never creates `&[u8]` or `&mut [u8]` over mapped shared memory so concurrent mutations from
//! another process cannot cause Rust data-race UB or TOCTOU frame-header parsing bugs.
#![allow(unsafe_code)]

use std::ptr::NonNull;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};

/// Shared-memory mapping accessed exclusively through atomic loads and stores.
pub struct Mapping {
    ptr: NonNull<u8>,
    len: usize,
    #[cfg(windows)]
    section: windows_sys::Win32::Foundation::HANDLE,
}

// SAFETY: `Mapping` exclusively owns its mapped virtual-address range until `Drop` unmaps it, and
// all accesses go through atomic operations.
unsafe impl Send for Mapping {}
// SAFETY: all accesses through `&Mapping` use atomic operations with explicit memory ordering.
unsafe impl Sync for Mapping {}

impl std::fmt::Debug for Mapping {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mapping").field("len", &self.len).finish()
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            // SAFETY: `self.ptr` and `self.len` came from a successful `mmap` of `self.len` bytes
            // and are unmapped exactly once here.
            let _ = unsafe { libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len) };
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::CloseHandle;
            use windows_sys::Win32::System::Memory::{MEMORY_MAPPED_VIEW_ADDRESS, UnmapViewOfFile};
            // SAFETY: `self.ptr` is a live mapped view from `MapViewOfFile`, unmapped once here.
            unsafe {
                UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                    Value: self.ptr.as_ptr().cast::<core::ffi::c_void>(),
                });
            }
            if !self.section.is_null() {
                // SAFETY: `self.section` is a live section handle owned by `Mapping`.
                unsafe { CloseHandle(self.section) };
            }
        }
    }
}

impl Mapping {
    /// Constructs a `Mapping` from a freshly `mmap`'d Unix region.
    ///
    /// # Safety
    /// `ptr` must be a valid page-aligned `MAP_SHARED` mapping of at least `len` bytes whose
    /// backing object cannot be shrunk below `len`, and ownership of unmapping transfers here.
    #[cfg(unix)]
    pub(crate) unsafe fn from_unix_mmap(ptr: NonNull<u8>, len: usize) -> Self {
        Self { ptr, len }
    }

    /// Constructs a `Mapping` from a freshly mapped Windows view and section handle.
    ///
    /// # Safety
    /// `ptr` must be a valid `MapViewOfFile` view of at least `len` bytes backed by `section`,
    /// and ownership of unmapping and closing `section` transfers here.
    #[cfg(windows)]
    pub(crate) unsafe fn from_windows_view(
        ptr: NonNull<u8>,
        len: usize,
        section: windows_sys::Win32::Foundation::HANDLE,
    ) -> Self {
        Self { ptr, len, section }
    }

    /// Returns an aligned `AtomicU64` reference inside the mapping, or `None` if unaligned or OOB.
    #[inline]
    pub fn atomic_u64(&self, offset: usize) -> Option<&AtomicU64> {
        if offset & 7 != 0 {
            return None;
        }
        let end = offset.checked_add(std::mem::size_of::<AtomicU64>())?;
        if end > self.len {
            return None;
        }
        // SAFETY: `offset` is 8-byte aligned (and base is page-aligned), `[offset..end)` lies
        // inside our live immutable-size mapping, and `AtomicU64` has size/align 8.
        Some(unsafe { &*self.ptr.as_ptr().add(offset).cast::<AtomicU64>() })
    }

    /// Returns an aligned `AtomicU32` reference inside the mapping, or `None` if unaligned or OOB.
    #[inline]
    pub fn atomic_u32(&self, offset: usize) -> Option<&AtomicU32> {
        if offset & 3 != 0 {
            return None;
        }
        let end = offset.checked_add(std::mem::size_of::<AtomicU32>())?;
        if end > self.len {
            return None;
        }
        // SAFETY: `offset` is 4-byte aligned (and base is page-aligned), `[offset..end)` lies
        // inside our live immutable-size mapping, and `AtomicU32` has size/align 4.
        Some(unsafe { &*self.ptr.as_ptr().add(offset).cast::<AtomicU32>() })
    }

    fn unaligned_head(offset: usize, len: usize) -> usize {
        (offset.wrapping_neg() & 7).min(len)
    }

    fn holds(&self, offset: usize, len: usize) -> bool {
        offset.checked_add(len).is_some_and(|end| end <= self.len)
    }

    /// Atomically copies `dst.len()` bytes out of shared memory starting at `offset` into `dst`.
    pub fn copy_from_shm(&self, offset: usize, dst: &mut [u8]) -> bool {
        if !self.holds(offset, dst.len()) {
            return false;
        }
        let (head, rest) = dst.split_at_mut(Self::unaligned_head(offset, dst.len()));
        let mut at = offset;
        for byte in head {
            *byte = self.load_byte(at);
            at = at.wrapping_add(1);
        }
        let (words, tail) = rest.as_chunks_mut::<8>();
        for chunk in words {
            // SAFETY: `at` is 8-byte aligned on a page-aligned base and `at + 8 <= self.len`.
            let word =
                unsafe { &*self.ptr.as_ptr().add(at).cast::<AtomicU64>() }.load(Ordering::Relaxed);
            *chunk = word.to_ne_bytes();
            at = at.wrapping_add(8);
        }
        for byte in tail {
            *byte = self.load_byte(at);
            at = at.wrapping_add(1);
        }
        true
    }

    /// Atomically copies `src` into shared memory starting at `offset`.
    pub fn copy_to_shm(&self, offset: usize, src: &[u8]) -> bool {
        if !self.holds(offset, src.len()) {
            return false;
        }
        let (head, rest) = src.split_at(Self::unaligned_head(offset, src.len()));
        let mut at = offset;
        for byte in head {
            self.store_byte(at, *byte);
            at = at.wrapping_add(1);
        }
        let (words, tail) = rest.as_chunks::<8>();
        for chunk in words {
            // SAFETY: `at` is 8-byte aligned on a page-aligned base and `at + 8 <= self.len`.
            unsafe { &*self.ptr.as_ptr().add(at).cast::<AtomicU64>() }
                .store(u64::from_ne_bytes(*chunk), Ordering::Relaxed);
            at = at.wrapping_add(8);
        }
        for byte in tail {
            self.store_byte(at, *byte);
            at = at.wrapping_add(1);
        }
        true
    }

    fn load_byte(&self, at: usize) -> u8 {
        if at >= self.len {
            return 0;
        }
        // SAFETY: `at < self.len` and `AtomicU8` has size/align 1.
        unsafe { &*self.ptr.as_ptr().add(at).cast::<AtomicU8>() }.load(Ordering::Relaxed)
    }

    fn store_byte(&self, at: usize, byte: u8) {
        if at < self.len {
            // SAFETY: `at < self.len` and `AtomicU8` has size/align 1.
            unsafe { &*self.ptr.as_ptr().add(at).cast::<AtomicU8>() }
                .store(byte, Ordering::Relaxed);
        }
    }
}
