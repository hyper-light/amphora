//! The live credential slot (DISTRIBUTED.md, item 14.7: zero-drop rotation). A rotation publishes
//! a whole new snapshot; connections keep the snapshot they verified with, and new handshakes see
//! the new one.
//!
//! Readers hold a [`RotatorReader`] that caches the snapshot it last saw. Its steady-state read is
//! one `Acquire` load of the reload count compared with the cached generation: no lock, no
//! read-modify-write, no allocation. Only the first read after a rotation takes the slot's shared
//! read lock, once, to clone the new `Arc`. `reloads_total` is both the generation and the count
//! `amphora_daemon_tls_reloads_total` exports.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

/// Why a rotation or a refresh failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RotateError {
    #[error("a thread panicked while holding the credential slot")]
    Poisoned,
    #[error("the reload count reached u64::MAX")]
    Exhausted,
}

/// The current snapshot and the number of rotations that replaced it.
#[derive(Debug)]
pub struct Rotator<T> {
    slot: RwLock<Arc<T>>,
    reloads_total: AtomicU64,
}

impl<T> Rotator<T> {
    #[must_use]
    pub fn new(initial: T) -> Self {
        Self {
            slot: RwLock::new(Arc::new(initial)),
            reloads_total: AtomicU64::new(0),
        }
    }

    /// Publishes `next` and returns its generation (the new `reloads_total`). The count moves
    /// only while the slot is held exclusively, so a reader that reads it under the shared lock
    /// gets exactly the generation of the snapshot it clones. The snapshot is allocated before
    /// and the replaced one released after the exclusive hold.
    ///
    /// # Errors
    /// [`RotateError::Poisoned`] or [`RotateError::Exhausted`]; the old snapshot stays current.
    pub fn rotate(&self, next: T) -> Result<u64, RotateError> {
        let next = Arc::new(next);
        let (generation, replaced) = {
            let mut slot = self.slot.write().map_err(|_| RotateError::Poisoned)?;
            let generation = self
                .reloads_total
                .load(Ordering::Relaxed)
                .checked_add(1)
                .ok_or(RotateError::Exhausted)?;
            let replaced = std::mem::replace(&mut *slot, next);
            self.reloads_total.store(generation, Ordering::Release);
            (generation, replaced)
        };
        drop(replaced);
        Ok(generation)
    }

    /// Rotations so far (`amphora_daemon_tls_reloads_total`).
    #[must_use]
    pub fn reloads_total(&self) -> u64 {
        self.reloads_total.load(Ordering::Acquire)
    }

    /// A reader starting at the current snapshot.
    ///
    /// # Errors
    /// [`RotateError::Poisoned`].
    pub fn reader(rotator: &Arc<Self>) -> Result<RotatorReader<T>, RotateError> {
        let (generation, cached) = rotator.snapshot()?;
        Ok(RotatorReader {
            rotator: Arc::clone(rotator),
            generation,
            cached,
        })
    }

    fn snapshot(&self) -> Result<(u64, Arc<T>), RotateError> {
        let slot = self.slot.read().map_err(|_| RotateError::Poisoned)?;
        Ok((
            self.reloads_total.load(Ordering::Acquire),
            Arc::clone(&slot),
        ))
    }
}

/// One thread's view of a [`Rotator`].
#[derive(Debug)]
pub struct RotatorReader<T> {
    rotator: Arc<Rotator<T>>,
    generation: u64,
    cached: Arc<T>,
}

impl<T> RotatorReader<T> {
    /// The current snapshot, refreshed only when a rotation happened since the last call.
    ///
    /// # Errors
    /// [`RotateError::Poisoned`] on the refresh after a rotation.
    pub fn current(&mut self) -> Result<&Arc<T>, RotateError> {
        if self.rotator.reloads_total.load(Ordering::Acquire) != self.generation {
            (self.generation, self.cached) = self.rotator.snapshot()?;
        }
        Ok(&self.cached)
    }

    /// The generation of the snapshot [`RotatorReader::current`] last returned.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }
}
