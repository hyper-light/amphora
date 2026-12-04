//! What Python (`crates/amphora-py`) and Node.js (`crates/amphora-node`) share at the FFI
//! boundary (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1): typed errors that never unwind
//! ([`error`]), bounded generational handle tables ([`handles`]), a reusable row batch crossed
//! once per batch rather than once per cell ([`row_batch`]), zero-copy Apache Arrow C Data
//! Interface export ([`arrow_c`]), and batched completion wakeups for async runtimes ([`wake`]).
//!
//! The core is sans-IO: callers pass the clock and the wake callback in.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

pub mod arrow_c;
pub mod error;
pub mod handles;
pub mod row_batch;
pub mod wake;

pub use error::{FfiError, FfiErrorKind};
