//! `amphora-cc-gate`: Amphora's fixed-work allocation, tail-dispersion and post-state gate
//! (`docs/CONCURRENCY_DESIGN.md`, Phase 0, Item 0.1; `bench/src/cc_gate.rs`). Prints one JSON
//! report line for a run whose post-state oracle passed and nothing else; with `--baseline`, a
//! second line with the regression guard's verdict.
//!
//! Exit status: 0 for a verified report (and a passing verdict), 1 for a failing verdict, 2 for
//! a refused run (the oracle's failure among them) or command line.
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

#[path = "../cc_gate.rs"]
mod cc_gate;

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::process::ExitCode;

use cc_gate::{Args, Bank, GateError, GateFigures, RegressionGuard, USAGE};

/// The system allocator, each call it completes recorded in the calling thread's tally
/// (`cc_gate::count_*`: no lock, no allocation).
struct Counting;

// SAFETY: every method forwards its arguments unchanged to `System`, which upholds
// `GlobalAlloc`'s contract; the counting beside it touches only a thread-local `Cell`.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's `layout` is forwarded under the caller's guarantees.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            cc_gate::count_alloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: as `alloc`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            cc_gate::count_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from this allocator (so from `System`) with `layout`.
        unsafe { System.dealloc(ptr, layout) };
        cc_gate::count_dealloc();
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: `ptr` came from this allocator (so from `System`) with `layout`.
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            cc_gate::count_realloc(new_size);
        }
        moved
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// A run that ended without a verified report.
enum Failure {
    Usage(cc_gate::ArgError),
    Run { dir: PathBuf, err: GateError },
    Setup(GateError),
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    match gate(&argv) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(Failure::Usage(err)) => {
            eprintln!("amphora-cc-gate: {err}\n{USAGE}");
            ExitCode::from(2)
        }
        Err(Failure::Run { dir, err }) => {
            eprintln!(
                "amphora-cc-gate: {err} (database kept in {})",
                dir.display()
            );
            ExitCode::from(2)
        }
        Err(Failure::Setup(err)) => {
            eprintln!("amphora-cc-gate: {err}");
            ExitCode::from(2)
        }
    }
}

/// Runs the gate; `Ok(passed)` once a verified report is printed.
fn gate(argv: &[String]) -> Result<bool, Failure> {
    let args = Args::parse(argv).map_err(Failure::Usage)?;
    let baseline = args
        .baseline
        .as_deref()
        .map(read_baseline)
        .transpose()
        .map_err(Failure::Setup)?;
    let parent = match args.dir {
        Some(dir) => dir,
        None => std::env::current_dir().map_err(|source| {
            Failure::Setup(GateError::Io {
                during: "find the working directory",
                source,
            })
        })?,
    };
    let dir = parent.join(format!("cc-gate-{}", std::process::id()));
    std::fs::create_dir(&dir).map_err(|source| {
        Failure::Setup(GateError::Io {
            during: "make the run directory",
            source,
        })
    })?;
    let report = cc_gate::run(&args.config, &dir, Bank::transfer).map_err(|err| Failure::Run {
        dir: dir.clone(),
        err,
    })?;
    std::fs::remove_dir_all(&dir).map_err(|source| {
        Failure::Setup(GateError::Io {
            during: "remove the run directory",
            source,
        })
    })?;
    let line = report.to_json().map_err(Failure::Setup)?;
    println!("{line}");
    match baseline {
        None => Ok(true),
        Some(base) => {
            let verdict =
                RegressionGuard::ITEM_0_1.check(&base, &report.figures().map_err(Failure::Setup)?);
            println!("{}", verdict.to_json());
            Ok(verdict.passed())
        }
    }
}

/// The gated figures of the last report line in `path`.
fn read_baseline(path: &std::path::Path) -> Result<GateFigures, GateError> {
    let text = std::fs::read_to_string(path).map_err(|source| GateError::Io {
        during: "read the baseline report",
        source,
    })?;
    let line = text
        .lines()
        .rev()
        .find(|l| l.contains("\"harness\""))
        .ok_or(GateError::Baseline("harness"))?;
    let value: serde_json::Value =
        serde_json::from_str(line).map_err(|_| GateError::Baseline("harness"))?;
    GateFigures::from_json(&value)
}
