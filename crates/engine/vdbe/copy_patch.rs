//! Tier-1 copy-and-patch execution of scan kernels (P2-9.1, design item 9.1; Xu & Kjolstad,
//! "Copy-and-Patch Compilation", OOPSLA 2021).
//!
//! A `KernelPlan` is a typed, single-assignment list of column operations over a batch, with an
//! optional fused filter-and-aggregate. Tier 0 interprets it in safe Rust and is the reference.
//! Tier 1 stitches one pre-assembled machine-code stencil per operation straight into a code
//! arena slot (`jit_mem`) and patches each stencil's holes with the operation's operands; no
//! compiler runs at run time and nothing is allocated per stitch.
//!
//! Tier 1 runs only what can't differ from Tier 0: an integer overflow, a zero divisor, a NaN or
//! infinite or zero real result, and an unordered comparison make the kernel stop and report
//! (`deopts`), and Tier 0 runs the batch again from its inputs, which no operation overwrites.
//! The dialects' differences (PostgreSQL's 22003/22012 errors against SQLite's promotion to real
//! and NULL) therefore live in Tier 0 alone.
//!
//! The stencils are assembled from `a64.s` and `x64.s` (kept beside the lane's report in the astack
//! automations store, `p2-91-stencils/`) by `gen.py`, which prints the tables below. `aarch64`
//! runs them; `x86_64`'s tables are stitched and checked byte for byte, and run nowhere until an
//! `x86_64` host proves them, so `Isa::native` names no ISA there and execution stays on Tier 0.

use crate::vdbe::jit_mem::{CodeArena, CodeArenaError, EpochSlotGuard, ExecPolicy, SlotTicket};
use std::cmp::Ordering;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Instant;

/// One pre-assembled operation: its machine code and where its operands go.
#[derive(Debug, Clone, Copy)]
pub struct StencilMeta {
    pub bytes: &'static [u8],
    pub holes: &'static [PatchHole],
}

/// A place in a stencil an operand is patched into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PatchHole {
    /// Byte offset in the stencil: of the instruction for `A64*`, of the field for `X64*`.
    pub offset: u16,
    pub kind: HoleKind,
    /// Which operand fills it: 0 the result slot, 1 and 2 the inputs, 3 the immediate or condition.
    pub operand_slot: u8,
}

/// How an operand is encoded into a hole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoleKind {
    /// `movz` bits 5..21: a 16-bit column slot.
    A64Imm16,
    /// `movz`, `movk`, `movk`, `movk`: four 16-bit chunks of a 64-bit immediate, low first.
    A64Imm64,
    /// `cset` (`csinc`) bits 12..16: the inverted condition.
    A64Cond,
    /// A little-endian 32-bit immediate.
    X64Imm32,
    /// A little-endian 64-bit immediate (`movabs`).
    X64Imm64,
    /// The `setcc` opcode byte.
    X64Cond,
}

/// An instruction set the stencils are assembled for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isa {
    Aarch64,
    X86_64,
}

impl Isa {
    /// The ISA this process runs stitched code on: only one whose stencils ran on it here.
    pub fn native() -> Option<Isa> {
        if cfg!(target_arch = "aarch64") {
            Some(Isa::Aarch64)
        } else {
            None
        }
    }

    fn stencils(self) -> &'static StencilSet {
        match self {
            Isa::Aarch64 => &A64,
            Isa::X86_64 => &X64,
        }
    }
}

struct StencilSet {
    imm: StencilMeta,
    iadd: StencilMeta,
    isub: StencilMeta,
    imul: StencilMeta,
    idiv: StencilMeta,
    fadd: StencilMeta,
    fsub: StencilMeta,
    fmul: StencilMeta,
    fdiv: StencilMeta,
    icmp: StencilMeta,
    fcmp: StencilMeta,
    ineg: StencilMeta,
    and: StencilMeta,
    agg: StencilMeta,
    ret: StencilMeta,
}

const A64: StencilSet = StencilSet {
    imm: A64_IMM,
    iadd: A64_IADD,
    isub: A64_ISUB,
    imul: A64_IMUL,
    idiv: A64_IDIV,
    fadd: A64_FADD,
    fsub: A64_FSUB,
    fmul: A64_FMUL,
    fdiv: A64_FDIV,
    icmp: A64_ICMP,
    fcmp: A64_FCMP,
    ineg: A64_INEG,
    and: A64_AND,
    agg: A64_AGG,
    ret: A64_RET,
};

const X64: StencilSet = StencilSet {
    imm: X64_IMM,
    iadd: X64_IADD,
    isub: X64_ISUB,
    imul: X64_IMUL,
    idiv: X64_IDIV,
    fadd: X64_FADD,
    fsub: X64_FSUB,
    fmul: X64_FMUL,
    fdiv: X64_FDIV,
    icmp: X64_ICMP,
    fcmp: X64_FCMP,
    ineg: X64_INEG,
    and: X64_AND,
    agg: X64_AGG,
    ret: X64_RET,
};

const A64_IMM: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x0e, 0x00,
        0x80, 0xd2, 0x0e, 0x00, 0xa0, 0xf2, 0x0e, 0x00, 0xc0, 0xf2, 0x0e, 0x00, 0xe0, 0xf2, 0x04,
        0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0xa2, 0x00, 0x00, 0x54, 0xce, 0x78, 0x24, 0xf8,
        0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xfb, 0xff, 0xff, 0x17,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm64,
            operand_slot: 3,
        },
    ],
};
const A64_IADD: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0xc2, 0x02, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8e, 0x01, 0x0d, 0xab, 0x46, 0x01, 0x00, 0x54, 0xce,
        0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17,
        0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00,
        0x91, 0xee, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08,
        0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_ISUB: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0xc2, 0x02, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8e, 0x01, 0x0d, 0xeb, 0x46, 0x01, 0x00, 0x54, 0xce,
        0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17,
        0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00,
        0x91, 0xee, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08,
        0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_IMUL: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x02, 0x03, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x6f, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8e, 0x7d, 0x0d, 0x9b, 0x91, 0x7d, 0x4d, 0x9b, 0x3f,
        0xfe, 0x8e, 0xeb, 0x41, 0x01, 0x00, 0x54, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38,
        0x84, 0x04, 0x00, 0x91, 0xf1, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80,
        0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff, 0xff, 0x17, 0x31, 0x00,
        0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_IDIV: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x62, 0x03, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x0d, 0x02, 0x00, 0xb4, 0xbf, 0x05, 0x00, 0xb1, 0x81,
        0x00, 0x00, 0x54, 0x11, 0x00, 0xf0, 0xd2, 0x9f, 0x01, 0x11, 0xeb, 0x60, 0x01, 0x00, 0x54,
        0x8e, 0x0d, 0xcd, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00,
        0x91, 0xee, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68,
        0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
        0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_FADD: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x02, 0x67, 0x9e, 0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03,
        0xeb, 0x02, 0x03, 0x00, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01,
        0x10, 0x2a, 0x6f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x02,
        0x28, 0x61, 0x1e, 0x43, 0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e, 0x42, 0x01, 0x00, 0x54,
        0xc2, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf1, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xec, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04,
        0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_FSUB: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x02, 0x67, 0x9e, 0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03,
        0xeb, 0x02, 0x03, 0x00, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01,
        0x10, 0x2a, 0x6f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x02,
        0x38, 0x61, 0x1e, 0x43, 0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e, 0x42, 0x01, 0x00, 0x54,
        0xc2, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf1, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xec, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04,
        0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_FMUL: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x02, 0x67, 0x9e, 0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03,
        0xeb, 0x42, 0x03, 0x00, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01,
        0x10, 0x2a, 0xaf, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x02,
        0x08, 0x61, 0x1e, 0x43, 0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e, 0x82, 0x01, 0x00, 0x54,
        0x48, 0x20, 0x60, 0x1e, 0x40, 0x01, 0x00, 0x54, 0xc2, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xef, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xea, 0xff, 0xff, 0x17, 0x31,
        0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_FDIV: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x02, 0x67, 0x9e, 0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03,
        0xeb, 0x82, 0x03, 0x00, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01,
        0x10, 0x2a, 0xef, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x28,
        0x20, 0x60, 0x1e, 0x00, 0x02, 0x00, 0x54, 0x02, 0x18, 0x61, 0x1e, 0x43, 0xc0, 0x60, 0x1e,
        0x60, 0x20, 0x67, 0x1e, 0x82, 0x01, 0x00, 0x54, 0x48, 0x20, 0x60, 0x1e, 0x40, 0x01, 0x00,
        0x54, 0xc2, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xed, 0xff,
        0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84,
        0x04, 0x00, 0x91, 0xe8, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
        0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_ICMP: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x42, 0x02, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x9f, 0x01, 0x0d, 0xeb, 0xee, 0x17, 0x9f, 0x9a, 0xce,
        0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17,
        0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00,
        0x91, 0xee, 0xff, 0xff, 0x17,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
        PatchHole {
            offset: 100,
            kind: HoleKind::A64Cond,
            operand_slot: 3,
        },
    ],
};
const A64_FCMP: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x02, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x01, 0x00, 0x35, 0x00, 0x79,
        0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e, 0x66, 0x01, 0x00, 0x54, 0xee,
        0x17, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xf2, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04,
        0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
        PatchHole {
            offset: 104,
            kind: HoleKind::A64Cond,
            operand_slot: 3,
        },
    ],
};
const A64_INEG: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x04,
        0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x62, 0x02, 0x00, 0x54, 0x2f, 0x69, 0x64, 0x38,
        0x0f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0xee, 0x03, 0x0c, 0xeb, 0x46, 0x01, 0x00,
        0x54, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf6, 0xff,
        0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84,
        0x04, 0x00, 0x91, 0xf1, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
        0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
    ],
};
const A64_AND: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x82, 0x02, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x9f, 0x01,
        0x00, 0xf1, 0xf1, 0x17, 0x9f, 0x1a, 0x31, 0x02, 0x2f, 0x0a, 0xbf, 0x01, 0x00, 0xf1, 0xee,
        0x17, 0x9f, 0x1a, 0xce, 0x01, 0x30, 0x0a, 0x31, 0x02, 0x0e, 0x2a, 0xee, 0x01, 0x10, 0x2a,
        0xce, 0x01, 0x31, 0x0a, 0x2f, 0x02, 0x0e, 0x2a, 0xef, 0x01, 0x00, 0x52, 0xcf, 0x78, 0x24,
        0xf8, 0xee, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff, 0xff, 0x17,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 0,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 44,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_AGG: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b, 0x06,
        0x0c, 0x40, 0xf9, 0x07, 0x10, 0x40, 0xf9, 0x01, 0x14, 0x40, 0xf9, 0x02, 0x18, 0x40, 0xf9,
        0x05, 0x1c, 0x40, 0xf9, 0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x42, 0x02, 0x00,
        0x54, 0x2c, 0x69, 0x64, 0x38, 0xcc, 0x01, 0x00, 0x35, 0x0d, 0x79, 0x64, 0xf8, 0x8d, 0x01,
        0x00, 0xb4, 0xe7, 0x04, 0x00, 0x91, 0x70, 0x69, 0x64, 0x38, 0x30, 0x01, 0x00, 0x35, 0x51,
        0x79, 0x64, 0xf8, 0xc6, 0x00, 0x11, 0xab, 0xc6, 0x01, 0x00, 0x54, 0x21, 0x04, 0x00, 0x91,
        0x3f, 0x02, 0x02, 0xeb, 0x22, 0xb2, 0x82, 0x9a, 0x3f, 0x02, 0x05, 0xeb, 0x25, 0xc2, 0x85,
        0x9a, 0x84, 0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x06, 0x0c, 0x00, 0xf9, 0x07, 0x10,
        0x00, 0xf9, 0x01, 0x14, 0x00, 0xf9, 0x02, 0x18, 0x00, 0xf9, 0x05, 0x1c, 0x00, 0xf9, 0x05,
        0x00, 0x00, 0x14, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9,
        0xc0, 0x03, 0x5f, 0xd6,
    ],
    holes: &[
        PatchHole {
            offset: 12,
            kind: HoleKind::A64Imm16,
            operand_slot: 1,
        },
        PatchHole {
            offset: 28,
            kind: HoleKind::A64Imm16,
            operand_slot: 2,
        },
    ],
};
const A64_RET: StencilMeta = StencilMeta {
    bytes: &[0xc0, 0x03, 0x5f, 0xd6],
    holes: &[],
};
const X64_IMM: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0x48, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x0f, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x00, 0x48, 0xff, 0xc1, 0xeb, 0xec, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 36,
            kind: HoleKind::X64Imm64,
            operand_slot: 3,
        },
    ],
};
const X64_IADD: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x4a, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x19, 0x49, 0x8b, 0x04, 0xc9, 0x49, 0x03, 0x04, 0xcb, 0x70, 0x22, 0x48, 0x89, 0x04, 0xce,
        0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xd8, 0x48, 0xc7, 0x04, 0xce,
        0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xc5,
        0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41,
        0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_ISUB: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x4a, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x19, 0x49, 0x8b, 0x04, 0xc9, 0x49, 0x2b, 0x04, 0xcb, 0x70, 0x22, 0x48, 0x89, 0x04, 0xce,
        0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xd8, 0x48, 0xc7, 0x04, 0xce,
        0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xc5,
        0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41,
        0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_IMUL: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x4b, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x1a, 0x49, 0x8b, 0x04, 0xc9, 0x49, 0x0f, 0xaf, 0x04, 0xcb, 0x70, 0x22, 0x48, 0x89, 0x04,
        0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xd7, 0x48, 0xc7, 0x04,
        0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb,
        0xc4, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e,
        0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_IDIV: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x67, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x36, 0x4d, 0x8b, 0x34, 0xcb, 0x4d, 0x85, 0xf6, 0x74, 0x40, 0x49, 0x8b, 0x04, 0xc9, 0x49,
        0x83, 0xfe, 0xff, 0x75, 0x0f, 0x48, 0xba, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80,
        0x48, 0x39, 0xd0, 0x74, 0x27, 0x48, 0x99, 0x49, 0xf7, 0xfe, 0x48, 0x89, 0x04, 0xce, 0x41,
        0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xbb, 0x48, 0xc7, 0x04, 0xce, 0x00,
        0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xa8, 0x48,
        0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d,
        0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_FADD: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x6a, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x39, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0xf2, 0x41, 0x0f, 0x10, 0x0c, 0xcb, 0xf2, 0x0f,
        0x58, 0xc1, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf0, 0x3f, 0x48, 0xba, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f, 0x48, 0x39, 0xd0, 0x73, 0x23, 0xf2, 0x0f, 0x11,
        0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xb8, 0x48, 0xc7,
        0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1,
        0xeb, 0xa5, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41,
        0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_FSUB: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x6a, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x39, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0xf2, 0x41, 0x0f, 0x10, 0x0c, 0xcb, 0xf2, 0x0f,
        0x5c, 0xc1, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf0, 0x3f, 0x48, 0xba, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f, 0x48, 0x39, 0xd0, 0x73, 0x23, 0xf2, 0x0f, 0x11,
        0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xb8, 0x48, 0xc7,
        0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1,
        0xeb, 0xa5, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41,
        0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_FMUL: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x6f, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x3e, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0xf2, 0x41, 0x0f, 0x10, 0x0c, 0xcb, 0xf2, 0x0f,
        0x59, 0xc1, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf0, 0x3f, 0x48, 0xba, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f, 0x48, 0x39, 0xd0, 0x73, 0x28, 0x48, 0x85, 0xc0,
        0x74, 0x23, 0xf2, 0x0f, 0x11, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff,
        0xc1, 0xeb, 0xb3, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d,
        0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xa0, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00,
        0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41,
        0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_FDIV: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x7e, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x4d, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0xf2, 0x41, 0x0f, 0x10, 0x0c, 0xcb, 0x66, 0x48,
        0x0f, 0x7e, 0xc8, 0x48, 0x0f, 0xba, 0xf0, 0x3f, 0x48, 0x85, 0xc0, 0x74, 0x45, 0xf2, 0x0f,
        0x5e, 0xc1, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf0, 0x3f, 0x48, 0xba, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f, 0x48, 0x39, 0xd0, 0x73, 0x28, 0x48, 0x85, 0xc0,
        0x74, 0x23, 0xf2, 0x0f, 0x11, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff,
        0xc1, 0xeb, 0xa4, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d,
        0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0x91, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00,
        0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41,
        0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_ICMP: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x3a, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x1d, 0x49, 0x8b, 0x04, 0xc9, 0x49, 0x3b, 0x04, 0xcb, 0x0f, 0x94, 0xc0, 0x0f, 0xb6, 0xc0,
        0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xd4,
        0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48,
        0xff, 0xc1, 0xeb, 0xc1, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
        PatchHole {
            offset: 100,
            kind: HoleKind::X64Cond,
            operand_slot: 3,
        },
    ],
};
const X64_FCMP: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x54, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x23, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0x66, 0x41, 0x0f, 0x2e, 0x04, 0xcb, 0x7a, 0x28,
        0x0f, 0x94, 0xc0, 0x0f, 0xb6, 0xc0, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x00, 0x48, 0xff, 0xc1, 0xeb, 0xce, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41,
        0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xbb, 0x48, 0xc7, 0x47, 0x08, 0x01,
        0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3,
        0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
        PatchHole {
            offset: 106,
            kind: HoleKind::X64Cond,
            operand_slot: 3,
        },
    ],
};
const X64_INEG: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0x31, 0xc9, 0x4c, 0x39, 0xc1, 0x73,
        0x46, 0x41, 0x80, 0x3c, 0x0a, 0x00, 0x75, 0x18, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0xf7, 0xd8,
        0x70, 0x22, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1,
        0xeb, 0xdc, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x01, 0x48, 0xff, 0xc1, 0xeb, 0xc9, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48,
        0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d,
        0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
    ],
};
const X64_AND: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x55, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0f, 0xb6, 0x14, 0x0b,
        0x45, 0x31, 0xf6, 0x49, 0x83, 0x3c, 0xc9, 0x00, 0x41, 0x0f, 0x94, 0xc6, 0x45, 0x31, 0xe4,
        0x49, 0x83, 0x3c, 0xcb, 0x00, 0x41, 0x0f, 0x94, 0xc4, 0x83, 0xf0, 0x01, 0x41, 0x21, 0xc6,
        0x83, 0xf0, 0x01, 0x83, 0xf2, 0x01, 0x41, 0x21, 0xd4, 0x83, 0xf2, 0x01, 0x45, 0x09, 0xe6,
        0x09, 0xd0, 0x44, 0x89, 0xf2, 0x83, 0xf2, 0x01, 0x21, 0xd0, 0x41, 0x09, 0xc6, 0x41, 0x83,
        0xf6, 0x01, 0x4c, 0x89, 0x34, 0xce, 0x41, 0x88, 0x44, 0x0d, 0x00, 0x48, 0xff, 0xc1, 0xeb,
        0xa6, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 0,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_AGG: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x0c, 0xc4, 0x4c, 0x8b, 0x57,
        0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x48, 0x8b, 0x77, 0x18, 0x4c, 0x8b,
        0x6f, 0x20, 0x4c, 0x8b, 0x67, 0x28, 0x4c, 0x8b, 0x77, 0x30, 0x48, 0x8b, 0x57, 0x38, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x36, 0x41, 0x80, 0x3c, 0x0a, 0x00, 0x75, 0x2a, 0x49, 0x83,
        0x3c, 0xc9, 0x00, 0x74, 0x23, 0x49, 0xff, 0xc5, 0x80, 0x3c, 0x0b, 0x00, 0x75, 0x1a, 0x49,
        0x8b, 0x04, 0xcb, 0x48, 0x01, 0xc6, 0x70, 0x2c, 0x49, 0xff, 0xc4, 0x4c, 0x39, 0xf0, 0x4c,
        0x0f, 0x4c, 0xf0, 0x48, 0x39, 0xd0, 0x48, 0x0f, 0x4f, 0xd0, 0x48, 0xff, 0xc1, 0xeb, 0xc5,
        0x48, 0x89, 0x77, 0x18, 0x4c, 0x89, 0x6f, 0x20, 0x4c, 0x89, 0x67, 0x28, 0x4c, 0x89, 0x77,
        0x30, 0x48, 0x89, 0x57, 0x38, 0xeb, 0x14, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00,
        0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41,
        0x5d, 0x41, 0x5c, 0x5b,
    ],
    holes: &[
        PatchHole {
            offset: 15,
            kind: HoleKind::X64Imm32,
            operand_slot: 1,
        },
        PatchHole {
            offset: 35,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_RET: StencilMeta = StencilMeta {
    bytes: &[0xc3],
    holes: &[],
};

/// SQL dialect whose semantics Tier 0 gives overflow, division by zero and NaN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgres,
}

/// A column slot's static type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int,
    Real,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// One column operation; operation `i` writes slot `inputs + i`, so no operation overwrites an
/// input or another operation's result.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Op {
    Imm(i64),
    IntArith(ArithOp, u16, u16),
    RealArith(ArithOp, u16, u16),
    IntCmp(CmpOp, u16, u16),
    RealCmp(CmpOp, u16, u16),
    Neg(u16),
    /// SQL three-valued AND of two integer truth values.
    And(u16, u16),
}

/// `SUM`, `COUNT(*)`, `COUNT`, `MIN` and `MAX` of integer slot `val` over rows where `pred` is true.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AggWhere {
    pub pred: u16,
    pub val: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanError {
    /// An operand names a slot not yet written.
    SlotOutOfRange {
        slot: u16,
    },
    /// An operand's type is not the operation's.
    TypeMismatch {
        slot: u16,
    },
    /// More slots than a `u16` names.
    TooManySlots,
    /// A batch was asked to set a slot that is not an input of that type.
    NotAnInput {
        slot: u16,
    },
    RowOutOfRange {
        row: usize,
    },
    /// The batch's size overflows `usize`.
    SizeOverflow,
    /// The batch was made for a plan with other slots.
    BatchMismatch,
    /// Every plan id has been issued.
    IdsExhausted,
}

/// The next `KernelPlan::id`; ids are never reused within a process.
static NEXT_PLAN_ID: AtomicU64 = AtomicU64::new(1);

/// A validated plan: input types, operations and the slot type each writes. Its `id` names it to
/// the kernel compiled from it, so no other plan runs that kernel. `PartialEq` compares `id`, so
/// two calls to `KernelPlan::new` with the same operations are unequal; only a plan and its
/// clones compare equal.
#[derive(Debug, Clone, PartialEq)]
pub struct KernelPlan {
    id: u64,
    inputs: usize,
    ops: Vec<Op>,
    agg: Option<AggWhere>,
    types: Vec<ColumnType>,
}

impl KernelPlan {
    pub fn new(
        inputs: &[ColumnType],
        ops: Vec<Op>,
        agg: Option<AggWhere>,
    ) -> Result<Self, PlanError> {
        inputs
            .len()
            .checked_add(ops.len())
            .filter(|&slots| slots <= usize::from(u16::MAX))
            .ok_or(PlanError::TooManySlots)?;
        let mut types = inputs.to_vec();
        let typed = |types: &[ColumnType], slot: u16, want: ColumnType| match types
            .get(usize::from(slot))
        {
            None => Err(PlanError::SlotOutOfRange { slot }),
            Some(&have) if have == want => Ok(()),
            Some(_) => Err(PlanError::TypeMismatch { slot }),
        };
        for op in &ops {
            let out = match *op {
                Op::Imm(_) => ColumnType::Int,
                Op::IntArith(_, a, b) | Op::And(a, b) => {
                    typed(&types, a, ColumnType::Int)?;
                    typed(&types, b, ColumnType::Int)?;
                    ColumnType::Int
                }
                Op::RealArith(_, a, b) => {
                    typed(&types, a, ColumnType::Real)?;
                    typed(&types, b, ColumnType::Real)?;
                    ColumnType::Real
                }
                Op::IntCmp(_, a, b) => {
                    typed(&types, a, ColumnType::Int)?;
                    typed(&types, b, ColumnType::Int)?;
                    ColumnType::Int
                }
                Op::RealCmp(_, a, b) => {
                    typed(&types, a, ColumnType::Real)?;
                    typed(&types, b, ColumnType::Real)?;
                    ColumnType::Int
                }
                Op::Neg(a) => {
                    typed(&types, a, ColumnType::Int)?;
                    ColumnType::Int
                }
            };
            types.push(out);
        }
        if let Some(AggWhere { pred, val }) = agg {
            typed(&types, pred, ColumnType::Int)?;
            typed(&types, val, ColumnType::Int)?;
        }
        let id = NEXT_PLAN_ID
            .try_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, |id| {
                id.checked_add(1)
            })
            .map_err(|_| PlanError::IdsExhausted)?;
        Ok(Self {
            id,
            inputs: inputs.len(),
            ops,
            agg,
            types,
        })
    }

    pub fn slots(&self) -> usize {
        self.types.len()
    }

    /// The slot the last operation writes: the kernel's output column.
    fn output(&self) -> Option<(usize, ColumnType)> {
        if self.ops.is_empty() {
            return None;
        }
        let slot = self.slots().checked_sub(1)?;
        Some(slot).zip(self.types.last().copied())
    }
}

/// One batch of rows: every slot's values and NULL flags, slot-major, the layout Tier 1 reads.
#[derive(Debug, Clone)]
pub struct Batch {
    rows: usize,
    values: Vec<u64>,
    nulls: Vec<u8>,
    types: Vec<ColumnType>,
    inputs: usize,
}

impl Batch {
    pub fn new(plan: &KernelPlan, rows: usize) -> Result<Self, PlanError> {
        let cells = plan
            .slots()
            .checked_mul(rows)
            .ok_or(PlanError::SizeOverflow)?;
        Ok(Self {
            rows,
            values: vec![0; cells],
            nulls: vec![0; cells],
            types: plan.types.clone(),
            inputs: plan.inputs,
        })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether the batch was laid out for `plan`: the same slot types, and as many inputs.
    fn fits(&self, plan: &KernelPlan) -> bool {
        self.inputs == plan.inputs && self.types == plan.types
    }

    fn input_cell(&mut self, slot: u16, want: ColumnType, row: usize) -> Result<usize, PlanError> {
        let index = usize::from(slot);
        if index >= self.inputs || self.types.get(index) != Some(&want) {
            return Err(PlanError::NotAnInput { slot });
        }
        if row >= self.rows {
            return Err(PlanError::RowOutOfRange { row });
        }
        index
            .checked_mul(self.rows)
            .and_then(|base| base.checked_add(row))
            .ok_or(PlanError::SizeOverflow)
    }

    fn put(&mut self, cell: usize, bits: Option<u64>) -> Result<(), PlanError> {
        let (value, null) = self
            .values
            .get_mut(cell)
            .zip(self.nulls.get_mut(cell))
            .ok_or(PlanError::SizeOverflow)?;
        *value = bits.unwrap_or(0);
        *null = u8::from(bits.is_none());
        Ok(())
    }

    pub fn set_int(&mut self, slot: u16, row: usize, value: Option<i64>) -> Result<(), PlanError> {
        let cell = self.input_cell(slot, ColumnType::Int, row)?;
        self.put(cell, value.map(i64::cast_unsigned))
    }

    pub fn set_real(&mut self, slot: u16, row: usize, value: Option<f64>) -> Result<(), PlanError> {
        let cell = self.input_cell(slot, ColumnType::Real, row)?;
        self.put(cell, value.map(f64::to_bits))
    }

    fn cell(&self, slot: usize, row: usize) -> Cell {
        let at = slot
            .checked_mul(self.rows)
            .and_then(|base| base.checked_add(row));
        let found = at.and_then(|at| self.values.get(at).zip(self.nulls.get(at)));
        match (found, self.types.get(slot)) {
            (Some((_, &1)), _) | (None, _) | (_, None) => Cell::Null,
            (Some((&bits, _)), Some(ColumnType::Int)) => Cell::Int(bits.cast_signed()),
            (Some((&bits, _)), Some(ColumnType::Real)) => Cell::Real(f64::from_bits(bits)),
        }
    }
}

/// A value as SQL sees it.
#[derive(Debug, Clone, Copy)]
pub enum Cell {
    Null,
    Int(i64),
    Real(f64),
}

impl PartialEq for Cell {
    /// Reals compare by bits, so `-0.0` and `0.0` (and NaN payloads) are told apart.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Cell::Null, Cell::Null) => true,
            (Cell::Int(a), Cell::Int(b)) => a == b,
            (Cell::Real(a), Cell::Real(b)) => a.to_bits() == b.to_bits(),
            _ => false,
        }
    }
}

/// A query error with the SQLSTATE PostgreSQL gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelError {
    /// SQLite `sum()`: "integer overflow".
    IntegerOverflow,
    /// PostgreSQL 22003 `numeric_value_out_of_range`.
    NumericValueOutOfRange,
    /// PostgreSQL 22012 `division_by_zero`.
    DivisionByZero,
    Plan(PlanError),
}

impl KernelError {
    pub fn sqlstate(self) -> Option<&'static str> {
        match self {
            KernelError::NumericValueOutOfRange => Some("22003"),
            KernelError::DivisionByZero => Some("22012"),
            KernelError::IntegerOverflow | KernelError::Plan(_) => None,
        }
    }
}

impl From<PlanError> for KernelError {
    fn from(e: PlanError) -> Self {
        KernelError::Plan(e)
    }
}

/// `SUM` as each dialect returns it: SQLite an integer, or a real once a real was summed;
/// PostgreSQL `sum(int8)` a `numeric`, exact here as `i128`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Sum {
    Null,
    Int(i64),
    Real(f64),
    Numeric(i128),
}

/// Running filtered aggregates, carried across a scan's batches.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AggState {
    int_sum: i128,
    /// SQLite's Kahan-Babuska-Neumaier sum and error once a real was summed (func.c `sumStep`).
    real: Option<(f64, f64)>,
    count_star: u64,
    count: u64,
    min: Cell,
    max: Cell,
}

impl Default for AggState {
    fn default() -> Self {
        Self {
            int_sum: 0,
            real: None,
            count_star: 0,
            count: 0,
            min: Cell::Null,
            max: Cell::Null,
        }
    }
}

/// The finished aggregates.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AggValues {
    pub sum: Sum,
    pub count_star: u64,
    pub count: u64,
    pub min: Cell,
    pub max: Cell,
}

impl AggState {
    pub fn finish(&self, dialect: Dialect) -> AggValues {
        let sum = match (self.count, dialect, self.real) {
            (0, _, _) => Sum::Null,
            (_, Dialect::Sqlite, Some((s, e))) => {
                let total = s + e;
                if total.is_nan() {
                    Sum::Null
                } else {
                    Sum::Real(total)
                }
            }
            (_, Dialect::Sqlite, None) => {
                i64::try_from(self.int_sum).map_or(Sum::Numeric(self.int_sum), Sum::Int)
            }
            (_, Dialect::Postgres, _) => Sum::Numeric(self.int_sum),
        };
        AggValues {
            sum,
            count_star: self.count_star,
            count: self.count,
            min: self.min,
            max: self.max,
        }
    }

    fn add(&mut self, dialect: Dialect, pred: Cell, val: Cell) -> Result<(), KernelError> {
        if !truthy(pred) {
            return Ok(());
        }
        self.count_star = self
            .count_star
            .checked_add(1)
            .ok_or(KernelError::NumericValueOutOfRange)?;
        if val == Cell::Null {
            return Ok(());
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or(KernelError::NumericValueOutOfRange)?;
        match (dialect, val, self.real) {
            (Dialect::Postgres, Cell::Int(v), _) => {
                self.int_sum = self
                    .int_sum
                    .checked_add(i128::from(v))
                    .ok_or(KernelError::NumericValueOutOfRange)?;
            }
            (Dialect::Sqlite, Cell::Int(v), None) => {
                let sum = i64::try_from(self.int_sum).map_err(|_| KernelError::IntegerOverflow)?;
                let sum = sum.checked_add(v).ok_or(KernelError::IntegerOverflow)?;
                self.int_sum = i128::from(sum);
            }
            (Dialect::Sqlite, Cell::Int(v), Some(kbn)) => {
                self.real = Some(kbn_int(kbn, v));
            }
            (Dialect::Sqlite, Cell::Real(v), real) => {
                let kbn = match real {
                    Some(kbn) => kbn,
                    None => kbn_int(
                        (0.0, 0.0),
                        i64::try_from(self.int_sum).map_err(|_| KernelError::IntegerOverflow)?,
                    ),
                };
                self.real = Some(kbn_step(kbn, v));
            }
            (Dialect::Postgres, Cell::Real(_), _) | (_, Cell::Null, _) => {}
        }
        if self.min == Cell::Null || numeric_cmp(val, self.min) == Some(Ordering::Less) {
            self.min = val;
        }
        if self.max == Cell::Null || numeric_cmp(val, self.max) == Some(Ordering::Greater) {
            self.max = val;
        }
        Ok(())
    }

    /// Whether Tier 1's integer accumulator can carry this state.
    fn integral(&self) -> bool {
        self.real.is_none()
            && matches!(self.min, Cell::Null | Cell::Int(_))
            && matches!(self.max, Cell::Null | Cell::Int(_))
    }
}

/// SQLite func.c `kahanBabuskaNeumaierStep`. Once the sum is infinite or NaN its error term is
/// left as it was, as `sumFinalize` leaves out an overflowed one: `inf - inf` would make it NaN.
fn kbn_step((sum, err): (f64, f64), r: f64) -> (f64, f64) {
    let t = sum + r;
    if !t.is_finite() {
        return (t, err);
    }
    let err = if sum.abs() > r.abs() {
        err + ((sum - t) + r)
    } else {
        err + ((r - t) + sum)
    };
    (t, err)
}

/// SQLite func.c `kahanBabuskaNeumaierStepInt64`: large integers in two exact parts.
fn kbn_int(kbn: (f64, f64), v: i64) -> (f64, f64) {
    const EXACT: i64 = 4_503_599_627_370_496;
    if v <= -EXACT || v >= EXACT {
        let small = v.checked_rem(16384).unwrap_or(0);
        let big = v.checked_sub(small).unwrap_or(v);
        kbn_step(kbn_step(kbn, big as f64), small as f64)
    } else {
        kbn_step(kbn, v as f64)
    }
}

fn truthy(cell: Cell) -> bool {
    match cell {
        Cell::Null => false,
        Cell::Int(v) => v != 0,
        Cell::Real(v) => v != 0.0,
    }
}

/// The exact value of an integral double, by its bits: zero for either zero, `None` for a
/// subnormal (a fraction), an infinity or a NaN.
fn integral_to_i128(f: f64) -> Option<i128> {
    if f == 0.0 {
        return Some(0);
    }
    let bits = f.to_bits();
    let exponent = i32::try_from(bits.checked_shr(52)? & 0x7ff)
        .ok()
        .filter(|&e| e != 0)?;
    let mantissa = i128::from((bits & 0x000f_ffff_ffff_ffff) | 0x0010_0000_0000_0000);
    let shift = exponent.checked_sub(1075)?;
    let magnitude = if shift >= 0 {
        mantissa.checked_shl(u32::try_from(shift).ok()?)?
    } else {
        mantissa.checked_shr(u32::try_from(shift.checked_neg()?).ok()?)?
    };
    Some(if f.is_sign_negative() {
        magnitude.checked_neg()?
    } else {
        magnitude
    })
}

/// SQLite's exact integer-to-real comparison; `None` for a NaN. Where `i` rounds to `f`, `f` is
/// an integer in `[-2^63, 2^63]` and both compare exactly as `i128`.
fn int_real_cmp(i: i64, f: f64) -> Option<Ordering> {
    let rounded = i as f64;
    match rounded.partial_cmp(&f)? {
        Ordering::Equal => integral_to_i128(f).map(|exact| i128::from(i).cmp(&exact)),
        unequal => Some(unequal),
    }
}

fn numeric_cmp(a: Cell, b: Cell) -> Option<Ordering> {
    match (a, b) {
        (Cell::Int(a), Cell::Int(b)) => Some(a.cmp(&b)),
        (Cell::Real(a), Cell::Real(b)) => a.partial_cmp(&b),
        (Cell::Int(a), Cell::Real(b)) => int_real_cmp(a, b),
        (Cell::Real(a), Cell::Int(b)) => int_real_cmp(b, a).map(Ordering::reverse),
        _ => None,
    }
}

/// PostgreSQL float8 ordering: NaN equals NaN and sorts above every other value.
fn pg_real_cmp(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

fn holds(op: CmpOp, order: Ordering) -> bool {
    match op {
        CmpOp::Eq => order == Ordering::Equal,
        CmpOp::Ne => order != Ordering::Equal,
        CmpOp::Lt => order == Ordering::Less,
        CmpOp::Le => order != Ordering::Greater,
        CmpOp::Gt => order == Ordering::Greater,
        CmpOp::Ge => order != Ordering::Less,
    }
}

/// SQLite reads a NaN as NULL (`sqlite3VdbeMemSetDouble`); PostgreSQL keeps it.
fn read(dialect: Dialect, cell: Cell) -> Cell {
    match (dialect, cell) {
        (Dialect::Sqlite, Cell::Real(v)) if v.is_nan() => Cell::Null,
        _ => cell,
    }
}

fn real_of(cell: Cell) -> Option<f64> {
    match cell {
        Cell::Int(v) => Some(v as f64),
        Cell::Real(v) => Some(v),
        Cell::Null => None,
    }
}

fn int_arith(dialect: Dialect, op: ArithOp, a: i64, b: i64) -> Result<Cell, KernelError> {
    let exact = match op {
        ArithOp::Add => a.checked_add(b),
        ArithOp::Sub => a.checked_sub(b),
        ArithOp::Mul => a.checked_mul(b),
        ArithOp::Div if b == 0 => {
            return match dialect {
                Dialect::Sqlite => Ok(Cell::Null),
                Dialect::Postgres => Err(KernelError::DivisionByZero),
            };
        }
        ArithOp::Div => a.checked_div(b),
    };
    match (exact, dialect) {
        (Some(v), _) => Ok(Cell::Int(v)),
        (None, Dialect::Postgres) => Err(KernelError::NumericValueOutOfRange),
        (None, Dialect::Sqlite) => sqlite_real_arith(op, a as f64, b as f64),
    }
}

/// SQLite real arithmetic: a zero divisor and a NaN result are NULL; infinities are values.
fn sqlite_real_arith(op: ArithOp, a: f64, b: f64) -> Result<Cell, KernelError> {
    let r = match op {
        ArithOp::Add => a + b,
        ArithOp::Sub => a - b,
        ArithOp::Mul => a * b,
        ArithOp::Div if b == 0.0 => return Ok(Cell::Null),
        ArithOp::Div => a / b,
    };
    Ok(if r.is_nan() {
        Cell::Null
    } else {
        Cell::Real(r)
    })
}

/// PostgreSQL float8 arithmetic (float.h `float8_pl` .. `float8_div`).
fn pg_real_arith(op: ArithOp, a: f64, b: f64) -> Result<Cell, KernelError> {
    let r = match op {
        ArithOp::Add => a + b,
        ArithOp::Sub => a - b,
        ArithOp::Mul => a * b,
        ArithOp::Div if b == 0.0 && !a.is_nan() => return Err(KernelError::DivisionByZero),
        ArithOp::Div => a / b,
    };
    let overflow = r.is_infinite() && a.is_finite() && b.is_finite();
    let underflow = r == 0.0
        && a != 0.0
        && match op {
            ArithOp::Mul => b != 0.0,
            ArithOp::Div => !b.is_infinite(),
            ArithOp::Add | ArithOp::Sub => false,
        };
    if overflow || underflow {
        return Err(KernelError::NumericValueOutOfRange);
    }
    Ok(Cell::Real(r))
}

fn arith(dialect: Dialect, op: ArithOp, a: Cell, b: Cell) -> Result<Cell, KernelError> {
    match (dialect, a, b) {
        (_, Cell::Null, _) | (_, _, Cell::Null) => Ok(Cell::Null),
        (_, Cell::Int(a), Cell::Int(b)) => int_arith(dialect, op, a, b),
        (Dialect::Postgres, a, b) => match real_of(a).zip(real_of(b)) {
            Some((a, b)) => pg_real_arith(op, a, b),
            None => Ok(Cell::Null),
        },
        (Dialect::Sqlite, a, b) => match real_of(a).zip(real_of(b)) {
            Some((a, b)) => sqlite_real_arith(op, a, b),
            None => Ok(Cell::Null),
        },
    }
}

fn compare(dialect: Dialect, op: CmpOp, a: Cell, b: Cell) -> Cell {
    let order = match (dialect, a, b) {
        (Dialect::Postgres, Cell::Real(a), Cell::Real(b)) => Some(pg_real_cmp(a, b)),
        _ => numeric_cmp(a, b),
    };
    order.map_or(Cell::Null, |order| Cell::Int(i64::from(holds(op, order))))
}

fn negate(dialect: Dialect, a: Cell) -> Result<Cell, KernelError> {
    match a {
        Cell::Null => Ok(Cell::Null),
        Cell::Real(v) => Ok(Cell::Real(-v)),
        Cell::Int(v) => match (v.checked_neg(), dialect) {
            (Some(n), _) => Ok(Cell::Int(n)),
            (None, Dialect::Postgres) => Err(KernelError::NumericValueOutOfRange),
            (None, Dialect::Sqlite) => Ok(Cell::Real(-(v as f64))),
        },
    }
}

fn and3(a: Cell, b: Cell) -> Cell {
    let is_false = |c: Cell| c != Cell::Null && !truthy(c);
    if is_false(a) || is_false(b) {
        Cell::Int(0)
    } else if a == Cell::Null || b == Cell::Null {
        Cell::Null
    } else {
        Cell::Int(1)
    }
}

/// Tier 0: interprets `plan` over `batch`, returning the output column and folding the filtered
/// aggregates into `agg`. It reads only input slots, so it can rerun a batch Tier 1 left.
/// Refuses a batch made for a plan with other slots.
pub fn run_tier0(
    plan: &KernelPlan,
    batch: &Batch,
    dialect: Dialect,
    agg: &mut AggState,
) -> Result<Vec<Cell>, KernelError> {
    if !batch.fits(plan) {
        return Err(PlanError::BatchMismatch.into());
    }
    let mut regs: Vec<Cell> = Vec::with_capacity(plan.slots());
    let mut out = Vec::with_capacity(batch.rows);
    for row in 0..batch.rows {
        regs.clear();
        for slot in 0..plan.inputs {
            regs.push(read(dialect, batch.cell(slot, row)));
        }
        for op in &plan.ops {
            let reg = |slot: u16| regs.get(usize::from(slot)).copied().unwrap_or(Cell::Null);
            let cell = match *op {
                Op::Imm(v) => Cell::Int(v),
                Op::IntArith(op, a, b) | Op::RealArith(op, a, b) => {
                    arith(dialect, op, reg(a), reg(b))?
                }
                Op::IntCmp(op, a, b) | Op::RealCmp(op, a, b) => {
                    compare(dialect, op, reg(a), reg(b))
                }
                Op::Neg(a) => negate(dialect, reg(a))?,
                Op::And(a, b) => and3(reg(a), reg(b)),
            };
            regs.push(cell);
        }
        if let Some(AggWhere { pred, val }) = plan.agg {
            let reg = |slot: u16| regs.get(usize::from(slot)).copied().unwrap_or(Cell::Null);
            agg.add(dialect, reg(pred), reg(val))?;
        }
        if let Some((slot, _)) = plan.output() {
            out.push(regs.get(slot).copied().unwrap_or(Cell::Null));
        }
    }
    Ok(out)
}

/// The kernel's argument; field offsets are the stencils' (`a64.s`, `x64.s`).
#[repr(C)]
#[derive(Debug)]
pub struct KernelFrame {
    pub(crate) rows: u64,
    status: u64,
    fault_row: u64,
    sum: i64,
    count_star: u64,
    count: u64,
    min: i64,
    max: i64,
    pub(crate) values: *mut u64,
    pub(crate) nulls: *mut u8,
}

fn slot_operand(slot: u16) -> u64 {
    u64::from(slot)
}

fn cond_operand(isa: Isa, op: CmpOp, real: bool) -> u64 {
    match isa {
        // Arm ARM C1.2.4 condition codes, inverted for `csinc`: the stencils compare ordered
        // operands only (an unordered `fcmp` leaves), where the signed codes order reals too.
        Isa::Aarch64 => match op {
            CmpOp::Eq => 0x1,
            CmpOp::Ne => 0x0,
            CmpOp::Lt => 0xa,
            CmpOp::Le => 0xc,
            CmpOp::Gt => 0xd,
            CmpOp::Ge => 0xb,
        },
        // Intel SDM vol. 2B `SETcc`: signed codes for `cmp`, unsigned ones for `ucomisd`.
        Isa::X86_64 => match (op, real) {
            (CmpOp::Eq, _) => 0x94,
            (CmpOp::Ne, _) => 0x95,
            (CmpOp::Lt, false) => 0x9c,
            (CmpOp::Le, false) => 0x9e,
            (CmpOp::Gt, false) => 0x9f,
            (CmpOp::Ge, false) => 0x9d,
            (CmpOp::Lt, true) => 0x92,
            (CmpOp::Le, true) => 0x96,
            (CmpOp::Gt, true) => 0x97,
            (CmpOp::Ge, true) => 0x93,
        },
    }
}

/// Each stencil of the plan, in order, with its operands `[result, a, b, immediate]`.
fn pieces(
    plan: &KernelPlan,
    isa: Isa,
) -> impl Iterator<Item = (&'static StencilMeta, [u64; 4])> + '_ {
    let set = isa.stencils();
    let ops = plan.ops.iter().enumerate().map(move |(i, op)| {
        let dst = plan
            .inputs
            .checked_add(i)
            .and_then(|d| u16::try_from(d).ok());
        let dst = slot_operand(dst.unwrap_or(u16::MAX));
        let arith = |op: ArithOp, int: bool| match (op, int) {
            (ArithOp::Add, true) => &set.iadd,
            (ArithOp::Sub, true) => &set.isub,
            (ArithOp::Mul, true) => &set.imul,
            (ArithOp::Div, true) => &set.idiv,
            (ArithOp::Add, false) => &set.fadd,
            (ArithOp::Sub, false) => &set.fsub,
            (ArithOp::Mul, false) => &set.fmul,
            (ArithOp::Div, false) => &set.fdiv,
        };
        match *op {
            Op::Imm(v) => (&set.imm, [dst, 0, 0, v.cast_unsigned()]),
            Op::IntArith(op, a, b) => (arith(op, true), [dst, slot_operand(a), slot_operand(b), 0]),
            Op::RealArith(op, a, b) => {
                (arith(op, false), [dst, slot_operand(a), slot_operand(b), 0])
            }
            Op::IntCmp(op, a, b) => (
                &set.icmp,
                [
                    dst,
                    slot_operand(a),
                    slot_operand(b),
                    cond_operand(isa, op, false),
                ],
            ),
            Op::RealCmp(op, a, b) => (
                &set.fcmp,
                [
                    dst,
                    slot_operand(a),
                    slot_operand(b),
                    cond_operand(isa, op, true),
                ],
            ),
            Op::Neg(a) => (&set.ineg, [dst, slot_operand(a), 0, 0]),
            Op::And(a, b) => (&set.and, [dst, slot_operand(a), slot_operand(b), 0]),
        }
    });
    let agg = plan
        .agg
        .map(|AggWhere { pred, val }| (&set.agg, [0, slot_operand(pred), slot_operand(val), 0]));
    ops.chain(agg).chain(std::iter::once((&set.ret, [0; 4])))
}

/// Bytes `stitch_into` writes for `plan` on `isa`.
pub fn stitched_len(plan: &KernelPlan, isa: Isa) -> Result<usize, PlanError> {
    pieces(plan, isa).try_fold(0usize, |len, (stencil, _)| {
        len.checked_add(stencil.bytes.len())
            .ok_or(PlanError::SizeOverflow)
    })
}

fn patch(code: &mut [u8], hole: &PatchHole, operand: u64) -> Option<()> {
    let at = usize::from(hole.offset);
    let word = |code: &mut [u8], at: usize, mask: u32, bits: u32| -> Option<()> {
        let field = code.get_mut(at..at.checked_add(4)?)?;
        let old = u32::from_le_bytes(field.try_into().ok()?);
        field.copy_from_slice(&((old & !mask) | (bits & mask)).to_le_bytes());
        Some(())
    };
    let chunk = |shift: u32| u32::try_from(operand.checked_shr(shift)? & 0xffff).ok();
    match hole.kind {
        HoleKind::A64Imm16 => word(code, at, 0x001f_ffe0, chunk(0)?.checked_shl(5)?),
        HoleKind::A64Imm64 => {
            for k in 0..4u32 {
                let at = at.checked_add(usize::try_from(k.checked_mul(4)?).ok()?)?;
                word(
                    code,
                    at,
                    0x001f_ffe0,
                    chunk(k.checked_mul(16)?)?.checked_shl(5)?,
                )?;
            }
            Some(())
        }
        HoleKind::A64Cond => word(
            code,
            at,
            0x0000_f000,
            u32::try_from(operand & 0xf).ok()?.checked_shl(12)?,
        ),
        HoleKind::X64Imm32 => {
            let bytes = u32::try_from(operand).ok()?.to_le_bytes();
            code.get_mut(at..at.checked_add(4)?)?
                .copy_from_slice(&bytes);
            Some(())
        }
        HoleKind::X64Imm64 => {
            code.get_mut(at..at.checked_add(8)?)?
                .copy_from_slice(&operand.to_le_bytes());
            Some(())
        }
        HoleKind::X64Cond => {
            *code.get_mut(at)? = u8::try_from(operand).ok()?;
            Some(())
        }
    }
}

/// Copies each stencil of `plan` into `dst` and patches its holes; returns the bytes written.
/// Allocates nothing: the arena stitches straight into a slot through this.
pub fn stitch_into(plan: &KernelPlan, isa: Isa, dst: &mut [u8]) -> Result<usize, PlanError> {
    let mut at = 0usize;
    for (stencil, operands) in pieces(plan, isa) {
        let end = at
            .checked_add(stencil.bytes.len())
            .ok_or(PlanError::SizeOverflow)?;
        let code = dst.get_mut(at..end).ok_or(PlanError::SizeOverflow)?;
        code.copy_from_slice(stencil.bytes);
        for hole in stencil.holes {
            let operand = operands
                .get(usize::from(hole.operand_slot))
                .copied()
                .ok_or(PlanError::SizeOverflow)?;
            patch(code, hole, operand).ok_or(PlanError::SizeOverflow)?;
        }
        at = end;
    }
    Ok(at)
}

/// Ski-rental break-even (Karlin et al., "Competitive Randomized Algorithms for Nonuniform
/// Problems", 1994): stitch once the time spent interpreting has reached the cost of stitching.
/// An unmeasured cost (`0`) is never reached, so a query is not stitched on a guess.
#[inline]
pub fn should_promote_to_stencil(cumulative_interp_ns: u64, measured_stitch_ns: u64) -> bool {
    measured_stitch_ns > 0 && cumulative_interp_ns >= measured_stitch_ns
}

/// Non-vacuity counters: what each tier actually did.
#[derive(Debug, Default)]
pub struct TierStats {
    pub tier1_compiled: AtomicU64,
    pub tier1_execs: AtomicU64,
    pub tier0_fallbacks: AtomicU64,
    pub evictions: AtomicU64,
    /// Tier-1 runs that stopped at an overflow, zero divisor or non-finite value.
    pub deopts: AtomicU64,
}

impl TierStats {
    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(AtomicOrdering::Relaxed)
    }
}

/// A plan stitched into an arena slot; it runs only with the plan whose `id` it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompiledKernel {
    ticket: SlotTicket,
    plan: u64,
    len: usize,
}

impl CompiledKernel {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// What one Tier-1 run did.
#[derive(Debug, Clone, PartialEq)]
pub enum Tier1Run {
    Ran(Vec<Cell>),
    /// The kernel stopped at `row`; the batch must run on Tier 0.
    Deopt {
        row: u64,
    },
}

/// Owns the code arena and the counters; runs plans on whichever tier may run them.
pub struct Executor {
    arena: Result<CodeArena, CodeArenaError>,
    isa: Option<Isa>,
    stats: TierStats,
    measured_stitch_ns: AtomicU64,
}

/// A compiled kernel pinned against eviction while it runs.
pub struct PinnedKernel<'a> {
    guard: EpochSlotGuard<'a>,
    plan: u64,
    executor: &'a Executor,
}

/// A scan's result and the batch Tier 1 took over at.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanOutcome {
    pub column: Vec<Cell>,
    pub agg: AggValues,
    pub promoted_at: Option<usize>,
}

impl Executor {
    /// An arena of `arena_budget_bytes` (the caller's code-memory budget); when the OS or
    /// `policy` refuses executable memory, every plan runs on Tier 0.
    pub fn new(arena_budget_bytes: usize, policy: ExecPolicy) -> Self {
        Self {
            arena: CodeArena::new(arena_budget_bytes, policy),
            isa: Isa::native(),
            stats: TierStats::default(),
            measured_stitch_ns: AtomicU64::new(0),
        }
    }

    pub fn stats(&self) -> &TierStats {
        &self.stats
    }

    /// Why Tier 1 is unavailable, if it is.
    pub fn arena_error(&self) -> Option<CodeArenaError> {
        self.arena.as_ref().err().copied()
    }

    /// The last stitch's measured duration, at least 1; 0 before the first.
    pub fn measured_stitch_ns(&self) -> u64 {
        self.measured_stitch_ns.load(AtomicOrdering::Relaxed)
    }

    /// Stitches `plan` into an arena slot, evicting the oldest kernel no execution pins.
    pub fn compile(&self, plan: &KernelPlan) -> Result<CompiledKernel, CodeArenaError> {
        let arena = self.arena.as_ref().map_err(|e| *e)?;
        let isa = self.isa.ok_or(CodeArenaError::Unsupported)?;
        let started = Instant::now();
        let len = stitched_len(plan, isa).map_err(|_| CodeArenaError::ProgramTooLarge {
            len: usize::MAX,
            slot_bytes: arena.slot_bytes(),
        })?;
        let installed = arena.install(len, plan.slots(), |slot| {
            stitch_into(plan, isa, slot)
                .map(|_| ())
                .map_err(|_| CodeArenaError::ProgramTooLarge {
                    len,
                    slot_bytes: arena.slot_bytes(),
                })
        })?;
        let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.measured_stitch_ns
            .store(ns.max(1), AtomicOrdering::Relaxed);
        TierStats::bump(&self.stats.tier1_compiled);
        if installed.evicted {
            TierStats::bump(&self.stats.evictions);
        }
        Ok(CompiledKernel {
            ticket: installed.ticket,
            plan: plan.id,
            len,
        })
    }

    pub fn pin(&self, kernel: &CompiledKernel) -> Result<PinnedKernel<'_>, CodeArenaError> {
        let arena = self.arena.as_ref().map_err(|e| *e)?;
        Ok(PinnedKernel {
            guard: arena.pin(kernel.ticket)?,
            plan: kernel.plan,
            executor: self,
        })
    }

    /// Runs `plan` on Tier 1 when `kernel` still holds its slot, else (or on a deopt) on Tier 0.
    pub fn run(
        &self,
        plan: &KernelPlan,
        kernel: Option<&CompiledKernel>,
        batch: &mut Batch,
        dialect: Dialect,
        agg: &mut AggState,
    ) -> Result<Vec<Cell>, KernelError> {
        let tier1 = match kernel {
            Some(kernel) => self
                .pin(kernel)
                .and_then(|pinned| pinned.run(plan, batch, dialect, agg)),
            None => Err(CodeArenaError::Unsupported),
        };
        match tier1 {
            Ok(Tier1Run::Ran(out)) => return Ok(out),
            Ok(Tier1Run::Deopt { .. }) => {}
            Err(_) => TierStats::bump(&self.stats.tier0_fallbacks),
        }
        run_tier0(plan, batch, dialect, agg)
    }

    /// Scans `batches`, starting on Tier 0 and stitching once the interpreted time reaches the
    /// measured stitch time. An executor that has never stitched (`measure_stitch`) has no
    /// measured time, and interprets the whole scan.
    pub fn run_scan(
        &self,
        plan: &KernelPlan,
        batches: &mut [Batch],
        dialect: Dialect,
    ) -> Result<ScanOutcome, KernelError> {
        let mut agg = AggState::default();
        let mut column = Vec::new();
        let mut interp_ns = 0u64;
        let mut kernel: Option<CompiledKernel> = None;
        let mut refused = self.arena.is_err() || self.isa.is_none();
        let mut promoted_at = None;
        for (index, batch) in batches.iter_mut().enumerate() {
            if kernel.is_none()
                && !refused
                && should_promote_to_stencil(interp_ns, self.measured_stitch_ns())
            {
                match self.compile(plan) {
                    Ok(k) => {
                        kernel = Some(k);
                        promoted_at = Some(index);
                    }
                    Err(_) => refused = true,
                }
            }
            let out = match &kernel {
                Some(k) => self.run(plan, Some(k), batch, dialect, &mut agg)?,
                None => {
                    if refused {
                        TierStats::bump(&self.stats.tier0_fallbacks);
                    }
                    let started = Instant::now();
                    let out = run_tier0(plan, batch, dialect, &mut agg)?;
                    let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    interp_ns = interp_ns.saturating_add(ns);
                    out
                }
            };
            column.extend(out);
        }
        Ok(ScanOutcome {
            column,
            agg: agg.finish(dialect),
            promoted_at,
        })
    }

    /// Stitches a probe plan once so the first promotion decision has a measured stitch cost.
    pub fn measure_stitch(&self, plan: &KernelPlan) -> Result<u64, CodeArenaError> {
        self.compile(plan)?;
        Ok(self.measured_stitch_ns())
    }
}

impl PinnedKernel<'_> {
    /// Runs the pinned kernel on `batch`; a deopt leaves `agg` untouched for Tier 0 to redo.
    /// Refuses `WrongPlan` unless the kernel was compiled from `plan` and `batch` was made for it.
    pub fn run(
        &self,
        plan: &KernelPlan,
        batch: &mut Batch,
        dialect: Dialect,
        agg: &mut AggState,
    ) -> Result<Tier1Run, CodeArenaError> {
        if plan.id != self.plan || !batch.fits(plan) {
            return Err(CodeArenaError::WrongPlan);
        }
        let stats = &self.executor.stats;
        let carried = match dialect {
            Dialect::Sqlite => i64::try_from(agg.int_sum).ok(),
            Dialect::Postgres => Some(0),
        };
        let Some(carried) = carried.filter(|_| plan.agg.is_none() || agg.integral()) else {
            TierStats::bump(&stats.tier0_fallbacks);
            return Ok(Tier1Run::Deopt { row: 0 });
        };
        let mut frame = KernelFrame {
            rows: u64::try_from(batch.rows).map_err(|_| CodeArenaError::FrameTooSmall {
                needed: usize::MAX,
                given: 0,
            })?,
            status: 0,
            fault_row: 0,
            sum: carried,
            count_star: 0,
            count: 0,
            min: i64::MAX,
            max: i64::MIN,
            values: std::ptr::null_mut(),
            nulls: std::ptr::null_mut(),
        };
        self.guard
            .call(&mut frame, &mut batch.values, &mut batch.nulls)?;
        TierStats::bump(&stats.tier1_execs);
        if frame.status != 0 {
            TierStats::bump(&stats.deopts);
            return Ok(Tier1Run::Deopt {
                row: frame.fault_row,
            });
        }
        if plan.agg.is_some() {
            let int_sum = match dialect {
                Dialect::Sqlite => Some(i128::from(frame.sum)),
                Dialect::Postgres => agg.int_sum.checked_add(i128::from(frame.sum)),
            };
            let counts = agg
                .count_star
                .checked_add(frame.count_star)
                .zip(agg.count.checked_add(frame.count));
            let Some((int_sum, (count_star, count))) = int_sum.zip(counts) else {
                TierStats::bump(&stats.deopts);
                return Ok(Tier1Run::Deopt { row: frame.rows });
            };
            agg.int_sum = int_sum;
            agg.count_star = count_star;
            agg.count = count;
            if frame.count > 0 {
                let (lo, hi) = (Cell::Int(frame.min), Cell::Int(frame.max));
                if agg.min == Cell::Null || numeric_cmp(lo, agg.min) == Some(Ordering::Less) {
                    agg.min = lo;
                }
                if agg.max == Cell::Null || numeric_cmp(hi, agg.max) == Some(Ordering::Greater) {
                    agg.max = hi;
                }
            }
        }
        let out = match plan.output() {
            Some((slot, _)) => (0..batch.rows).map(|row| batch.cell(slot, row)).collect(),
            None => Vec::new(),
        };
        Ok(Tier1Run::Ran(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SQLite `sum()` of an infinity is that infinity (func.c `sumFinalize` drops an overflowed
    /// error term), never the NaN that `inf - inf` in the compensation would make.
    #[test]
    fn sqlite_sum_of_an_infinity_is_that_infinity() {
        for inf in [f64::INFINITY, f64::NEG_INFINITY] {
            let mut agg = AggState::default();
            for val in [Cell::Real(inf), Cell::Int(5), Cell::Real(2.5)] {
                agg.add(Dialect::Sqlite, Cell::Int(1), val).unwrap();
            }
            assert_eq!(agg.finish(Dialect::Sqlite).sum, Sum::Real(inf));
        }
    }

    /// SQLite `sum()` of `+Inf` and `-Inf` yields NaN internally and returns `NULL`
    /// (`sqlite3VdbeMemSetDouble` turns NaN into NULL).
    #[test]
    fn sqlite_sum_of_opposing_infinities_is_null() {
        for vals in [
            vec![Cell::Real(f64::INFINITY), Cell::Real(f64::NEG_INFINITY)],
            vec![Cell::Real(f64::NEG_INFINITY), Cell::Real(f64::INFINITY)],
            vec![
                Cell::Int(5),
                Cell::Real(f64::INFINITY),
                Cell::Real(f64::NEG_INFINITY),
            ],
        ] {
            let mut agg = AggState::default();
            for val in vals {
                agg.add(Dialect::Sqlite, Cell::Int(1), val).unwrap();
            }
            let finished = agg.finish(Dialect::Sqlite);
            assert_eq!(finished.sum, Sum::Null);
            assert_eq!(finished.min, Cell::Real(f64::NEG_INFINITY));
            assert_eq!(finished.max, Cell::Real(f64::INFINITY));
        }
    }

    /// Exact `int_real_cmp` / `numeric_cmp` boundary cases: `i64::MAX` vs `+2^63`, `i64::MIN` vs
    /// `-2^63`, `±Inf`, and `NaN` returning `None`.
    #[test]
    fn int_real_cmp_handles_i64_max_infinities_and_nan() {
        const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
        assert_eq!(int_real_cmp(i64::MAX, TWO_POW_63), Some(Ordering::Less));
        assert_eq!(
            int_real_cmp(i64::MAX - 512, TWO_POW_63),
            Some(Ordering::Less)
        );
        assert_eq!(
            numeric_cmp(Cell::Real(TWO_POW_63), Cell::Int(i64::MAX)),
            Some(Ordering::Greater)
        );
        assert_eq!(int_real_cmp(i64::MIN, -TWO_POW_63), Some(Ordering::Equal));
        assert_eq!(int_real_cmp(i64::MAX, f64::INFINITY), Some(Ordering::Less));
        assert_eq!(
            int_real_cmp(i64::MIN, f64::NEG_INFINITY),
            Some(Ordering::Greater)
        );
        assert_eq!(
            numeric_cmp(Cell::Real(f64::INFINITY), Cell::Int(i64::MAX)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            numeric_cmp(Cell::Real(f64::NEG_INFINITY), Cell::Int(i64::MIN)),
            Some(Ordering::Less)
        );
        assert_eq!(int_real_cmp(0, f64::NAN), None);
        assert_eq!(int_real_cmp(i64::MAX, f64::NAN), None);
        assert_eq!(numeric_cmp(Cell::Real(f64::NAN), Cell::Int(0)), None);
    }

    fn executor_of(slots: usize) -> Executor {
        let slot_bytes = match Executor::new(1, ExecPolicy::Os).arena_error() {
            Some(CodeArenaError::BudgetTooSmall { slot_bytes, .. }) => slot_bytes,
            other => panic!("a 1-byte budget gave {other:?}"),
        };
        Executor::new(slots * slot_bytes, ExecPolicy::Os)
    }

    #[cfg(target_arch = "aarch64")]
    fn imm_kernel_runs(executor: &Executor, plan: &KernelPlan, kernel: &CompiledKernel) {
        let mut batch = Batch::new(plan, 2).unwrap();
        let out = executor
            .pin(kernel)
            .unwrap()
            .run(plan, &mut batch, Dialect::Sqlite, &mut AggState::default())
            .unwrap();
        assert_eq!(out, Tier1Run::Ran(vec![Cell::Int(7), Cell::Int(7)]));
    }

    fn panic_mid_stitch(executor: &Executor) {
        let arena = executor.arena.as_ref().unwrap();
        let unwound = std::panic::catch_unwind(|| {
            arena.install(4, 1, |_| -> Result<(), CodeArenaError> {
                panic!("a stitch panicked mid-write")
            })
        });
        assert!(unwound.is_err());
    }

    /// A program of no bytes is refused before a slot is claimed.
    #[test]
    fn an_empty_program_is_refused() {
        let executor = executor_of(1);
        let arena = executor.arena.as_ref().unwrap();
        assert_eq!(
            arena.install(0, 1, |_| Ok(())),
            Err(CodeArenaError::EmptyProgram)
        );
    }

    /// A stitch that panics mid-write gives its slot back: the next install into the one-slot
    /// arena succeeds and can be pinned on every architecture (and runs on `aarch64`).
    #[test]
    fn a_panicking_stitch_leaves_its_slot_installable() {
        let executor = executor_of(1);
        panic_mid_stitch(&executor);
        let arena = executor.arena.as_ref().unwrap();
        let installed = arena
            .install(4, 1, |slot| {
                slot.copy_from_slice(&[0u8; 4]);
                Ok(())
            })
            .unwrap();
        assert!(installed.evicted);
        let guard = arena.pin(installed.ticket).unwrap();
        assert_eq!(
            arena.install(4, 1, |_| Ok(())),
            Err(CodeArenaError::AllSlotsPinned { slots: 1 })
        );
        drop(guard);
        #[cfg(target_arch = "aarch64")]
        {
            let plan = KernelPlan::new(&[ColumnType::Int], vec![Op::Imm(7)], None).unwrap();
            let kernel = executor.compile(&plan).unwrap();
            imm_kernel_runs(&executor, &plan, &kernel);
        }
    }

    /// A stitch that panics mid-write gives the thread back its execute view of the arena: a
    /// kernel stitched before it runs on the same thread right after, with no stitch between.
    #[cfg(target_arch = "aarch64")]
    #[test]
    fn a_panicking_stitch_restores_the_threads_execute_view() {
        let executor = executor_of(2);
        let plan = KernelPlan::new(&[ColumnType::Int], vec![Op::Imm(7)], None).unwrap();
        let kernel = executor.compile(&plan).unwrap();
        panic_mid_stitch(&executor);
        imm_kernel_runs(&executor, &plan, &kernel);
    }
}
